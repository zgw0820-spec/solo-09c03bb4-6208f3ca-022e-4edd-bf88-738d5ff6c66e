"""Tests for the single-pass gzip scanner and JobManager fan-out."""

import gzip
import json
import os

import pytest

from app.manager import FIVE_XX, SLOW, JobManager, STREAM_NAMES


def make_gzip(tmp_path, records, name="sample.ndjson.gz", raw_lines=None):
    path = tmp_path / name
    lines = raw_lines if raw_lines is not None else [
        json.dumps(r) for r in records
    ]
    with gzip.open(path, "wt", encoding="utf-8") as fh:
        fh.write("\n".join(lines) + "\n")
    return path.read_bytes()


def sample_records():
    # (request_id, status, duration_ms); threshold 500 ms below.
    return [
        {"request_id": "a", "status": 200, "duration_ms": 10},
        {"request_id": "b", "status": 503, "duration_ms": 20},   # 5xx only
        {"request_id": "c", "status": 200, "duration_ms": 800},  # slow only
        {"request_id": "d", "status": 500, "duration_ms": 900},  # both
        {"request_id": "e", "status": 404, "duration_ms": 499},  # neither
        {"request_id": "f", "status": 502, "duration_ms": 500},  # both (>=)
    ]


def drain(job, stream_name, wait=0.05):
    out = []
    stream = job.streams[stream_name]
    while True:
        batch = stream.read_batch(max_records=2, wait_seconds=wait)
        if not batch and job.is_scan_done():
            stats = stream.stats()
            if stats["memory_records"] == 0 and stats["spill_records"] == 0:
                break
        if not batch:
            continue
        out.extend(batch)
    return out


def test_single_scan_fans_out_correctly(tmp_path):
    mgr = JobManager(data_dir=str(tmp_path / "data"), default_max_memory=4)
    payload = make_gzip(tmp_path, sample_records())
    job = mgr.create_job(payload, slow_threshold_ms=500, max_memory=4)
    job.join(timeout=5)

    five = drain(job, FIVE_XX)
    slow = drain(job, SLOW)

    assert [r["request_id"] for r in five] == ["b", "d", "f"]
    assert [r["request_id"] for r in slow] == ["c", "d", "f"]

    snap = job.snapshot()
    assert snap["scan_done"] is True
    assert snap["lines_total"] == 6
    assert snap["lines_invalid"] == 0
    assert snap["error"] is None
    # Every record delivered exactly once per stream.
    for name in STREAM_NAMES:
        st = snap["streams"][name]
        assert st["delivered"] == st["published"]


def test_gzip_is_opened_and_decompressed_once(tmp_path, monkeypatch):
    """The scanner must run a single decompression pass over the file."""
    mgr = JobManager(data_dir=str(tmp_path / "data"), default_max_memory=10)
    payload = make_gzip(tmp_path, sample_records())

    open_count = {"n": 0}
    real_gzip_open = gzip.open

    def counting_open(file, *args, **kwargs):
        open_count["n"] += 1
        return real_gzip_open(file, *args, **kwargs)

    monkeypatch.setattr("app.manager.gzip.open", counting_open)
    job = mgr.create_job(payload, slow_threshold_ms=500)
    job.join(timeout=5)
    drain(job, FIVE_XX)
    drain(job, SLOW)

    assert open_count["n"] == 1  # one open => one shared decompression scan


def test_spill_under_small_memory_bound(tmp_path):
    mgr = JobManager(data_dir=str(tmp_path / "data"), default_max_memory=1)
    records = [
        {"request_id": f"r{i}", "status": 500, "duration_ms": 1}
        for i in range(20)
    ]
    payload = make_gzip(tmp_path, records)
    job = mgr.create_job(payload, slow_threshold_ms=10_000, max_memory=1)
    job.join(timeout=5)

    # While backlog exists the stream must never hold more than 1 in RAM.
    snap = job.snapshot()
    st = snap["streams"][FIVE_XX]
    assert st["memory_records"] <= 1
    assert st["published"] == 20
    assert st["spilled_total"] >= 19

    five = drain(job, FIVE_XX)
    assert [r["request_id"] for r in five] == [f"r{i}" for i in range(20)]
    # Spill cleaned up after draining; no files left in the spill directory.
    assert os.listdir(job.spill_dir) == []


def test_invalid_lines_are_skipped_not_fatal(tmp_path):
    mgr = JobManager(data_dir=str(tmp_path / "data"), default_max_memory=10)
    raw = [
        json.dumps({"request_id": "ok", "status": 500, "duration_ms": 1}),
        "not-json-at-all",
        "",  # blank line is ignored entirely
        json.dumps({"request_id": "no-status", "duration_ms": 1}),
        json.dumps({"request_id": "ok2", "status": 502, "duration_ms": 2}),
    ]
    payload = make_gzip(tmp_path, [], raw_lines=raw)
    job = mgr.create_job(payload, slow_threshold_ms=10_000)
    job.join(timeout=5)

    five = drain(job, FIVE_XX)
    assert [r["request_id"] for r in five] == ["ok", "ok2"]
    snap = job.snapshot()
    assert snap["lines_total"] == 4  # blank line not counted
    assert snap["lines_invalid"] == 2


def test_bad_gzip_payloads_are_rejected_or_recorded(tmp_path):
    mgr = JobManager(data_dir=str(tmp_path / "data"), default_max_memory=10)
    with pytest.raises(ValueError):
        mgr.create_job(b"plain text not gzip", slow_threshold_ms=100)

    # Truncated gzip stream: accepted at upload (magic ok), scan error stored.
    good = make_gzip(tmp_path, sample_records())
    truncated = good[: len(good) // 2]
    job = mgr.create_job(truncated, slow_threshold_ms=500)
    job.join(timeout=5)
    assert job.snapshot()["error"] is not None
    # Streams still finish so readers are not stuck.
    for name in STREAM_NAMES:
        assert job.streams[name].stats()["finished"] is True


def test_cancel_one_stream_other_reads_to_end(tmp_path):
    mgr = JobManager(data_dir=str(tmp_path / "data"), default_max_memory=2)
    records = [
        {"request_id": f"r{i}", "status": 500 if i % 2 else 200,
         "duration_ms": 1000 if i % 3 == 0 else 1}
        for i in range(30)
    ]
    payload = make_gzip(tmp_path, records)
    job = mgr.create_job(payload, slow_threshold_ms=500, max_memory=2)

    job.streams[FIVE_XX].cancel()
    job.join(timeout=5)

    slow = drain(job, SLOW)
    expected = [f"r{i}" for i in range(30) if i % 3 == 0]
    assert [r["request_id"] for r in slow] == expected

    # Cancelled stream never accumulated files that survive.
    assert os.listdir(job.spill_dir) == []
    assert job.streams[FIVE_XX].stats()["state"] == "cancelled"


def test_delete_job_removes_all_files(tmp_path):
    mgr = JobManager(data_dir=str(tmp_path / "data"), default_max_memory=1)
    payload = make_gzip(
        tmp_path,
        [{"request_id": "x", "status": 500, "duration_ms": 9000}],
    )
    job = mgr.create_job(payload, slow_threshold_ms=10, max_memory=1)
    job.join(timeout=5)
    job_dir = os.path.join(mgr.data_dir, job.job_id)
    assert os.path.isdir(job_dir)

    mgr.delete_job(job.job_id)
    assert not os.path.exists(job_dir)
    assert mgr.get(job.job_id) is None
