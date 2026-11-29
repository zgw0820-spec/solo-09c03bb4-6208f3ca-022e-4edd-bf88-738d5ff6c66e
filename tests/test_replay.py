"""Unit + integration tests for the concurrency replay analysis."""

from __future__ import annotations

import functools
import gzip
import json
import os
import time

import pytest

from app.manager import FIVE_XX, SLOW, JobManager
from app.replay import (
    FAILED,
    READY,
    ReplayLineError,
    ReplayState,
    parse_interval,
    sweep_peak,
)


# --------------------------------------------------------------------------- #
# parse_interval
# --------------------------------------------------------------------------- #
def test_parse_interval_basic_and_aliases():
    line = json.dumps({"end_time_ms": 1000, "duration_ms": 300})
    assert parse_interval(1, line) == (700, 1000)

    line = json.dumps({"end_ts_ms": 50, "latency_ms": 50})
    assert parse_interval(2, line) == (0, 50)

    line = json.dumps({"ended_at_ms": 200, "elapsed_ms": 25})
    assert parse_interval(3, line) == (175, 200)


@pytest.mark.parametrize(
    "payload",
    [
        "not-json",
        json.dumps([1, 2, 3]),
        json.dumps({"duration_ms": 10}),
        json.dumps({"end_time_ms": 100}),
        json.dumps({"end_time_ms": "100", "duration_ms": 10}),
        json.dumps({"end_time_ms": 100, "duration_ms": 10.5}),
        json.dumps({"end_time_ms": True, "duration_ms": 10}),
        json.dumps({"end_time_ms": 100, "duration_ms": 0}),
        json.dumps({"end_time_ms": 100, "duration_ms": -3}),
        json.dumps({"end_time_ms": -1, "duration_ms": 1}),
        json.dumps({"end_time_ms": 5, "duration_ms": 9}),
    ],
)
def test_parse_interval_rejects_bad_lines(payload):
    with pytest.raises(ReplayLineError):
        parse_interval(7, payload)


def test_parse_interval_error_mentions_line_number():
    try:
        parse_interval(42, "not-json")
    except ReplayLineError as exc:
        assert "line 42" in str(exc)
    else:  # pragma: no cover
        raise AssertionError("expected ReplayLineError")


# --------------------------------------------------------------------------- #
# sweep_peak
# --------------------------------------------------------------------------- #
def test_sweep_empty_log():
    assert sweep_peak(iter([])) == (0, None, None)


def test_sweep_touching_intervals_keep_stretch_continuous():
    # [0,10) and [10,20): never zero occupancy, peak 1 is maintained
    # without interruption across the touching timestamp t=10.
    events = [(0, 1), (10, -1), (10, 1), (20, -1)]
    assert sweep_peak(iter(events)) == (1, 0, 20)


def test_sweep_gap_splits_stretches_and_earliest_is_returned():
    # [0,10) then a zero-occupancy gap, then [20,30): two peak-1 stretches,
    # the earliest one [0,10) is returned.
    events = [(0, 1), (10, -1), (20, 1), (30, -1)]
    assert sweep_peak(iter(events)) == (1, 0, 10)


def test_sweep_overlapping_peak_interval():
    # [0,100) and [50,150): peak 2 on [50,100)
    events = [(0, 1), (50, 1), (100, -1), (150, -1)]
    assert sweep_peak(iter(events)) == (2, 50, 100)


def test_sweep_picks_earliest_equal_peak_stretch():
    # Two separate stretches both reaching peak 2.
    events = [
        (0, 1), (5, 1), (10, -1), (15, -1),
        (20, 1), (25, 1), (30, -1), (35, -1),
    ]
    assert sweep_peak(iter(events)) == (2, 5, 10)


def test_sweep_same_timestamp_end_before_start_semantics():
    # At t=10 one request leaves and another arrives: occupancy stays 2,
    # the peak stretch simply continues.
    events = [
        (0, 1), (5, 1),
        (10, -1), (10, 1),
        (15, -1), (20, -1),
    ]
    assert sweep_peak(iter(events)) == (2, 5, 15)


# --------------------------------------------------------------------------- #
# ReplayState: spooling, external merge, bounded RAM, lifecycle
# --------------------------------------------------------------------------- #
def _line(end_ms: int, duration_ms: int) -> str:
    return json.dumps({"end_time_ms": end_ms, "duration_ms": duration_ms})


def _wait_state(replay: ReplayState, expected: str, timeout: float = 5.0):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if replay.snapshot()["state"] == expected:
            return
        time.sleep(0.02)
    raise AssertionError(
        f"replay never reached {expected}; got {replay.snapshot()}"
    )


def test_replay_empty_log_is_ready_peak_zero(tmp_path):
    replay = ReplayState(str(tmp_path / "replay"))
    replay.scan_complete()
    snap = replay.snapshot()
    assert snap["state"] == READY
    assert snap["peak_concurrency"] == 0
    assert snap["peak_start_ms"] is None
    assert snap["peak_end_ms"] is None


def test_replay_sorts_out_of_order_lines_and_reports_peak(tmp_path):
    replay = ReplayState(str(tmp_path / "replay"), chunk_size=2, fan_in=2)
    # Intervals (out of order): [700,1000), [0,100), [50,150)
    replay.observe_line(1, _line(1000, 300))
    replay.observe_line(2, _line(100, 100))
    replay.observe_line(3, _line(150, 100))
    replay.scan_complete()
    _wait_state(replay, READY)

    snap = replay.snapshot()
    assert snap["peak_concurrency"] == 2
    assert snap["peak_start_ms"] == 50
    assert snap["peak_end_ms"] == 100
    assert snap["request_count"] == 3
    assert snap["event_count"] == 6
    # Multi-run external merge really happened.
    assert snap["merge_phases"] >= 1
    # Spool files are reclaimed once the report is ready.
    assert os.listdir(str(tmp_path / "replay")) == []


def test_replay_memory_is_bounded_by_chunk_size(tmp_path):
    replay = ReplayState(str(tmp_path / "replay"), chunk_size=64, fan_in=3)
    # 3000 intervals -> 6000 events, far beyond one chunk.
    for i in range(3000):
        # Nested overlapping windows: peak grows with i % 50.
        start = i * 10
        replay.observe_line(i + 1, _line(start + 1000, 1000))
    replay.scan_complete()
    _wait_state(replay, READY)

    snap = replay.snapshot()
    assert snap["state"] == READY
    assert snap["max_buffered_events"] <= 64
    assert snap["merge_phases"] >= 1
    # All intervals start at distinct times 10 apart and last 1000 ms,
    # so exactly 100 of them overlap at any timestamp.
    assert snap["peak_concurrency"] == 100
    assert os.listdir(str(tmp_path / "replay")) == []


def test_replay_bad_line_marks_failed_with_reason(tmp_path):
    replay = ReplayState(str(tmp_path / "replay"), chunk_size=10)
    replay.observe_line(1, _line(100, 50))
    replay.observe_line(2, "this-is-not-json")
    # Further lines are ignored once the replay has failed.
    replay.observe_line(3, _line(100, 50))
    replay.scan_complete()

    snap = replay.snapshot()
    assert snap["state"] == FAILED
    assert "line 2" in snap["error"]
    assert snap["peak_concurrency"] is None


def test_replay_scan_failure_is_recorded(tmp_path):
    replay = ReplayState(str(tmp_path / "replay"))
    replay.observe_line(1, _line(100, 50))
    replay.scan_failed("decompression failed: test boom")
    replay.scan_complete()  # must not overwrite the failure

    snap = replay.snapshot()
    assert snap["state"] == FAILED
    assert "test boom" in snap["error"]


def test_replay_cancel_cleans_runs(tmp_path):
    replay = ReplayState(str(tmp_path / "replay"), chunk_size=2)
    for i in range(20):
        replay.observe_line(i + 1, _line(1000 + i, 100))
    replay.cancel()
    snap = replay.snapshot()
    assert snap["state"] == FAILED
    assert os.listdir(str(tmp_path / "replay")) == []


def test_replay_failure_is_terminal(tmp_path):
    replay = ReplayState(str(tmp_path / "replay"), chunk_size=10)
    replay.observe_line(1, _line(100, 50))
    replay.observe_line(2, "bad")
    assert replay.snapshot()["state"] == FAILED
    # More valid lines and scan completion must not resurrect the analysis.
    replay.observe_line(3, _line(200, 50))
    replay.scan_complete()
    snap = replay.snapshot()
    assert snap["state"] == FAILED
    assert snap["peak_concurrency"] is None
    assert "line 2" in snap["error"]


# --------------------------------------------------------------------------- #
# Manager integration: one shared decompression pass
# --------------------------------------------------------------------------- #
def _make_gzip(tmp_path, lines: list[str]) -> bytes:
    path = tmp_path / "log.ndjson.gz"
    with gzip.open(path, "wt", encoding="utf-8") as fh:
        fh.write("\n".join(lines) + "\n")
    return path.read_bytes()


def test_manager_replay_shares_the_single_scan(tmp_path, monkeypatch):
    mgr = JobManager(data_dir=str(tmp_path / "data"), default_max_memory=10)
    lines = [
        json.dumps({"request_id": "a", "status": 503,
                    "end_time_ms": 1000, "duration_ms": 300}),
        json.dumps({"request_id": "b", "status": 200,
                    "end_time_ms": 800, "duration_ms": 750}),
        json.dumps({"request_id": "c", "status": 500,
                    "end_time_ms": 900, "duration_ms": 100}),
        "",  # blank line is ignored
    ]
    payload = _make_gzip(tmp_path, lines)

    open_count = {"n": 0}
    real_gzip_open = gzip.open

    def counting_open(file, *args, **kwargs):
        open_count["n"] += 1
        return real_gzip_open(file, *args, **kwargs)

    monkeypatch.setattr("app.manager.gzip.open", counting_open)
    job = mgr.create_job(
        payload, slow_threshold_ms=500, enable_replay=True
    )
    job.join(timeout=5)
    job.replay.join(timeout=5)

    assert open_count["n"] == 1  # replay + both streams share one decompression
    snap = job.snapshot()
    assert snap["replay"]["state"] == READY
    # Intervals: [700,1000) [50,800) [800,900): two overlap from 700 on;
    # at t=800 one leaves and another arrives so the peak stays continuous.
    assert snap["replay"]["peak_concurrency"] == 2
    assert snap["replay"]["peak_start_ms"] == 700
    assert snap["replay"]["peak_end_ms"] == 900

    # The two existing streams keep working as before.
    five = [r["request_id"] for r in _drain(job, FIVE_XX)]
    slow = [r["request_id"] for r in _drain(job, SLOW)]
    assert five == ["a", "c"]
    assert slow == ["b"]


def test_manager_replay_disabled_by_default(tmp_path):
    mgr = JobManager(data_dir=str(tmp_path / "data"), default_max_memory=10)
    payload = _make_gzip(tmp_path, [json.dumps(
        {"request_id": "a", "status": 200, "end_time_ms": 10, "duration_ms": 5})])
    job = mgr.create_job(payload, slow_threshold_ms=500)
    job.join(timeout=5)
    assert job.replay is None
    assert job.snapshot()["replay"] == {"enabled": False}


def test_manager_replay_empty_gzip_peak_zero(tmp_path):
    mgr = JobManager(data_dir=str(tmp_path / "data"), default_max_memory=10)
    payload = _make_gzip(tmp_path, [])
    job = mgr.create_job(payload, slow_threshold_ms=500, enable_replay=True)
    job.join(timeout=5)
    job.replay.join(timeout=5)
    snap = job.snapshot()["replay"]
    assert snap["state"] == READY
    assert snap["peak_concurrency"] == 0
    assert snap["peak_start_ms"] is None
    assert snap["peak_end_ms"] is None


def test_manager_replay_failure_does_not_block_streams(tmp_path):
    mgr = JobManager(data_dir=str(tmp_path / "data"), default_max_memory=10)
    lines = [
        json.dumps({"request_id": "ok", "status": 503,
                    "end_time_ms": 100, "duration_ms": 50}),
        "broken-line",
        json.dumps({"request_id": "ok2", "status": 502,
                    "end_time_ms": 200, "duration_ms": 60}),
    ]
    payload = _make_gzip(tmp_path, lines)
    job = mgr.create_job(
        payload, slow_threshold_ms=10_000, enable_replay=True
    )
    job.join(timeout=5)
    job.replay.join(timeout=5)

    snap = job.snapshot()
    assert snap["replay"]["state"] == FAILED
    assert "line 2" in snap["replay"]["error"]
    # Streams still finish and deliver everything parseable.
    five = [r["request_id"] for r in _drain(job, FIVE_XX)]
    assert five == ["ok", "ok2"]
    assert job.streams[FIVE_XX].stats()["finished"] is True


def test_manager_replay_fails_on_truncated_gzip(tmp_path):
    mgr = JobManager(data_dir=str(tmp_path / "data"), default_max_memory=10)
    good = _make_gzip(tmp_path, [_line(100, 50)])
    job = mgr.create_job(
        good[: len(good) // 2], slow_threshold_ms=500, enable_replay=True
    )
    job.join(timeout=5)
    job.replay.join(timeout=5)
    snap = job.snapshot()
    assert snap["error"] is not None
    assert snap["replay"]["state"] == FAILED
    assert "decompression failed" in snap["replay"]["error"]


def test_manager_delete_job_removes_replay_dir(tmp_path):
    mgr = JobManager(
        data_dir=str(tmp_path / "data"),
        default_max_memory=10,
    )
    # Force small chunks so run files exist before the job is deleted.
    import app.manager as manager_mod
    original = manager_mod.ReplayState
    manager_mod.ReplayState = functools.partial(original, chunk_size=4, fan_in=2)
    try:
        lines = [_line(1000 + i, 50) for i in range(100)]
        job = mgr.create_job(
            _make_gzip(tmp_path, lines),
            slow_threshold_ms=500,
            enable_replay=True,
        )
        job.join(timeout=5)
        job.replay.join(timeout=5)
        replay_dir = os.path.join(mgr.data_dir, job.job_id, "replay")
        assert os.path.isdir(replay_dir)
        job_id = job.job_id
        mgr.delete_job(job_id)
        assert not os.path.exists(os.path.join(mgr.data_dir, job_id))
    finally:
        manager_mod.ReplayState = original


def test_manager_delete_while_replay_is_computing(tmp_path, monkeypatch):
    """Deleting a job must stop/cancel the replay thread and leave no files."""
    import threading

    from app import replay as replay_mod

    entered = threading.Event()
    release = threading.Event()
    real_sweep = replay_mod.sweep_peak

    def gated_sweep(events):
        entered.set()
        release.wait(timeout=5)
        return real_sweep(events)

    monkeypatch.setattr(replay_mod, "sweep_peak", gated_sweep)
    import app.manager as manager_mod
    original = manager_mod.ReplayState
    manager_mod.ReplayState = functools.partial(
        original, chunk_size=4, fan_in=2
    )
    try:
        mgr = JobManager(data_dir=str(tmp_path / "data"), default_max_memory=10)
        lines = [_line(1000 + i, 50) for i in range(60)]
        job = mgr.create_job(
            _make_gzip(tmp_path, lines),
            slow_threshold_ms=500,
            enable_replay=True,
        )
        job.join(timeout=5)  # scan done; replay is parked inside sweep
        assert entered.wait(timeout=5)
        job_dir = os.path.join(mgr.data_dir, job.job_id)
        mgr.delete_job(job.job_id)  # must return even though sweep is parked
        release.set()
        job.replay.join(timeout=5)
        assert not job.replay._thread.is_alive()
        assert not os.path.exists(job_dir)
    finally:
        manager_mod.ReplayState = original


def _drain(job, stream_name):
    out = []
    stream = job.streams[stream_name]
    while True:
        batch = stream.read_batch(max_records=10, wait_seconds=0.05)
        out.extend(batch)
        if not batch and job.is_scan_done():
            stats = stream.stats()
            if stats["memory_records"] == 0 and stats["spill_records"] == 0:
                return out
