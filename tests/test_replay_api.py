"""API tests for the concurrency replay feature (httpx ASGITransport)."""

from __future__ import annotations

import gzip
import io
import json

import httpx
import pytest

from app import main as main_module
from app.manager import FIVE_XX, JobManager


@pytest.fixture()
def anyio_backend():
    return "asyncio"


@pytest.fixture()
async def client(tmp_path, monkeypatch):
    data_dir = str(tmp_path / "data")
    monkeypatch.setattr(main_module, "DATA_DIR", data_dir)
    monkeypatch.setattr(
        main_module, "manager",
        main_module.JobManager(data_dir, default_max_memory=1000),
    )
    transport = httpx.ASGITransport(app=main_module.app)
    async with httpx.AsyncClient(
        transport=transport, base_url="http://test"
    ) as c:
        yield c


def gz_lines(lines):
    buf = io.BytesIO()
    with gzip.open(buf, "wt", encoding="utf-8") as fh:
        for line in lines:
            fh.write(line + "\n")
    return buf.getvalue()


def replay_line(end_ms, duration_ms, status=200, request_id=None):
    return json.dumps({
        "request_id": request_id or f"req-{end_ms}-{duration_ms}",
        "status": status,
        "end_time_ms": end_ms,
        "duration_ms": duration_ms,
    })


async def _upload(client, payload, **extra):
    data = {"slow_threshold_ms": "500", "enable_replay": "true"}
    data.update(extra)
    resp = await client.post(
        "/jobs",
        files={"file": ("log.ndjson.gz", payload, "application/gzip")},
        data=data,
    )
    assert resp.status_code == 201, resp.text
    return resp.json()["job_id"]


async def _wait_replay(client, job_id, timeout=5.0):
    import time
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        body = (await client.get(f"/jobs/{job_id}/replay")).json()
        if body["state"] in ("ready", "failed"):
            return body
        time.sleep(0.02)
    raise AssertionError("replay never finished")


async def test_replay_end_to_end_peak_report(client):
    # Intervals (out of order): [700,1000), [0,100), [50,150)
    payload = gz_lines([
        replay_line(1000, 300, status=503),
        replay_line(100, 100),
        replay_line(150, 100),
    ])
    job_id = await _upload(client, payload)

    body = await _wait_replay(client, job_id)
    assert body["enabled"] is True
    assert body["state"] == "ready"
    assert body["peak_concurrency"] == 2
    assert body["peak_start_ms"] == 50
    assert body["peak_end_ms"] == 100
    assert body["error"] is None

    # Also surfaced on the job snapshot.
    job = (await client.get(f"/jobs/{job_id}")).json()
    assert job["replay"]["state"] == "ready"
    assert job["replay"]["peak_concurrency"] == 2

    # Existing streams remain fully readable: the 503 record lands on 5xx.
    five = []
    while True:
        resp = await client.get(
            f"/jobs/{job_id}/streams/{FIVE_XX}",
            params={"max_records": 10, "wait_seconds": 1},
        )
        batch = resp.json()
        five.extend(batch["records"])
        if batch["finished"]:
            break
    assert [r["request_id"] for r in five] == ["req-1000-300"]


async def test_replay_empty_log_peak_zero_blank_interval(client):
    job_id = await _upload(client, gz_lines([]))
    body = await _wait_replay(client, job_id)
    assert body["state"] == "ready"
    assert body["peak_concurrency"] == 0
    assert body["peak_start_ms"] is None
    assert body["peak_end_ms"] is None


async def test_replay_bad_line_fails_with_reason(client):
    payload = gz_lines([
        replay_line(100, 50),
        "not-a-json-line",
    ])
    job_id = await _upload(client, payload)
    body = await _wait_replay(client, job_id)
    assert body["state"] == "failed"
    assert "line 2" in body["error"]

    # Stream reads still finish: scan done, no stuck long polling.
    resp = await client.get(
        f"/jobs/{job_id}/streams/{FIVE_XX}",
        params={"max_records": 10, "wait_seconds": 1},
    )
    assert resp.json()["finished"] is True


async def test_replay_truncated_gzip_fails(client):
    good = gz_lines([replay_line(100, 50)])
    job_id = await _upload(client, good[: len(good) // 2])
    body = await _wait_replay(client, job_id)
    assert body["state"] == "failed"
    assert "decompression failed" in body["error"]


async def test_replay_endpoint_404_when_disabled_or_unknown(client):
    payload = gz_lines([replay_line(100, 50)])
    resp = await client.post(
        "/jobs",
        files={"file": ("log.ndjson.gz", payload, "application/gzip")},
        data={"slow_threshold_ms": "500"},  # enable_replay omitted -> False
    )
    assert resp.status_code == 201
    job_id = resp.json()["job_id"]
    missing = await client.get(f"/jobs/{job_id}/replay")
    assert missing.status_code == 404

    unknown = await client.get("/jobs/does-not-exist/replay")
    assert unknown.status_code == 404


async def test_replay_false_form_value_is_parsed(client):
    payload = gz_lines([replay_line(100, 50)])
    job_id = await _upload(client, payload, enable_replay="false")
    resp = await client.get(f"/jobs/{job_id}/replay")
    assert resp.status_code == 404


async def test_streams_fully_drain_while_replay_is_computing(client, monkeypatch):
    """Scan finishes (streams drain) even if replay analysis lingers."""
    import functools
    import threading

    from app import manager as manager_mod
    from app import replay as replay_mod

    entered = threading.Event()
    release = threading.Event()
    real_sweep = replay_mod.sweep_peak

    def gated_sweep(events):
        entered.set()
        release.wait(timeout=5)
        return real_sweep(events)

    monkeypatch.setattr(replay_mod, "sweep_peak", gated_sweep)
    # Tiny chunks force multiple spooled run files and a background merge.
    monkeypatch.setattr(
        manager_mod, "ReplayState",
        functools.partial(replay_mod.ReplayState, chunk_size=4, fan_in=2),
    )
    # Re-instantiate the manager so jobs use the patched ReplayState.
    data_dir = main_module.DATA_DIR
    monkeypatch.setattr(
        main_module, "manager",
        JobManager(data_dir, default_max_memory=1000),
    )

    lines = [replay_line(1000 + i * 3, 200, status=503) for i in range(60)]
    job_id = await _upload(client, gz_lines(lines))
    assert entered.wait(timeout=5)

    # While the replay is still "processing", the two streams must already
    # be fully drained because the shared scan itself has completed.
    five = []
    while True:
        resp = await client.get(
            f"/jobs/{job_id}/streams/{FIVE_XX}",
            params={"max_records": 7, "wait_seconds": 1},
        )
        batch = resp.json()
        five.extend(batch["records"])
        if batch["finished"]:
            assert batch["scan_done"] is True
            break
    assert len(five) == 60

    pending = (await client.get(f"/jobs/{job_id}/replay")).json()
    assert pending["state"] == "processing"

    release.set()
    body = await _wait_replay(client, job_id)
    assert body["state"] == "ready"
    assert body["peak_concurrency"] >= 1
