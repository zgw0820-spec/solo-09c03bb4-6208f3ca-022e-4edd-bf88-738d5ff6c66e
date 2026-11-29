"""End-to-end API tests using httpx ASGITransport (no TestClient portal).

The scanner runs in its own thread; requests are driven in-process through
the ASGI app, which avoids the blocking-portal thread-pool pitfalls of
Starlette's TestClient while still exercising the full FastAPI stack.
"""

import asyncio
import gzip
import io
import json
import os

import httpx
import pytest

from app import main as main_module
from app.manager import FIVE_XX, SLOW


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


def gz_bytes(records):
    buf = io.BytesIO()
    with gzip.open(buf, "wt", encoding="utf-8") as fh:
        for r in records:
            fh.write(json.dumps(r) + "\n")
    return buf.getvalue()


def records(n=100):
    return [
        {
            "request_id": f"req-{i:04d}",
            "status": 503 if i % 10 == 0 else (200 if i % 3 else 404),
            "duration_ms": 1000 if i % 7 == 0 else i,
        }
        for i in range(n)
    ]


async def upload(client, payload, threshold=500, max_memory=None):
    data = {"slow_threshold_ms": str(threshold)}
    if max_memory is not None:
        data["max_memory"] = str(max_memory)
    resp = await client.post(
        "/jobs",
        files={"file": ("log.ndjson.gz", payload, "application/gzip")},
        data=data,
    )
    assert resp.status_code == 201, resp.text
    return resp.json()["job_id"]


async def drain(client, job_id, stream, batch_size=13):
    seen = []
    finished = False
    while not finished:
        resp = await client.get(
            f"/jobs/{job_id}/streams/{stream}",
            params={"max_records": batch_size, "wait_seconds": 1},
        )
        assert resp.status_code == 200
        body = resp.json()
        seen.extend(body["records"])
        finished = body["finished"]
    return seen


async def test_health(client):
    resp = await client.get("/healthz")
    assert resp.json() == {"status": "ok"}


async def test_end_to_end_order_and_at_most_once(client):
    payload = gz_bytes(records(200))
    job_id = await upload(client, payload, threshold=500, max_memory=8)

    five = await drain(client, job_id, FIVE_XX)
    slow = await drain(client, job_id, SLOW)

    expected_five = [f"req-{i:04d}" for i in range(200) if i % 10 == 0]
    expected_slow = [f"req-{i:04d}" for i in range(200) if i % 7 == 0]
    assert [r["request_id"] for r in five] == expected_five
    assert [r["request_id"] for r in slow] == expected_slow
    assert len({r["request_id"] for r in five}) == len(five)
    assert len({r["request_id"] for r in slow}) == len(slow)

    status = (await client.get(f"/jobs/{job_id}")).json()
    assert status["scan_done"] is True
    assert status["lines_total"] == 200
    for name in (FIVE_XX, SLOW):
        st = status["streams"][name]
        assert st["delivered"] == st["published"]
        assert st["memory_records"] == 0
        assert st["spill_records"] == 0


async def test_concurrent_drain_during_scan_with_tiny_memory(client):
    """Regression: concurrent reads while the scanner spills with N=1.

    Earlier the reader could hit a temporary EOF on the still-open spill
    file, delete it and lose records.  Drain both streams concurrently with
    many small batches to force that interleaving.
    """
    payload = gz_bytes(records(1000))
    job_id = await upload(client, payload, threshold=500, max_memory=1)

    async def drain_forever(stream):
        out = []
        for _ in range(500):
            resp = await client.get(
                f"/jobs/{job_id}/streams/{stream}",
                params={"max_records": 7, "wait_seconds": 2},
            )
            assert resp.status_code == 200
            body = resp.json()
            out.extend(body["records"])
            if body["finished"]:
                return out
        raise AssertionError(f"{stream} never finished")

    five, slow = await asyncio.gather(
        drain_forever(FIVE_XX), drain_forever(SLOW)
    )

    # Expected sets derived from the deterministic records() rules:
    #   5xx : status>=500  -> i % 10 == 0
    #   slow: duration>=500 -> i % 7 == 0 (duration 1000) or i >= 500
    assert [r["request_id"] for r in five] == [
        f"req-{i:04d}" for i in range(1000) if i % 10 == 0
    ]
    assert [r["request_id"] for r in slow] == [
        f"req-{i:04d}" for i in range(1000) if i % 7 == 0 or i >= 500
    ]
    # Nothing stranded on disk or in RAM.
    status = (await client.get(f"/jobs/{job_id}")).json()
    for st in status["streams"].values():
        assert st["delivered"] == st["published"]
        assert st["spill_records"] == 0
        assert st["memory_records"] == 0


async def test_reads_available_while_scan_is_running(client, monkeypatch):
    payload = gz_bytes(records(400))

    # Pause the scanner at a checkpoint *outside* any StreamState lock so
    # reader requests can still acquire it.
    import threading

    from app import manager as mgr_mod

    checkpoint = threading.Event()
    may_continue = threading.Event()
    pause = threading.Event()
    pause.set()
    counter = {"n": 0}
    real_publish = mgr_mod.StreamState.publish

    def watcher():
        assert checkpoint.wait(timeout=5)
        pause.clear()
        assert may_continue.wait(timeout=5)
        pause.set()

    def gated_publish(self, record):
        result = real_publish(self, record)
        if self.name == FIVE_XX:
            counter["n"] += 1
            if counter["n"] == 3:
                checkpoint.set()
            pause.wait(timeout=5)
        return result

    threading.Thread(target=watcher, daemon=True).start()
    monkeypatch.setattr(mgr_mod.StreamState, "publish", gated_publish)

    job_id = await upload(client, payload, threshold=500, max_memory=5)
    assert checkpoint.wait(timeout=5)

    got = (
        await client.get(
            f"/jobs/{job_id}/streams/{FIVE_XX}",
            params={"max_records": 5, "wait_seconds": 3},
        )
    ).json()
    assert got["count"] > 0
    assert got["scan_done"] is False
    assert got["finished"] is False

    may_continue.set()
    rest = await drain(client, job_id, FIVE_XX)
    ids = [r["request_id"] for r in got["records"] + rest]
    assert ids == [f"req-{i:04d}" for i in range(400) if i % 10 == 0]


async def test_stop_stream_via_api(client):
    payload = gz_bytes(records(120))
    job_id = await upload(client, payload, threshold=500, max_memory=3)

    first = (
        await client.get(
            f"/jobs/{job_id}/streams/{SLOW}",
            params={"max_records": 4, "wait_seconds": 2},
        )
    ).json()
    assert first["count"] >= 1

    resp = await client.post(f"/jobs/{job_id}/streams/{SLOW}/stop")
    assert resp.status_code == 200
    assert resp.json()["state"] == "stopped"

    backlog = (
        await client.get(
            f"/jobs/{job_id}/streams/{SLOW}",
            params={"max_records": 100, "wait_seconds": 0},
        )
    ).json()
    assert backlog["state"] == "stopped"

    five = await drain(client, job_id, FIVE_XX)
    assert [r["request_id"] for r in five] == [
        f"req-{i:04d}" for i in range(120) if i % 10 == 0
    ]


async def test_cancel_stream_via_api_cleans_spill(client):
    payload = gz_bytes(records(150))
    job_id = await upload(client, payload, threshold=1, max_memory=2)

    import asyncio

    await asyncio.sleep(0.3)

    before = (await client.get(f"/jobs/{job_id}")).json()
    spill_dir = before["gzip_file"].rsplit("/input.ndjson.gz", 1)[0] + "/spill"
    files_before = set(os.listdir(spill_dir))

    resp = await client.post(f"/jobs/{job_id}/streams/{SLOW}/cancel")
    assert resp.status_code == 200
    body = resp.json()
    assert body["state"] == "cancelled"
    assert body["memory_records"] == 0
    assert body["spill_records"] == 0

    files_after = set(os.listdir(spill_dir))
    slow_spill = {f for f in files_before if f.startswith("spill-slow-")}
    assert slow_spill.isdisjoint(files_after)

    conflict = await client.get(f"/jobs/{job_id}/streams/{SLOW}")
    assert conflict.status_code == 409

    five = await drain(client, job_id, FIVE_XX)
    assert [r["request_id"] for r in five] == [
        f"req-{i:04d}" for i in range(150) if i % 10 == 0
    ]


async def test_unknown_job_and_stream_404(client):
    assert (await client.get("/jobs/nope")).status_code == 404
    job_id = await upload(client, gz_bytes(records(5)))
    assert (
        await client.get(f"/jobs/{job_id}/streams/bogus")
    ).status_code == 404


async def test_non_gzip_upload_rejected(client):
    resp = await client.post(
        "/jobs",
        files={"file": ("x.gz", b"plain text", "application/gzip")},
        data={"slow_threshold_ms": "100"},
    )
    assert resp.status_code == 400


async def test_invalid_threshold_rejected(client):
    resp = await client.post(
        "/jobs",
        files={"file": ("x.gz", gz_bytes(records(1)), "application/gzip")},
        data={"slow_threshold_ms": "-1"},
    )
    assert resp.status_code == 400


async def test_delete_job(client):
    job_id = await upload(client, gz_bytes(records(10)))
    assert (await client.delete(f"/jobs/{job_id}")).status_code == 200
    assert (await client.get(f"/jobs/{job_id}")).status_code == 404
    assert (await client.delete(f"/jobs/{job_id}")).status_code == 404
