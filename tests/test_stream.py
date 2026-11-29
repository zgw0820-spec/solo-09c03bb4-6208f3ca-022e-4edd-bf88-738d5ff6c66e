"""Unit tests for the bounded per-stream buffer with disk spill."""

import os
import threading
import time

import pytest

from app.stream import (
    CANCELLED,
    FINISHED,
    STOPPED,
    StreamCancelledError,
    StreamState,
)


def _rec(i: int) -> dict:
    return {"request_id": f"r{i}", "status": 200, "duration_ms": i, "line_no": i}


def test_in_memory_order_and_at_most_once(tmp_path):
    s = StreamState("five_xx", str(tmp_path), max_memory=10)
    for i in range(5):
        assert s.publish(_rec(i)) is True

    batch = s.read_batch(max_records=10, wait_seconds=0.1)
    assert [r["request_id"] for r in batch] == [f"r{i}" for i in range(5)]

    # Nothing left; a zero-wait read returns an empty batch (scan not finished
    # here, so it simply times out immediately).
    assert s.read_batch(max_records=10, wait_seconds=0.01) == []


def test_spill_when_memory_full_and_order_preserved(tmp_path):
    s = StreamState("five_xx", str(tmp_path), max_memory=2)
    for i in range(7):
        s.publish(_rec(i))

    stats = s.stats()
    # Once the spill opens, the in-memory backlog is moved to disk and all 7
    # records live in the private spill; RAM holds nothing beyond the limit.
    assert stats["memory_records"] == 0
    assert stats["spill_records"] == 7
    assert os.path.exists(stats["spill_file"])

    s.finish()  # close the writer so the drained spill can be reclaimed
    batch = s.read_batch(max_records=100, wait_seconds=0.01)
    assert [r["request_id"] for r in batch] == [f"r{i}" for i in range(7)]

    # Spill file must be removed once fully drained; counters consistent.
    stats = s.stats()
    assert stats["spill_records"] == 0
    assert stats["spill_file"] is None
    assert stats["memory_records"] == 0
    assert stats["published"] == 7
    assert stats["delivered"] == 7
    assert [p for p in os.listdir(tmp_path)] == []


def test_batched_reads_interleave_with_spilling(tmp_path):
    s = StreamState("slow", str(tmp_path), max_memory=2)
    for i in range(10):
        s.publish(_rec(i))

    seen = []
    while True:
        batch = s.read_batch(max_records=3, wait_seconds=0.01)
        if not batch:
            break
        seen.extend(r["request_id"] for r in batch)
    assert seen == [f"r{i}" for i in range(10)]


def test_cancel_deletes_private_spill(tmp_path):
    s = StreamState("five_xx", str(tmp_path), max_memory=1)
    for i in range(6):
        s.publish(_rec(i))
    spill = s.stats()["spill_file"]
    assert spill and os.path.exists(spill)

    s.cancel()
    stats = s.stats()
    assert stats["state"] == CANCELLED
    assert stats["memory_records"] == 0
    assert stats["spill_records"] == 0
    assert not os.path.exists(spill)

    with pytest.raises(StreamCancelledError):
        s.read_batch(wait_seconds=0.01)

    # Further publishes are dropped silently.
    assert s.publish(_rec(99)) is False
    assert s.stats()["published"] == 6


def test_cancel_one_stream_does_not_touch_the_other(tmp_path):
    a = StreamState("five_xx", str(tmp_path), max_memory=1)
    b = StreamState("slow", str(tmp_path), max_memory=1)
    for i in range(5):
        a.publish(_rec(i))
        b.publish(_rec(100 + i))

    a.cancel()
    batch_b = b.read_batch(max_records=100, wait_seconds=0.01)
    assert [r["request_id"] for r in batch_b] == [
        f"r{100 + i}" for i in range(5)
    ]


def test_stop_keeps_backlog_and_discards_new_records(tmp_path):
    s = StreamState("slow", str(tmp_path), max_memory=2)
    for i in range(4):
        s.publish(_rec(i))
    spill = s.stats()["spill_file"]
    assert spill and os.path.exists(spill)

    s.stop()
    assert s.stats()["state"] == STOPPED
    assert os.path.exists(spill)  # stop must not delete the spill
    assert s.publish(_rec(40)) is False

    # Existing backlog remains readable, in order.
    batch = s.read_batch(max_records=100, wait_seconds=0.01)
    assert [r["request_id"] for r in batch] == ["r0", "r1", "r2", "r3"]


def test_finished_marker_ends_empty_reads(tmp_path):
    s = StreamState("five_xx", str(tmp_path), max_memory=10)
    s.publish(_rec(0))
    s.finish()
    assert s.stats()["state"] == FINISHED

    first = s.read_batch(max_records=10, wait_seconds=5)
    assert len(first) == 1
    # Immediate empty response once finished and drained (no timeout wait).
    start = time.monotonic()
    second = s.read_batch(max_records=10, wait_seconds=5)
    assert second == []
    assert time.monotonic() - start < 0.5


def test_waiting_reader_is_unblocked_by_publish(tmp_path):
    s = StreamState("five_xx", str(tmp_path), max_memory=10)
    result = []

    def reader():
        result.extend(s.read_batch(max_records=10, wait_seconds=5))

    t = threading.Thread(target=reader)
    t.start()
    time.sleep(0.1)
    s.publish(_rec(7))
    t.join(timeout=2)
    assert [r["request_id"] for r in result] == ["r7"]


def test_waiting_reader_is_unblocked_by_cancel(tmp_path):
    s = StreamState("five_xx", str(tmp_path), max_memory=10)
    errors = []

    def read():
        try:
            s.read_batch(max_records=10, wait_seconds=5)
        except StreamCancelledError as exc:
            errors.append(exc)

    t = threading.Thread(target=read)
    t.start()
    time.sleep(0.1)
    s.cancel()
    t.join(timeout=2)
    assert not t.is_alive()
    assert len(errors) == 1


def test_max_memory_must_be_positive(tmp_path):
    with pytest.raises(ValueError):
        StreamState("x", str(tmp_path), max_memory=0)


def test_concurrent_read_during_spill_never_loses_records(tmp_path):
    """Regression for the temporary-EOF race.

    A reader can reach the current end of the spill file while the scanner
    is still appending.  It must NOT delete the file or lose records; all
    records must eventually be delivered in order.
    """
    s = StreamState("five_xx", str(tmp_path), max_memory=1)
    total = 500
    stop = threading.Event()

    def producer():
        for i in range(total):
            s.publish(_rec(i))
        s.finish()
        stop.set()

    t = threading.Thread(target=producer)
    t.start()

    seen = []
    while True:
        batch = s.read_batch(max_records=4, wait_seconds=0.05)
        seen.extend(r["request_id"] for r in batch)
        if stop.is_set():
            stats = s.stats()
            if stats["memory_records"] == 0 and stats["spill_records"] == 0:
                break

    t.join(timeout=5)
    assert seen == [f"r{i}" for i in range(total)]
    # Spill file removed only after the writer closed and everything drained.
    assert s.stats()["spill_file"] is None
    assert os.listdir(tmp_path) == []
    assert s.stats()["delivered"] == total
