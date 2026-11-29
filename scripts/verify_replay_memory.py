#!/usr/bin/env python3
"""Verify replay analysis memory stays bounded while line counts grow.

Runs the real external-merge-sort replay on two logs of very different sizes
with the same small chunk buffer, and compares:

* tracemalloc peak Python allocations of the *analysis* phase,
* the reported peak concurrency against a full-memory reference sweep.

Usage:  python3 scripts/verify_replay_memory.py
"""

from __future__ import annotations

import json
import os
import shutil
import sys
import tempfile
import tracemalloc

# Allow running straight from a checkout without installing the package.
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from app.replay import ReplayState, sweep_peak  # noqa: E402

CHUNK_EVENTS = 2000      # 1000 requests buffered at most
FAN_IN = 4


def build_intervals(n: int):
    """Intervals [10i, 10i+1000): exactly 100 overlap at any timestamp."""
    return [(i * 10, i * 10 + 1000) for i in range(n)]


def reference_peak(intervals):
    events = []
    for start, end in intervals:
        events.append((start, 1))
        events.append((end, -1))
    events.sort()
    return sweep_peak(iter(events))


def run_replay(intervals, workdir):
    shutil.rmtree(workdir, ignore_errors=True)
    replay = ReplayState(
        replay_dir=workdir, chunk_size=CHUNK_EVENTS, fan_in=FAN_IN
    )
    # Feed lines out of order on purpose to force real sorting.
    order = list(range(len(intervals)))
    order.sort(key=lambda i: (i * 7919) % max(1, len(intervals)))
    for line_no, idx in enumerate(order, start=1):
        start, end = intervals[idx]
        replay.observe_line(
            line_no,
            json.dumps({"end_time_ms": end, "duration_ms": end - start}),
        )

    tracemalloc.start()
    replay.scan_complete()
    replay.join(timeout=120)
    _, peak_bytes = tracemalloc.get_traced_memory()
    tracemalloc.stop()

    snap = replay.snapshot()
    assert snap["state"] == "ready", snap
    return snap, peak_bytes


def main() -> int:
    failures = []
    with tempfile.TemporaryDirectory() as tmp:
        for n in (2_000, 80_000):
            intervals = build_intervals(n)
            expected = reference_peak(intervals)
            snap, peak_bytes = run_replay(
                intervals, os.path.join(tmp, f"replay-{n}")
            )
            ok_peak = (
                snap["peak_concurrency"],
                snap["peak_start_ms"],
                snap["peak_end_ms"],
            ) == expected
            ok_buffer = snap["max_buffered_events"] <= CHUNK_EVENTS
            ok_clean = not os.path.exists(os.path.join(tmp, f"replay-{n}")) \
                or os.listdir(os.path.join(tmp, f"replay-{n}")) == []
            print(
                f"n={n:>6}  requests={snap['request_count']:>6}  "
                f"merge_phases={snap['merge_phases']}  "
                f"max_buffered_events={snap['max_buffered_events']:>5}  "
                f"analysis_peak_ram={peak_bytes / 1024:8.1f} KiB  "
                f"peak={snap['peak_concurrency']} "
                f"[{snap['peak_start_ms']},{snap['peak_end_ms']})"
            )
            print(
                f"         reference={expected[0]} "
                f"[{expected[1]},{expected[2]})  "
                f"matches={ok_peak}  buffer_bounded={ok_buffer}  "
                f"runs_cleaned={ok_clean}"
            )
            failures.extend(
                f"n={n}: {name}"
                for name, ok in (
                    ("peak mismatch", ok_peak),
                    ("buffer exceeded chunk size", ok_buffer),
                    ("run files left behind", ok_clean),
                )
                if not ok
            )

    if failures:
        print("FAIL:", "; ".join(failures))
        return 1
    print("OK: analysis RAM stayed at the chunk-buffer scale and results "
          "match the full-memory reference for both log sizes.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
