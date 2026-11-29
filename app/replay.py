"""Concurrency replay: peak in-flight request analysis for one uploaded log.

When an upload opts in (``enable_replay=true``), every **non-empty** log line
must describe one request occupancy interval in integer milliseconds::

    [end_time_ms - duration_ms, end_time_ms)

The request counts as in-flight from its start timestamp and leaves at its
end timestamp (half-open: a request ending at *t* and another starting at *t*
never overlap at *t*).  Lines may arrive out of order, so the raw scan cannot
compute the peak directly.

Bounded-memory design
---------------------
During the single shared gzip pass the scanner feeds each raw line to
:meth:`ReplayState.observe_line`.  The two events of an interval
``(start, +1)`` / ``(end, -1)`` are buffered up to a fixed chunk size and then
spooled to a sorted binary run file.  After the scan, a background thread
merges the runs with a capped fan-in external merge sort (each merge step
opens at most ``fan_in`` readers) and sweeps the globally ordered events.
Neither step keeps more than a constant number of events in RAM, so analysis
memory does not grow with the number of log lines.

Lifecycle
---------
``pending`` -> ``processing`` -> ``ready``
                  \\----------> ``failed``

* ``pending``    scan in progress, events being spooled
* ``processing`` scan finished, merge/sweep running in the background
* ``ready``      report available (an empty log yields peak 0, empty interval)
* ``failed``     decompression failed or a non-empty line could not be
                 restored to an occupancy interval; the reason is recorded
"""

from __future__ import annotations

import heapq
import json
import os
import struct
import threading
from itertools import groupby
from typing import Any, Optional

# Accepted field aliases (duration aliases mirror the two existing streams).
_END_KEYS = ("end_time_ms", "end_ts_ms", "ended_at_ms", "end_ms")
_DURATION_KEYS = ("duration_ms", "duration", "latency_ms", "elapsed_ms")

# One event: signed 64-bit millisecond timestamp + signed 8-bit delta (+1/-1).
_EVENT = struct.Struct("<qB")
# Convert the unsigned byte back to a signed delta when reading.
_DELTA_BIAS = 256
_READ_BLOCK_EVENTS = 4096

# Lifecycle states.
PENDING = "pending"
PROCESSING = "processing"
READY = "ready"
FAILED = "failed"

DEFAULT_CHUNK_SIZE = int(os.environ.get("REPLAY_SORT_CHUNK", "10000"))
DEFAULT_FAN_IN = int(os.environ.get("REPLAY_MERGE_FAN_IN", "32"))


class ReplayLineError(ValueError):
    """Raised when a non-empty line cannot be restored to an interval."""


def _pick(record: dict[str, Any], keys: tuple[str, ...]):
    for key in keys:
        if key in record:
            return record[key]
    return None


def _is_plain_int(value: Any) -> bool:
    """True only for genuine integers (booleans are rejected explicitly)."""
    return isinstance(value, int) and not isinstance(value, bool)


def parse_interval(line_no: int, raw_line: str) -> tuple[int, int]:
    """Restore one occupancy interval ``(start_ms, end_ms)`` from a raw line.

    Raises :class:`ReplayLineError` with a human-readable reason when the
    line cannot be restored (bad JSON, missing/typed fields, non-positive
    duration, or an end timestamp that precedes the derived start).
    """
    try:
        record = json.loads(raw_line)
    except json.JSONDecodeError as exc:
        raise ReplayLineError(f"line {line_no}: invalid JSON: {exc.msg}") from exc
    if not isinstance(record, dict):
        raise ReplayLineError(f"line {line_no}: expected a JSON object")

    end_raw = _pick(record, _END_KEYS)
    duration_raw = _pick(record, _DURATION_KEYS)
    if end_raw is None:
        raise ReplayLineError(
            f"line {line_no}: missing UTC end timestamp "
            f"(accepted keys: {', '.join(_END_KEYS)})"
        )
    if duration_raw is None:
        raise ReplayLineError(
            f"line {line_no}: missing duration in milliseconds "
            f"(accepted keys: {', '.join(_DURATION_KEYS)})"
        )
    if not _is_plain_int(end_raw):
        raise ReplayLineError(
            f"line {line_no}: end timestamp must be an integer number "
            f"of milliseconds"
        )
    if not _is_plain_int(duration_raw):
        raise ReplayLineError(
            f"line {line_no}: duration must be an integer number "
            f"of milliseconds"
        )
    if end_raw < 0:
        raise ReplayLineError(
            f"line {line_no}: end timestamp must be a non-negative UTC "
            f"millisecond value"
        )
    if duration_raw <= 0:
        raise ReplayLineError(f"line {line_no}: duration must be greater than 0")
    if end_raw < duration_raw:
        raise ReplayLineError(
            f"line {line_no}: end timestamp ({end_raw}) precedes the "
            f"derived start ({end_raw - duration_raw}); duration exceeds "
            f"the end timestamp"
        )
    return end_raw - duration_raw, end_raw


def sweep_peak(events) -> tuple[int, Optional[int], Optional[int]]:
    """Sweep globally ordered ``(timestamp_ms, delta)`` events.

    Returns ``(peak_concurrency, peak_start_ms, peak_end_ms)`` where the
    interval is the *earliest* contiguous stretch holding the peak.  For an
    empty event stream the peak is 0 and the interval endpoints are ``None``.
    Events sharing a timestamp are applied as one group, and end events
    (``-1``) sort before start events (``+1``) so the half-open semantics
    hold at touching intervals: a net-zero group (one request leaves while
    another arrives at the same timestamp) keeps the current stretch open.
    """
    current = 0
    peak = 0
    peak_start: Optional[int] = None
    peak_end: Optional[int] = None

    for ts, group in groupby(events, key=lambda event: event[0]):
        before = current
        current += sum(delta for _, delta in group)
        if current > peak:
            # A new, higher peak supersedes any earlier (lower) stretch.
            peak = current
            peak_start = ts
            peak_end = None
        elif (
            before >= peak
            and current < peak
            and peak_end is None
            and peak_start is not None
        ):
            # The level actually drops below the peak at this timestamp,
            # which closes the earliest stretch that reached it.
            peak_end = ts

    # Defensive fallback: normally a final end-event drop closes every
    # non-empty stretch, since occupancy must return to zero.
    if peak > 0 and peak_end is None:
        peak_end = ts
    return peak, peak_start, peak_end


class ReplayState:
    """Spools interval events, then externally sorts and analyses them."""

    def __init__(
        self,
        replay_dir: str,
        chunk_size: int = DEFAULT_CHUNK_SIZE,
        fan_in: int = DEFAULT_FAN_IN,
    ) -> None:
        if chunk_size < 1:
            raise ValueError("replay chunk_size must be >= 1")
        if fan_in < 2:
            raise ValueError("replay fan_in must be >= 2")
        os.makedirs(replay_dir, exist_ok=True)
        self._dir = replay_dir
        self._chunk_size = chunk_size
        self._fan_in = fan_in

        self._lock = threading.Lock()
        self._cond = threading.Condition(self._lock)

        self.state: str = PENDING
        self.error: Optional[str] = None
        self.peak_concurrency: Optional[int] = None
        self.peak_start_ms: Optional[int] = None
        self.peak_end_ms: Optional[int] = None

        self._buffer: list[tuple[int, int]] = []
        self._runs: list[str] = []
        self._run_seq = 0
        self.event_count = 0          # individual events spooled (2 per request)
        self.request_count = 0        # valid intervals restored
        self.max_buffered_events = 0  # RAM high-water mark of the chunk buffer
        self.merge_phases = 0         # external-sort phases actually executed

        self._thread: Optional[threading.Thread] = None
        self._cancelled = False

    # ------------------------------------------------------------------ #
    # Producer side: driven by the single scanner thread
    # ------------------------------------------------------------------ #
    def observe_line(self, line_no: int, raw_line: str) -> None:
        """Validate one non-empty line and spool its two boundary events."""
        with self._cond:
            if self.state == FAILED or self._cancelled:
                return
            try:
                start_ms, end_ms = parse_interval(line_no, raw_line)
            except ReplayLineError as exc:
                self._fail_locked(str(exc))
                return
            self._buffer.append((start_ms, 1))
            self._buffer.append((end_ms, -1))
            self.event_count += 2
            self.request_count += 1
            if len(self._buffer) >= self._chunk_size:
                self._flush_locked()

    def scan_failed(self, reason: str) -> None:
        """Record a decompression failure (scanner thread)."""
        with self._cond:
            if self.state != FAILED:
                self._fail_locked(reason)

    def scan_complete(self) -> None:
        """Scanner finished: flush the tail and kick off analysis."""
        with self._cond:
            if self.state == FAILED or self._cancelled:
                # Discard anything still buffered; the report is already final.
                self._buffer.clear()
                self._cleanup_runs_locked()
                self._cond.notify_all()
                return
            self._flush_locked()
            if self.event_count == 0:
                # Empty log: peak 0 with an empty interval.
                self.peak_concurrency = 0
                self.state = READY
                self._cond.notify_all()
                return
            self.state = PROCESSING
            runs = list(self._runs)

        self._thread = threading.Thread(
            target=self._compute, args=(runs,), name="replay-analyze", daemon=True
        )
        self._thread.start()

    # ------------------------------------------------------------------ #
    # Background external merge sort + sweep
    # ------------------------------------------------------------------ #
    def _compute(self, initial_runs: list[str]) -> None:
        runs = list(initial_runs)
        try:
            while len(runs) > 1:
                merged: list[str] = []
                for offset in range(0, len(runs), self._fan_in):
                    group = runs[offset : offset + self._fan_in]
                    out_path = self._next_run_path()
                    self._merge_run_files(group, out_path)
                    for path in group:
                        self._remove_file(path)
                    merged.append(out_path)
                runs = merged
                with self._cond:
                    # Track every generated run so cleanup never orphans one.
                    self._runs = list(runs)
                    self.merge_phases += 1
                    if self._cancelled:
                        self._fail_locked("replay cancelled because job was deleted")
                        self._cleanup_runs_locked()
                        return

            peak, start, end = sweep_peak(self._iter_events(runs[0]))
            with self._cond:
                if self._cancelled:
                    self._fail_locked("replay cancelled because job was deleted")
                    self._cleanup_runs_locked()
                    return
                self.peak_concurrency = peak
                self.peak_start_ms = start
                self.peak_end_ms = end
                self.state = READY
                self._cleanup_runs_locked()
                self._cond.notify_all()
        except (OSError, struct.error) as exc:
            with self._cond:
                self._fail_locked(f"replay analysis failed: {exc}")
                self._cleanup_runs_locked()
                self._cond.notify_all()

    def cancel(self) -> None:
        """Job deletion: stop analysis and drop spooled run files."""
        with self._cond:
            self._cancelled = True
            self._buffer.clear()
            if self.state in (PENDING, PROCESSING):
                self._fail_locked("replay cancelled because job was deleted")
            self._cleanup_runs_locked()
            self._cond.notify_all()

    def join(self, timeout: Optional[float] = None) -> None:
        if self._thread is not None:
            self._thread.join(timeout)

    # ------------------------------------------------------------------ #
    # Run-file primitives (all callers hold no long-lived lock while doing I/O)
    # ------------------------------------------------------------------ #
    def _next_run_path(self) -> str:
        with self._cond:
            self._run_seq += 1
            seq = self._run_seq
        return os.path.join(self._dir, f"run-{seq:08d}.ev")

    def _flush_locked(self) -> None:
        if not self._buffer:
            return
        self.max_buffered_events = max(
            self.max_buffered_events, len(self._buffer)
        )
        self._buffer.sort()  # end events (-1) precede start events (+1) on ties
        self._run_seq += 1
        path = os.path.join(self._dir, f"run-{self._run_seq:08d}.ev")
        with open(path, "wb") as fh:
            fh.write(b"".join(_EVENT.pack(ts, delta & 0xFF)
                              for ts, delta in self._buffer))
        self._runs.append(path)
        self._buffer.clear()

    def _iter_events(self, path: str):
        with open(path, "rb") as fh:
            while True:
                data = fh.read(_READ_BLOCK_EVENTS * _EVENT.size)
                if not data:
                    return
                for ts, delta_byte in _EVENT.iter_unpack(data):
                    delta = delta_byte - _DELTA_BIAS if delta_byte > 127 else delta_byte
                    yield ts, delta

    def _merge_run_files(self, paths: list[str], out_path: str) -> None:
        readers = [self._iter_events(path) for path in paths]
        with open(out_path, "wb") as out:
            # heapq.merge keeps one head item per reader (bounded by fan_in)
            # and orders (ts, delta) tuples so -1 precedes +1 on ties.
            for ts, delta in heapq.merge(*readers):
                out.write(_EVENT.pack(ts, delta & 0xFF))

    def _cleanup_runs_locked(self) -> None:
        for path in self._runs:
            self._remove_file(path)
        self._runs.clear()

    @staticmethod
    def _remove_file(path: str) -> None:
        try:
            os.remove(path)
        except FileNotFoundError:
            pass
        except OSError:
            pass

    def _fail_locked(self, reason: str) -> None:
        self.state = FAILED
        self.error = reason
        self._buffer.clear()
        self._cond.notify_all()

    # ------------------------------------------------------------------ #
    # Introspection
    # ------------------------------------------------------------------ #
    def snapshot(self) -> dict[str, Any]:
        with self._cond:
            return {
                "enabled": True,
                "state": self.state,
                "error": self.error,
                "peak_concurrency": self.peak_concurrency,
                "peak_start_ms": self.peak_start_ms,
                "peak_end_ms": self.peak_end_ms,
                "request_count": self.request_count,
                "event_count": self.event_count,
                "max_buffered_events": self.max_buffered_events,
                "merge_phases": self.merge_phases,
                "chunk_size": self._chunk_size,
                "fan_in": self._fan_in,
            }
