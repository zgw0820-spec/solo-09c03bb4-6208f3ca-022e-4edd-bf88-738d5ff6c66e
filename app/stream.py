"""Per-subscriber bounded buffer with disk spill.

A :class:`StreamState` holds the matched records of one of the two output
streams (5xx / slow).  It is produced by the single scanner thread and
consumed by request worker threads through long-polling reads.

Guarantees
----------
* Original scan order is preserved.
* Each record is delivered to this stream at most once.
* At most ``max_memory`` unread records are kept in RAM; when the limit is
  reached the whole in-memory backlog is moved to a private spill file and
  every later record is appended there until the file is fully drained, so
  the on-disk portion always precedes any in-memory portion.
* The scanner never blocks on a slow/stopped consumer: overflow goes to disk.
* Reads and writes run concurrently.  A read that reaches a temporary EOF
  while the scanner still has the spill file open keeps its position and
  does **not** delete anything; the file is only removed once the writer
  has closed and every record has been drained.
* ``cancel()`` deletes the spill file immediately and stops all further
  buffering for the stream without touching the other stream.
"""

from __future__ import annotations

import json
import os
import threading
from typing import Any, Optional

# Lifecycle states
ACTIVE = "active"        # producer may still publish; reads are allowed
STOPPED = "stopped"      # reader detached; keep backlog, discard new matches
CANCELLED = "cancelled"  # reader gave up; private spill deleted, no buffering
FINISHED = "finished"    # scanner finished; backlog still readable until drained


class StreamCancelledError(Exception):
    """Raised when a read is attempted on a cancelled stream."""


class StreamState:
    def __init__(self, name: str, spill_dir: str, max_memory: int) -> None:
        if max_memory < 1:
            raise ValueError("max_memory must be >= 1")
        self.name = name
        self._spill_dir = spill_dir
        self.max_memory = max_memory

        self._lock = threading.Lock()
        self._cond = threading.Condition(self._lock)

        # Newest unread records live here while everything fits in RAM
        # (capped at max_memory).  Once the spill opens, _memory is drained
        # into it and left empty; the spill then holds the whole queue.
        self._memory: list[dict[str, Any]] = []
        # Oldest unread records.  While open, the spill is the entire queue;
        # it always precedes any records still held in _memory in scan order.
        self._spill_path: Optional[str] = None
        self._spill_handle: Any = None  # append handle while scanner is writing
        self._spill_writer_open = False
        self._spill_read_pos = 0
        self._spill_records = 0

        self.state: str = ACTIVE
        self._finished = False        # scanner completed (or errored)
        self.published = 0            # total matched records accepted
        self.delivered = 0            # records handed out via read_batch
        self.spilled = 0              # total records ever written to disk

    # ------------------------------------------------------------------ #
    # Producer side (scanner thread)
    # ------------------------------------------------------------------ #
    def publish(self, record: dict[str, Any]) -> bool:
        """Buffer one matched record.

        Returns ``True`` if buffered, ``False`` if the stream is
        stopped/cancelled.  Never blocks: when RAM is full the backlog is
        moved to the private spill file, and from then on every new record is
        appended directly to that file until it is fully drained.
        """
        with self._cond:
            if self.state in (CANCELLED, STOPPED):
                return False

            if self._spill_handle is not None:
                # Spill mode: the file is the growing tail of the queue and
                # _memory (the pre-spill records) is left untouched by the
                # writer, so concurrent readers cannot race on it.
                self._write_spill_locked(record)
            elif len(self._memory) >= self.max_memory:
                # RAM limit reached: move the whole in-memory backlog to disk
                # first so the spill remains the oldest part of the queue.
                self._ensure_spill_open_locked()
                for queued in self._memory:
                    self._write_spill_locked(queued)
                self._memory.clear()
                self._write_spill_locked(record)
            else:
                self._memory.append(record)

            self.published += 1
            self._cond.notify_all()
            return True

    def _ensure_spill_open_locked(self) -> None:
        if self._spill_handle is None:
            self._spill_path = os.path.join(
                self._spill_dir, f"spill-{self.name}-{id(self)}.ndjson"
            )
            self._spill_handle = open(self._spill_path, "a", encoding="utf-8")
            self._spill_writer_open = True

    def _write_spill_locked(self, record: dict[str, Any]) -> None:
        self._spill_handle.write(json.dumps(record, ensure_ascii=False) + "\n")
        self._spill_handle.flush()
        self._spill_records += 1
        self.spilled += 1

    def _close_writer_locked(self) -> None:
        if self._spill_handle is not None:
            try:
                self._spill_handle.close()
            except OSError:
                pass
            self._spill_handle = None
        self._spill_writer_open = False

    def finish(self) -> None:
        """Mark end of scan; remaining backlog stays readable until drained."""
        with self._cond:
            if self.state == ACTIVE:
                self.state = FINISHED
            self._finished = True
            self._close_writer_locked()
            self._cond.notify_all()

    # ------------------------------------------------------------------ #
    # Consumer side (request worker threads)
    # ------------------------------------------------------------------ #
    def stop(self) -> None:
        """Reader detaches.

        In-progress reads unblock immediately; buffered records are retained
        (spill file is kept) and new matches are discarded.  Unlike
        :meth:`cancel`, the private spill file is not deleted.
        """
        with self._cond:
            if self.state in (CANCELLED, STOPPED):
                return
            self.state = STOPPED
            self._close_writer_locked()
            self._cond.notify_all()

    def cancel(self) -> None:
        """Destroy the stream: delete its private spill and stop buffering."""
        with self._cond:
            self.state = CANCELLED
            self._close_writer_locked()
            self._delete_spill_locked()
            self._spill_path = None
            self._memory.clear()
            self._spill_records = 0
            self._spill_read_pos = 0
            self._cond.notify_all()

    def read_batch(self, max_records: int = 100, wait_seconds: float = 5.0):
        """Read up to ``max_records`` records, waiting briefly for data.

        Spill records are served first (oldest), then the in-memory buffer.
        Blocks at most ``wait_seconds`` while the scan is active.
        """
        with self._cond:
            if self.state == CANCELLED:
                raise StreamCancelledError(self.name)

            blocking = self.state == ACTIVE and not self._finished
            if not self._has_data_locked() and blocking:
                self._cond.wait(timeout=max(0.0, wait_seconds))
            if self.state == CANCELLED:
                raise StreamCancelledError(self.name)

            batch: list[dict[str, Any]] = []
            remaining = max_records

            # 1. Spill first (it is the oldest prefix of the queue).
            while remaining > 0 and self._spill_path is not None:
                part = self._read_spill_locked(remaining)
                if not part:
                    break
                batch.extend(part)
                remaining -= len(part)

            # 2. Then the in-memory suffix.
            while remaining > 0 and self._memory:
                batch.append(self._memory.pop(0))
                remaining -= 1

            self.delivered += len(batch)
            return batch

    def _read_spill_locked(self, limit: int) -> list[dict[str, Any]]:
        path = self._spill_path
        if path is None:
            return []
        records: list[dict[str, Any]] = []
        try:
            with open(path, "r", encoding="utf-8") as fh:
                fh.seek(self._spill_read_pos)
                while len(records) < limit:
                    line = fh.readline()
                    if not line:
                        break  # EOF for now
                    records.append(json.loads(line))
                self._spill_read_pos = fh.tell()
        except (OSError, json.JSONDecodeError):
            # Our own private data; on corruption return what we have and
            # leave position/file untouched so the state stays consistent.
            return records

        self._spill_records -= len(records)

        # Only reclaim the file once the writer is done AND every record has
        # been consumed.  A temporary EOF while the writer is open leaves the
        # path and read position intact for the next call.
        if self._spill_records <= 0 and not self._spill_writer_open:
            self._delete_spill_locked()
            self._spill_path = None
            self._spill_read_pos = 0
            self._spill_records = 0
        return records

    def _delete_spill_locked(self) -> None:
        if self._spill_path and os.path.exists(self._spill_path):
            try:
                os.remove(self._spill_path)
            except OSError:
                pass

    # ------------------------------------------------------------------ #
    # Introspection
    # ------------------------------------------------------------------ #
    def _has_data_locked(self) -> bool:
        return bool(self._memory) or self._spill_records > 0

    def stats(self) -> dict[str, Any]:
        with self._cond:
            return {
                "name": self.name,
                "state": self.state,
                "max_memory": self.max_memory,
                "memory_records": len(self._memory),
                "spill_records": self._spill_records,
                "spill_file": self._spill_path,
                "spill_writer_open": self._spill_writer_open,
                "published": self.published,
                "delivered": self.delivered,
                "spilled_total": self.spilled,
                "finished": self._finished,
            }
