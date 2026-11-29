"""Job manager: one gzip decompression scan feeding two streams.

For every uploaded NDJSON gzip log a background scanner thread opens the
file exactly once, decompresses and parses it in a single pass, and routes
each matching record to the ``five_xx`` and/or ``slow`` :class:`StreamState`
instances.  A record can land on both streams (e.g. a slow 500), but within
each stream every record is delivered exactly once in original order.
"""

from __future__ import annotations

import gzip
import json
import os
import threading
import uuid
from dataclasses import dataclass, field
from typing import Any, Optional

from .replay import ReplayState
from .stream import StreamState

FIVE_XX = "five_xx"
SLOW = "slow"
STREAM_NAMES = (FIVE_XX, SLOW)

# Accepted field aliases for the three documented line fields.
_ID_KEYS = ("request_id", "id", "req_id")
_STATUS_KEYS = ("status", "status_code", "code")
_DURATION_KEYS = ("duration_ms", "duration", "latency_ms", "elapsed_ms")

GZIP_MAGIC = b"\x1f\x8b"


def _pick(record: dict[str, Any], keys: tuple[str, ...]):
    for key in keys:
        if key in record:
            return record[key]
    return None


@dataclass
class ScanError:
    message: str
    line_no: Optional[int] = None


@dataclass
class Job:
    job_id: str
    gzip_path: str
    spill_dir: str
    slow_threshold_ms: float
    max_memory: int
    streams: dict[str, StreamState]
    replay: Optional[ReplayState] = None
    _thread: threading.Thread | None = field(default=None, repr=False)

    # Scanner accounting
    lines_total: int = 0
    lines_invalid: int = 0
    error: Optional[ScanError] = None
    _lock: threading.Lock = field(default_factory=threading.Lock, repr=False)

    def start(self) -> None:
        self._thread = threading.Thread(
            target=self._scan, name=f"scan-{self.job_id}", daemon=True
        )
        self._thread.start()

    # ------------------------------------------------------------------ #
    # Single-pass scanner
    # ------------------------------------------------------------------ #
    def _scan(self) -> None:
        decompression_failed = False
        try:
            # gzip.open handles decompression while we iterate the text
            # lines: the underlying file is opened exactly once.  The two
            # existing streams and the optional replay analysis all share
            # this single decompression pass.
            with gzip.open(self.gzip_path, "rt", encoding="utf-8") as fh:
                for line_no, line in enumerate(fh, start=1):
                    line = line.strip()
                    if not line:
                        continue
                    if self.replay is not None:
                        # Replay mode is strict: every non-empty line must
                        # restore to an occupancy interval; a bad line marks
                        # the replay failed but does not interrupt this shared
                        # scan (the two streams keep tolerating bad lines).
                        self.replay.observe_line(line_no, line)
                    with self._lock:
                        self.lines_total += 1
                    try:
                        record = json.loads(line)
                    except json.JSONDecodeError:
                        with self._lock:
                            self.lines_invalid += 1
                        continue
                    if not isinstance(record, dict):
                        with self._lock:
                            self.lines_invalid += 1
                        continue

                    normalized = self._normalize(record, line_no)
                    if normalized is None:
                        with self._lock:
                            self.lines_invalid += 1
                        continue

                    status = normalized["status"]
                    duration = normalized["duration_ms"]
                    if status >= 500:
                        self.streams[FIVE_XX].publish(normalized)
                    if duration >= self.slow_threshold_ms:
                        self.streams[SLOW].publish(normalized)
        except (OSError, EOFError, gzip.BadGzipFile) as exc:
            decompression_failed = True
            with self._lock:
                self.error = ScanError(f"decompression failed: {exc}")
            if self.replay is not None:
                self.replay.scan_failed(
                    f"decompression failed: {exc}"
                )
        finally:
            for stream in self.streams.values():
                stream.finish()
            if self.replay is not None and not decompression_failed:
                # On decompression failure the replay already recorded the
                # reason via scan_failed(); do not overwrite it.
                self.replay.scan_complete()

    @staticmethod
    def _normalize(record: dict[str, Any], line_no: int):
        request_id = _pick(record, _ID_KEYS)
        status_raw = _pick(record, _STATUS_KEYS)
        duration_raw = _pick(record, _DURATION_KEYS)
        if request_id is None or status_raw is None or duration_raw is None:
            return None
        try:
            status = int(status_raw)
            duration = float(duration_raw)
        except (TypeError, ValueError):
            return None
        return {
            "request_id": str(request_id),
            "status": status,
            "duration_ms": duration,
            "line_no": line_no,
        }

    # ------------------------------------------------------------------ #
    def join(self, timeout: Optional[float] = None) -> None:
        if self._thread is not None:
            self._thread.join(timeout)

    def is_scan_done(self) -> bool:
        return self._thread is not None and not self._thread.is_alive()

    def snapshot(self) -> dict[str, Any]:
        with self._lock:
            snap = {
                "job_id": self.job_id,
                "slow_threshold_ms": self.slow_threshold_ms,
                "max_memory": self.max_memory,
                "scan_done": self.is_scan_done(),
                "lines_total": self.lines_total,
                "lines_invalid": self.lines_invalid,
                "error": None
                if self.error is None
                else {"message": self.error.message, "line_no": self.error.line_no},
                "gzip_file": self.gzip_path,
                "streams": {
                    name: stream.stats() for name, stream in self.streams.items()
                },
            }
        if self.replay is not None:
            snap["replay"] = self.replay.snapshot()
        else:
            snap["replay"] = {"enabled": False}
        return snap


class JobManager:
    def __init__(self, data_dir: str, default_max_memory: int) -> None:
        self.data_dir = data_dir
        self.default_max_memory = default_max_memory
        try:
            os.makedirs(data_dir, exist_ok=True)
        except OSError:
            # The directory may be provided later (tests swap the manager)
            # or become available via a mounted volume; create_job will
            # surface a concrete error if the path is genuinely unusable.
            pass
        self._jobs: dict[str, Job] = {}
        self._guard = threading.Lock()

    def create_job(
        self,
        payload: bytes,
        slow_threshold_ms: float,
        max_memory: Optional[int] = None,
        enable_replay: bool = False,
    ) -> Job:
        if not payload.startswith(GZIP_MAGIC):
            raise ValueError("uploaded file is not gzip (missing 1f 8b magic)")
        if slow_threshold_ms < 0:
            raise ValueError("slow_threshold_ms must be >= 0")
        limit = max_memory or self.default_max_memory
        if limit < 1:
            raise ValueError("max_memory must be >= 1")

        job_id = uuid.uuid4().hex
        job_dir = os.path.join(self.data_dir, job_id)
        spill_dir = os.path.join(job_dir, "spill")
        os.makedirs(spill_dir, exist_ok=True)
        replay_dir = os.path.join(job_dir, "replay")

        gzip_path = os.path.join(job_dir, "input.ndjson.gz")
        with open(gzip_path, "wb") as fh:
            fh.write(payload)

        streams = {
            name: StreamState(name=name, spill_dir=spill_dir, max_memory=limit)
            for name in STREAM_NAMES
        }
        replay = ReplayState(replay_dir=replay_dir) if enable_replay else None
        job = Job(
            job_id=job_id,
            gzip_path=gzip_path,
            spill_dir=spill_dir,
            slow_threshold_ms=float(slow_threshold_ms),
            max_memory=limit,
            streams=streams,
            replay=replay,
        )
        with self._guard:
            self._jobs[job_id] = job
        job.start()
        return job

    def get(self, job_id: str) -> Optional[Job]:
        with self._guard:
            return self._jobs.get(job_id)

    def require(self, job_id: str) -> Job:
        job = self.get(job_id)
        if job is None:
            raise KeyError(job_id)
        return job

    def delete_job(self, job_id: str) -> None:
        with self._guard:
            job = self._jobs.pop(job_id, None)
        if job is None:
            return
        for stream in job.streams.values():
            stream.cancel()
        if job.replay is not None:
            job.replay.cancel()
            job.replay.join(timeout=5)
        job.join(timeout=5)
        _remove_tree(os.path.join(self.data_dir, job_id))

    def list_jobs(self) -> list[dict[str, Any]]:
        with self._guard:
            jobs = list(self._jobs.values())
        return [job.snapshot() for job in jobs]


def _remove_tree(path: str) -> None:
    if not os.path.exists(path):
        return
    for root, dirs, files in os.walk(path, topdown=False):
        for name in files:
            try:
                os.remove(os.path.join(root, name))
            except OSError:
                pass
        for name in dirs:
            try:
                os.rmdir(os.path.join(root, name))
            except OSError:
                pass
    try:
        os.rmdir(path)
    except OSError:
        pass
