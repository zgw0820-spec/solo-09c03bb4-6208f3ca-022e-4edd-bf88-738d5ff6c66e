#!/usr/bin/env python3
"""End-to-end smoke test against a *running* server (real HTTP, no TestClient).

Usage:  python scripts/smoke_test.py [base_url]
Exits non-zero on any failed check and prints a PASS/FAIL summary.
"""

from __future__ import annotations

import gzip
import io
import json
import os
import sys
import time

import httpx

BASE = sys.argv[1] if len(sys.argv) > 1 else "http://127.0.0.1:8000"
THRESHOLD = 500
N_LINES = 500
MAX_MEMORY = 8  # tiny on purpose: forces disk spill


def build_log() -> bytes:
    buf = io.BytesIO()
    with gzip.open(buf, "wt", encoding="utf-8") as fh:
        for i in range(N_LINES):
            rec = {
                "request_id": f"req-{i:04d}",
                "status": 503 if i % 10 == 0 else (404 if i % 3 == 0 else 200),
                "duration_ms": 1000 if i % 7 == 0 else i,
            }
            fh.write(json.dumps(rec) + "\n")
        # one malformed line to prove resilience
        fh.write("this-is-not-json\n")
    return buf.getvalue()


def build_replay_log() -> bytes:
    """NDJSON whose every line carries an integer UTC end + positive duration.

    Intervals are written out of order on purpose:
      [100, 600), [200, 700), [650, 800), [0, 250)
    Timeline (half-open, end before start on ties):
      [0,100): 1   [100,200): 2   [200,250): 3   [250,600): 2
      [600,650): 1 [650,700): 2   [700,800): 1
    => peak 3, earliest stretch [200, 250).
    """
    rows = [
        {"request_id": "r1", "status": 200, "end_time_ms": 600, "duration_ms": 500},
        {"request_id": "r2", "status": 503, "end_time_ms": 700, "duration_ms": 500},
        {"request_id": "r3", "status": 200, "end_time_ms": 800, "duration_ms": 150},
        {"request_id": "r4", "status": 500, "end_time_ms": 250, "duration_ms": 250},
    ]
    buf = io.BytesIO()
    with gzip.open(buf, "wt", encoding="utf-8") as fh:
        for rec in rows:
            fh.write(json.dumps(rec) + "\n")
    return buf.getvalue()


def drain(client: httpx.Client, job_id: str, stream: str) -> list[dict]:
    out = []
    while True:
        r = client.get(
            f"{BASE}/jobs/{job_id}/streams/{stream}",
            params={"max_records": 37, "wait_seconds": 2},
            timeout=30,
        )
        r.raise_for_status()
        body = r.json()
        out.extend(body["records"])
        if body["finished"]:
            return out


def wait_replay(client: httpx.Client, job_id: str) -> dict:
    deadline = time.time() + 30
    while time.time() < deadline:
        body = client.get(f"{BASE}/jobs/{job_id}/replay").json()
        if body["state"] in ("ready", "failed"):
            return body
        time.sleep(0.1)
    raise AssertionError("replay never reached a terminal state")


def main() -> int:
    failures = []

    def check(cond: bool, label: str) -> None:
        print(("  PASS " if cond else "  FAIL ") + label)
        if not cond:
            failures.append(label)

    with httpx.Client(base_url=BASE, timeout=30) as client:
        print("== health ==")
        check(client.get("/healthz").json() == {"status": "ok"}, "healthz ok")

        print("== upload (small max_memory to force spill) ==")
        payload = build_log()
        r = client.post(
            "/jobs",
            files={"file": ("log.ndjson.gz", payload, "application/gzip")},
            data={"slow_threshold_ms": str(THRESHOLD), "max_memory": str(MAX_MEMORY)},
        )
        check(r.status_code == 201, f"upload 201 (got {r.status_code})")
        job = r.json()
        job_id = job["job_id"]
        check(job["max_memory"] == MAX_MEMORY, "configurable N accepted")

        print("== validation errors ==")
        bad = client.post(
            "/jobs",
            files={"file": ("x.gz", b"not gzip", "application/gzip")},
            data={"slow_threshold_ms": "100"},
        )
        check(bad.status_code == 400, "non-gzip rejected with 400")

        print("== drain both streams, check order + at-most-once ==")
        five = drain(client, job_id, "five_xx")
        slow = drain(client, job_id, "slow")
        exp_five = [f"req-{i:04d}" for i in range(N_LINES) if i % 10 == 0]
        exp_slow = [f"req-{i:04d}" for i in range(N_LINES) if i % 7 == 0]
        check([r["request_id"] for r in five] == exp_five, "5xx order & filter")
        check([r["request_id"] for r in slow] == exp_slow, "slow order & filter")
        check(len({r["request_id"] for r in five}) == len(five), "5xx no duplicates")
        check(len({r["request_id"] for r in slow}) == len(slow), "slow no duplicates")
        # records delivered once each; overlap (slow 5xx) appears on both streams
        both = {r["request_id"] for r in five} & {r["request_id"] for r in slow}
        check(both == {f"req-{i:04d}" for i in range(N_LINES)
                       if i % 10 == 0 and i % 7 == 0}, "overlap records on both")

        print("== spill was used and cleaned after drain ==")
        st = client.get(f"{BASE}/jobs/{job_id}").json()
        check(st["lines_invalid"] == 1, "malformed line counted, scan survived")
        check(st["scan_done"] is True, "scan finished")
        check(all(s["delivered"] == s["published"]
                  for s in st["streams"].values()), "every match delivered once")
        check(all(s["memory_records"] == 0 and s["spill_records"] == 0
                  for s in st["streams"].values()), "buffers drained to zero")
        spill_dir = os.path.join(
            os.environ.get("LOGS_DATA_DIR", "/data"), job_id, "spill"
        )
        check(not os.path.exists(spill_dir) or os.listdir(spill_dir) == [],
              f"no leftover spill files in {spill_dir}")

        print("== STOP: detach one stream, other still reads to end ==")
        r = client.post("/jobs",
                        files={"file": ("b.gz", build_log(), "application/gzip")},
                        data={"slow_threshold_ms": str(THRESHOLD),
                              "max_memory": "2"})
        j2 = r.json()["job_id"]
        first = client.get(f"{BASE}/jobs/{j2}/streams/slow",
                           params={"max_records": 5, "wait_seconds": 3}).json()
        check(first["count"] >= 1, "got a batch before stopping")
        stopped = client.post(f"{BASE}/jobs/{j2}/streams/slow/stop").json()
        check(stopped["state"] == "stopped", "slow stream marked stopped")
        five2 = drain(client, j2, "five_xx")
        check([r["request_id"] for r in five2] == exp_five,
              "other (5xx) stream still reads to end after stop")

        print("== CANCEL: private spill removed, other stream unaffected ==")
        r = client.post(
            "/jobs",
            files={"file": ("c.gz", build_log(), "application/gzip")},
            data={"slow_threshold_ms": "1", "max_memory": "1"})
        j3 = r.json()["job_id"]
        # Derive the spill directory from the API response so the check works
        # regardless of the server's LOGS_DATA_DIR (/data in the container).
        gzip_file = r.json()["gzip_file"]
        spill3 = gzip_file.rsplit("/input.ndjson.gz", 1)[0] + "/spill"
        # Wait until the scanner has actually spilled to disk.  On a fast
        # machine a fixed sleep can miss the window because finished spill
        # files are reclaimed as soon as they are drained.
        deadline = time.time() + 10
        before = set()
        while time.time() < deadline:
            before = set(os.listdir(spill3)) if os.path.isdir(spill3) else set()
            if any(f.startswith("spill-slow-") for f in before):
                break
            time.sleep(0.05)
        check(any(f.startswith("spill-slow-") for f in before),
              "slow spill file existed before cancel")
        canc = client.post(f"{BASE}/jobs/{j3}/streams/slow/cancel").json()
        check(canc["state"] == "cancelled", "slow stream cancelled")
        check(canc["memory_records"] == 0 and canc["spill_records"] == 0,
              "cancelled stream backlog zeroed")
        after = set(os.listdir(spill3)) if os.path.isdir(spill3) else set()
        check(not any(f.startswith("spill-slow-") for f in after),
              "slow private spill file deleted")
        conflict = client.get(f"{BASE}/jobs/{j3}/streams/slow")
        check(conflict.status_code == 409, "reading cancelled stream -> 409")
        five3 = drain(client, j3, "five_xx")
        check([r["request_id"] for r in five3] == exp_five,
              "5xx stream reads fully after the other was cancelled")

        print("== REPLAY: peak concurrency report ==")
        r = client.post(
            "/jobs",
            files={"file": ("replay.ndjson.gz", build_replay_log(),
                            "application/gzip")},
            data={"slow_threshold_ms": str(THRESHOLD),
                  "max_memory": "4", "enable_replay": "true"},
        )
        check(r.status_code == 201, f"replay upload 201 (got {r.status_code})")
        rj = r.json()["job_id"]
        check(r.json()["replay"]["enabled"] is True,
              "job snapshot shows replay enabled")
        report = wait_replay(client, rj)
        check(report["state"] == "ready", f"replay ready (got {report['state']})")
        check(report["peak_concurrency"] == 3,
              f"peak concurrency 3 (got {report['peak_concurrency']})")
        check((report["peak_start_ms"], report["peak_end_ms"]) == (200, 250),
              f"earliest peak interval [200,250) "
              f"(got [{report['peak_start_ms']},{report['peak_end_ms']}))")
        check(report["request_count"] == 4, "all 4 intervals restored")
        # Existing two streams still read to the end on a replay-enabled job.
        five_r = drain(client, rj, "five_xx")
        check([r["request_id"] for r in five_r] == ["r2", "r4"],
              "5xx stream works on a replay-enabled job")
        job_st = client.get(f"{BASE}/jobs/{rj}").json()
        check(job_st["replay"]["state"] == "ready",
              "replay report also visible on job snapshot")

        print("== REPLAY: failure reporting and disabled-by-default ==")
        bad_replay = io.BytesIO()
        with gzip.open(bad_replay, "wt", encoding="utf-8") as fh:
            fh.write(json.dumps(
                {"request_id": "x", "end_time_ms": 100, "duration_ms": 10}) + "\n")
            fh.write("not-restorable-line\n")
        r = client.post(
            "/jobs",
            files={"file": ("bad-replay.ndjson.gz", bad_replay.getvalue(),
                            "application/gzip")},
            data={"slow_threshold_ms": "100", "enable_replay": "true"},
        )
        bj = r.json()["job_id"]
        failed = wait_replay(client, bj)
        check(failed["state"] == "failed", "unrestorable line -> failed")
        check("line 2" in (failed["error"] or ""),
              f"failure reason names the bad line (got {failed['error']})")
        check(failed["peak_concurrency"] is None, "no report on failure")
        # Streams still finish on a failed replay job.
        fin = client.get(f"{BASE}/jobs/{bj}/streams/five_xx",
                         params={"wait_seconds": 2}).json()
        check(fin["finished"] is True, "streams finish despite replay failure")

        plain = client.post(
            "/jobs",
            files={"file": ("p.gz", build_replay_log(), "application/gzip")},
            data={"slow_threshold_ms": "100"},  # enable_replay omitted
        )
        pj = plain.json()["job_id"]
        check(plain.json()["replay"] == {"enabled": False},
              "replay disabled when switch omitted")
        check(client.get(f"{BASE}/jobs/{pj}/replay").status_code == 404,
              "replay endpoint 404 when not enabled")

        print("== delete job ==")
        check(client.delete(f"{BASE}/jobs/{job_id}").status_code == 200,
              "delete returns 200")
        check(client.get(f"{BASE}/jobs/{job_id}").status_code == 404,
              "job gone after delete")

    print()
    if failures:
        print(f"RESULT: FAIL ({len(failures)} failure(s))")
        for f in failures:
            print("  - " + f)
        return 1
    print("RESULT: ALL CHECKS PASSED")
    return 0


if __name__ == "__main__":
    sys.exit(main())
