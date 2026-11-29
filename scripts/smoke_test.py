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
        r = client.post("/jobs",
                        files={"file": ("c.gz", build_log(), "application/gzip")},
                        data={"slow_threshold_ms": "1", "max_memory": "1"})
        j3 = r.json()["job_id"]
        time.sleep(0.5)  # let backlog / spill build up
        spill3 = os.path.join(os.environ.get("LOGS_DATA_DIR", "/data"), j3, "spill")
        before = set(os.listdir(spill3)) if os.path.isdir(spill3) else set()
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
