"""FastAPI application: upload gzip NDJSON logs and read two filtered streams.

Endpoints
---------
POST   /jobs                         upload a gzip log, start one shared scan
GET    /jobs                         list jobs
GET    /jobs/{job_id}                job + per-stream status
GET    /jobs/{job_id}/streams/{name} long-poll one batch (at-most-once delivery)
POST   /jobs/{job_id}/streams/{name}/stop    detach: unblock reads, keep backlog
POST   /jobs/{job_id}/streams/{name}/cancel  destroy: delete private spill, stop
GET    /jobs/{job_id}/replay         concurrency replay report/status
DELETE /jobs/{job_id}                remove the whole job and all its files
GET    /healthz
"""

from __future__ import annotations

import os
from typing import Optional

import anyio
from fastapi import FastAPI, File, Form, HTTPException, UploadFile
from fastapi.responses import JSONResponse

from .manager import STREAM_NAMES, JobManager
from .stream import StreamCancelledError

DATA_DIR = os.environ.get("LOGS_DATA_DIR", "/data")
DEFAULT_MAX_MEMORY = int(os.environ.get("DEFAULT_MAX_MEMORY", "1000"))
MAX_BATCH = int(os.environ.get("MAX_BATCH", "500"))
MAX_WAIT_SECONDS = float(os.environ.get("MAX_WAIT_SECONDS", "30"))

app = FastAPI(
    title="Gateway Log Fan-out Service",
    version="1.0.0",
    description=(
        "One gzip decompression scan fans matching records out to two "
        "independent streams (5xx, slow) with bounded in-memory buffers "
        "and per-stream disk spill."
    ),
)
manager = JobManager(data_dir=DATA_DIR, default_max_memory=DEFAULT_MAX_MEMORY)


@app.get("/healthz")
def healthz() -> dict:
    return {"status": "ok"}


@app.post("/jobs", status_code=201)
async def create_job(
    file: UploadFile = File(..., description="gzip 压缩的 NDJSON 网关日志"),
    slow_threshold_ms: float = Form(..., description="慢请求阈值（毫秒，含等于）"),
    max_memory: Optional[int] = Form(
        None, description="每路内存最多保留的未读记录条数 N，默认取服务配置"
    ),
    enable_replay: bool = Form(
        False,
        description="是否开启并发复盘；开启后每行须含 UTC 结束时间戳与正整数耗时（毫秒）",
    ),
):
    payload = await file.read()
    try:
        job = manager.create_job(
            payload=payload,
            slow_threshold_ms=slow_threshold_ms,
            max_memory=max_memory,
            enable_replay=enable_replay,
        )
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc))
    return JSONResponse(status_code=201, content=job.snapshot())


@app.get("/jobs")
def list_jobs():
    return {"jobs": manager.list_jobs()}


@app.get("/jobs/{job_id}")
def get_job(job_id: str):
    job = manager.get(job_id)
    if job is None:
        raise HTTPException(status_code=404, detail="job not found")
    return job.snapshot()


@app.get("/jobs/{job_id}/replay")
def get_replay(job_id: str):
    """并发复盘结果。

    状态机：``pending``（扫描中）-> ``processing``（外部排序/扫描计算中）
    -> ``ready`` / ``failed``。两路流的读取不依赖本结果，扫描结束即可读完，
    即使复盘仍在计算或已经失败。
    """
    job = manager.get(job_id)
    if job is None:
        raise HTTPException(status_code=404, detail="job not found")
    if job.replay is None:
        raise HTTPException(
            status_code=404,
            detail="replay not enabled for this job; upload again with "
            "enable_replay=true",
        )
    return {"job_id": job_id, "scan_done": job.is_scan_done(),
            **job.replay.snapshot()}


@app.get("/jobs/{job_id}/streams/{stream_name}")
async def read_stream(
    job_id: str,
    stream_name: str,
    max_records: int = 100,
    wait_seconds: float = 5.0,
):
    """长轮询读取一批命中记录；每条记录对该路只交付一次，顺序与日志一致。"""
    if stream_name not in STREAM_NAMES:
        raise HTTPException(
            status_code=404,
            detail=f"unknown stream '{stream_name}'; expected one of {STREAM_NAMES}",
        )
    job = manager.get(job_id)
    if job is None:
        raise HTTPException(status_code=404, detail="job not found")

    max_records = max(1, min(max_records, MAX_BATCH))
    wait_seconds = max(0.0, min(wait_seconds, MAX_WAIT_SECONDS))
    stream = job.streams[stream_name]

    try:
        batch = await anyio.to_thread.run_sync(
            lambda: stream.read_batch(
                max_records=max_records, wait_seconds=wait_seconds
            )
        )
    except StreamCancelledError:
        raise HTTPException(status_code=409, detail="stream has been cancelled")

    stats = stream.stats()
    backlog_empty = not _backlog(stats)
    return {
        "job_id": job_id,
        "stream": stream_name,
        "records": batch,
        "count": len(batch),
        "state": stats["state"],
        "scan_done": job.is_scan_done(),
        # Finished once the scan is done and this read left nothing behind,
        # even when the final batch itself was non-empty.
        "finished": job.is_scan_done() and backlog_empty,
        "memory_records": stats["memory_records"],
        "spill_records": stats["spill_records"],
        "published": stats["published"],
        "delivered": stats["delivered"],
    }


@app.post("/jobs/{job_id}/streams/{stream_name}/stop")
def stop_stream(job_id: str, stream_name: str):
    """停读：立刻解除在途长轮询，保留已有积压（必要时落盘），不再接收新命中。"""
    job, stream = _require_stream(job_id, stream_name)
    stream.stop()
    return {"job_id": job_id, "stream": stream_name, **stream.stats()}


@app.post("/jobs/{job_id}/streams/{stream_name}/cancel")
def cancel_stream(job_id: str, stream_name: str):
    """取消：删除该路独占的暂存文件、清空内存积压、停止继续积压；另一路不受影响。"""
    job, stream = _require_stream(job_id, stream_name)
    stream.cancel()
    return {"job_id": job_id, "stream": stream_name, **stream.stats()}


@app.delete("/jobs/{job_id}")
def delete_job(job_id: str):
    if manager.get(job_id) is None:
        raise HTTPException(status_code=404, detail="job not found")
    manager.delete_job(job_id)
    return {"job_id": job_id, "deleted": True}


def _require_stream(job_id: str, stream_name: str):
    if stream_name not in STREAM_NAMES:
        raise HTTPException(
            status_code=404,
            detail=f"unknown stream '{stream_name}'; expected one of {STREAM_NAMES}",
        )
    job = manager.get(job_id)
    if job is None:
        raise HTTPException(status_code=404, detail="job not found")
    return job, job.streams[stream_name]


def _backlog(stats: dict) -> bool:
    return stats["memory_records"] > 0 or stats["spill_records"] > 0
