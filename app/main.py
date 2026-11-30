"""HTTP 层：上传 gzip JSONL，双路分页查询部署日志。

在 /docs（Swagger UI）里即可上传文件并配置：
  level             报错级别（默认 ERROR）
  min_duration_ms   慢请求耗时下限，毫秒（默认 1000）
  page_size         每页行数上限（默认 50）
  max_pending_bytes 待确认日志的暂存字节上限（默认 1_000_000）
"""
from __future__ import annotations

import os
from pathlib import Path

from fastapi import FastAPI, File, Form, HTTPException, Query, UploadFile
from fastapi.responses import JSONResponse, RedirectResponse

from .session import STREAMS, Session, SessionError, SessionManager

DATA_DIR = Path(os.environ.get("DATA_DIR", "data"))
manager = SessionManager(DATA_DIR)

app = FastAPI(
    title="部署日志双路分页器",
    summary="同一份部署日志：按级别查报错、按耗时下限查慢请求；单次解压、字节上限背压。",
    version="0.1.0",
)


@app.exception_handler(SessionError)
async def _session_error_handler(_req, exc: SessionError) -> JSONResponse:
    return JSONResponse(status_code=exc.status_code, content={"detail": str(exc)})


@app.get("/", include_in_schema=False)
def index() -> RedirectResponse:
    return RedirectResponse("/docs")


def _get(sid: str) -> Session:
    sess = manager.get(sid)
    if sess is None:
        raise HTTPException(status_code=404, detail=f"session {sid!r} not found")
    return sess


@app.post("/sessions", status_code=201, tags=["session"])
def create_session(
    file: UploadFile = File(..., description="gzip 压缩的 JSONL 部署日志（*.jsonl.gz）"),
    level: str = Form("ERROR", description="报错级别，按 level 字段精确匹配（忽略大小写）"),
    min_duration_ms: float = Form(1000.0, description="慢请求耗时下限（毫秒），按 duration_ms 字段过滤"),
    page_size: int = Form(50, description="每页行数上限"),
    max_pending_bytes: int = Form(1_000_000, description="待确认日志的暂存字节上限"),
):
    if page_size < 1:
        raise HTTPException(status_code=422, detail="page_size must be >= 1")
    if max_pending_bytes < 1:
        raise HTTPException(status_code=422, detail="max_pending_bytes must be >= 1")
    sess = manager.create(
        file.file,
        level=level,
        min_duration_ms=min_duration_ms,
        page_size=page_size,
        max_pending_bytes=max_pending_bytes,
    )
    return {
        "session_id": sess.id,
        "streams": list(STREAMS),
        "config": sess.status()["config"],
    }


@app.get("/sessions/{sid}", tags=["session"])
def session_status(sid: str):
    sess = _get(sid)
    with sess.lock:
        return sess.status()


@app.delete("/sessions/{sid}", tags=["session"])
def delete_session(sid: str):
    if not manager.close(sid):
        raise HTTPException(status_code=404, detail=f"session {sid!r} not found")
    return {"deleted": sid}


@app.post("/sessions/{sid}/streams/{stream}/pages/next", tags=["pages"])
def next_page(
    sid: str,
    stream: str,
    limit: int | None = Query(None, description="本页行数上限，缺省用会话 page_size"),
):
    """取下一页；可能触发续扫。暂停时返回 pause_line_no 与 staged_bytes。"""
    sess = _get(sid)
    if limit is not None and limit < 1:
        raise HTTPException(status_code=422, detail="limit must be >= 1")
    with sess.lock:
        return sess.next_page(stream, limit)


@app.get("/sessions/{sid}/streams/{stream}/pages/{page_no}", tags=["pages"])
def refetch_page(sid: str, stream: str, page_no: int):
    """按原页号重取未确认的页；已确认 409，从未发出 404。"""
    sess = _get(sid)
    with sess.lock:
        return sess.get_page(stream, page_no)


@app.post("/sessions/{sid}/streams/{stream}/pages/{page_no}/ack", tags=["pages"])
def ack_page(sid: str, stream: str, page_no: int):
    """确认一页：回收该路的页记录与行号，释放无人再等的正文；可乱序确认。"""
    sess = _get(sid)
    with sess.lock:
        return sess.ack_page(stream, page_no)


@app.post("/sessions/{sid}/streams/{stream}/cancel", tags=["pages"])
def cancel_stream(sid: str, stream: str):
    """停读一路：释放其全部暂存，另一路有结果即可出短页。"""
    sess = _get(sid)
    with sess.lock:
        return sess.cancel_stream(stream)
