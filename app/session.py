"""核心域逻辑：单次顺序解压扫描 + 双路（报错/慢请求）分页暂存。

设计要点
--------
* 源文件只解压一遍：每个会话持有一个 gzip 句柄，严格按行号递增顺序扫描，
  取页 / 重取 / 确认 / 取消都不会重新打开或回读源文件。
* 两路共享暂存：一行若同时命中 errors 与 slow，只存一份正文（StagedLine），
  用 refs 记录还有哪些流在等它；按原始行字节数（不含换行符）计入 staged_bytes。
* 已发未确认的行仍计入暂存：确认(ack)或取消(cancel)时才从 refs 移除，
  refs 空了就释放正文、扣减字节。
* 预读一行：扫描器允许把下一行先读进 lookahead（不计入暂存），
  放不下就暂停，返回该行的行号和当前暂存字节数。
* 背压：staged_bytes + 下一行字节 > max_pending_bytes 时暂停扫描；
  任一路确认一页或取消后释放无人再等的正文，下次取页时若空间够就接着扫。
* 短页：EOF、暂停、或另一路停读（取消）时，有结果即交付不足 page_size 的短页。
"""
from __future__ import annotations

import gzip
import json
import shutil
import threading
import uuid
from dataclasses import dataclass, field
from pathlib import Path
from typing import IO

ERRORS = "errors"
SLOW = "slow"
STREAMS = (ERRORS, SLOW)


# ---------------------------------------------------------------------------
# 领域错误（main.py 统一映射为 HTTP 响应）
# ---------------------------------------------------------------------------
class SessionError(Exception):
    status_code = 400


class UnknownStream(SessionError):
    status_code = 404


class StreamCancelled(SessionError):
    status_code = 409


class PageNotFound(SessionError):
    status_code = 404


class PageAlreadyConfirmed(SessionError):
    status_code = 409


class SourceNotGzip(SessionError):
    status_code = 400


# ---------------------------------------------------------------------------
# 状态结构
# ---------------------------------------------------------------------------
@dataclass
class StagedLine:
    line_no: int
    body: bytes  # 原始行字节（不含换行符），计费依据
    refs: set[str]  # 仍在等这行的流；空集即释放


@dataclass
class Page:
    page_no: int
    line_nos: list[int]
    confirmed: bool = False


@dataclass
class StreamState:
    name: str
    matched: list[int] = field(default_factory=list)  # 命中的行号，递增
    delivered: int = 0  # matched 中已发出（含未确认）的条数
    pages: dict[int, Page] = field(default_factory=dict)
    next_page_no: int = 1
    cancelled: bool = False

    def undelivered(self) -> list[int]:
        return self.matched[self.delivered:]


class Session:
    """一个上传文件对应一个会话；两路流共用同一次扫描。"""

    def __init__(
        self,
        session_id: str,
        gz_path: Path,
        *,
        level: str,
        min_duration_ms: float,
        page_size: int,
        max_pending_bytes: int,
    ) -> None:
        self.id = session_id
        self.gz_path = gz_path
        self.level = level
        self.min_duration_ms = min_duration_ms
        self.page_size = page_size
        self.max_pending_bytes = max_pending_bytes

        self.lock = threading.Lock()

        # 只解压一遍：整个会话生命周期只有这一个顺序读取句柄
        self._fh = gzip.open(gz_path, "rb")
        self._read_no = 0  # 已从源文件读出的行数（含预读行）
        self._lookahead: bytes | None = None  # 预读的一行（未消费、不计费）
        self._lookahead_no: int | None = None
        self.eof = False
        self.broken = False  # gzip 中途损坏

        self.lines: dict[int, StagedLine] = {}
        self.staged_bytes = 0
        self.paused = False
        self.pause_line_no: int | None = None

        self.streams: dict[str, StreamState] = {
            ERRORS: StreamState(ERRORS),
            SLOW: StreamState(SLOW),
        }

    # ------------------------------------------------------------------
    # 扫描器（单次顺序解压）
    # ------------------------------------------------------------------
    def _prefetch(self) -> None:
        """预读一行到 lookahead；不计入暂存字节。"""
        if self._lookahead is not None or self.eof:
            return
        try:
            raw = self._fh.readline()
        except (OSError, EOFError):
            self.eof = True
            self.broken = True
            return
        if raw == b"":
            self.eof = True
            return
        self._read_no += 1
        self._lookahead = raw
        self._lookahead_no = self._read_no

    def _active_streams(self) -> set[str]:
        return {n for n, s in self.streams.items() if not s.cancelled}

    def _match(self, body: bytes) -> set[str]:
        try:
            obj = json.loads(body)
        except ValueError:
            return set()
        if not isinstance(obj, dict):
            return set()
        hit: set[str] = set()
        lvl = obj.get("level")
        if isinstance(lvl, str) and lvl.upper() == self.level.upper():
            hit.add(ERRORS)
        dur = obj.get("duration_ms")
        if isinstance(dur, (int, float)) and not isinstance(dur, bool):
            if dur >= self.min_duration_ms:
                hit.add(SLOW)
        return hit & self._active_streams()

    def _step(self) -> None:
        """推进一行；下一行命中但放不下时置 paused，行留在 lookahead。"""
        self._prefetch()
        if self._lookahead is None:
            return  # EOF（或源损坏）
        no, raw = self._lookahead_no, self._lookahead
        body = raw.rstrip(b"\r\n")
        matched = self._match(body)
        if not matched:
            self._lookahead = None  # 不命中：直接丢弃，不计费
            return
        size = len(body)  # 按原行字节数计
        if self.staged_bytes + size > self.max_pending_bytes:
            self.paused = True
            self.pause_line_no = no
            return  # 行留在 lookahead，等确认/取消释放空间
        self._lookahead = None
        self.lines[no] = StagedLine(no, body, set(matched))
        self.staged_bytes += size
        for name in matched:
            self.streams[name].matched.append(no)

    def _scan_for(self, stream: str, need: int) -> None:
        """为某一路扫描，直到凑够 need 条未交付、或暂停、或 EOF。"""
        # 确认/取消可能已释放空间：清掉暂停标志重试，
        # 若空间仍不够，_step 会立刻再次暂停，行为幂等。
        self.paused = False
        self.pause_line_no = None
        st = self.streams[stream]
        while not self.eof and not self.paused and len(st.undelivered()) < need:
            self._step()

    # ------------------------------------------------------------------
    # 取页 / 重取 / 确认 / 取消
    # ------------------------------------------------------------------
    def _stream(self, name: str) -> StreamState:
        st = self.streams.get(name)
        if st is None:
            raise UnknownStream(f"unknown stream {name!r}; expected one of {STREAMS}")
        return st

    def _row(self, line_no: int) -> dict:
        line = self.lines[line_no]
        try:
            body = json.loads(line.body)
        except ValueError:  # 命中行必为合法 JSON，兜底而已
            body = line.body.decode("utf-8", "replace")
        return {"line_no": line_no, "bytes": len(line.body), "body": body}

    def _payload(self, st: StreamState, page_no: int | None, rows: list[dict], need: int) -> dict:
        return {
            "session_id": self.id,
            "stream": st.name,
            "page_no": page_no,
            "row_count": len(rows),
            "rows": rows,
            "short": page_no is not None and len(rows) < need,
            "page_size_limit": self.page_size,
            "paused": self.paused,
            "pause_line_no": self.pause_line_no,
            "staged_bytes": self.staged_bytes,
            "max_pending_bytes": self.max_pending_bytes,
            "eof": self.eof,
            "broken": self.broken,
        }

    def next_page(self, stream: str, limit: int | None = None) -> dict:
        st = self._stream(stream)
        if st.cancelled:
            raise StreamCancelled(f"stream {stream!r} has been cancelled")
        need = self.page_size if limit is None else max(1, min(limit, self.page_size))
        self._scan_for(stream, need)
        take = st.undelivered()[:need]
        rows = [self._row(no) for no in take]
        page_no: int | None = None
        if take:
            page_no = st.next_page_no
            st.next_page_no += 1
            st.pages[page_no] = Page(page_no, list(take))
            st.delivered += len(take)
        return self._payload(st, page_no, rows, need)

    def get_page(self, stream: str, page_no: int) -> dict:
        """按原页号重取未确认的页。"""
        st = self._stream(stream)
        page = st.pages.get(page_no)
        if page is None:
            raise PageNotFound(f"stream {stream!r} has no page {page_no}")
        if page.confirmed:
            raise PageAlreadyConfirmed(
                f"page {page_no} of stream {stream!r} already confirmed and released"
            )
        rows = [self._row(no) for no in page.line_nos]
        payload = self._payload(st, page_no, rows, self.page_size)
        payload["refetch"] = True
        return payload

    def ack_page(self, stream: str, page_no: int) -> dict:
        """确认一页：释放该页中不再有人等的正文。"""
        st = self._stream(stream)
        page = st.pages.get(page_no)
        if page is None:
            raise PageNotFound(f"stream {stream!r} has no page {page_no}")
        if page.confirmed:
            raise PageAlreadyConfirmed(
                f"page {page_no} of stream {stream!r} already confirmed"
            )
        page.confirmed = True
        for no in page.line_nos:
            self._release(stream, no)
        return self.status()

    def cancel_stream(self, stream: str) -> dict:
        """停读一路：释放它占有的所有正文，扫描器此后不再为它暂存。"""
        st = self._stream(stream)
        if not st.cancelled:
            st.cancelled = True
            for no in st.matched:
                self._release(stream, no)
        return self.status()

    def _release(self, stream: str, line_no: int) -> None:
        line = self.lines.get(line_no)
        if line is None:
            return
        line.refs.discard(stream)
        if not line.refs:  # 无人再等：释放正文，扣减暂存字节
            self.staged_bytes -= len(line.body)
            del self.lines[line_no]

    # ------------------------------------------------------------------
    # 状态与清理
    # ------------------------------------------------------------------
    def status(self) -> dict:
        return {
            "session_id": self.id,
            "config": {
                "level": self.level,
                "min_duration_ms": self.min_duration_ms,
                "page_size": self.page_size,
                "max_pending_bytes": self.max_pending_bytes,
            },
            "lines_scanned": self._read_no,
            "lookahead_line_no": self._lookahead_no,  # 预读的一行（未计费）
            "eof": self.eof,
            "broken": self.broken,
            "paused": self.paused,
            "pause_line_no": self.pause_line_no,
            "staged_bytes": self.staged_bytes,
            "staged_lines": [
                {"line_no": no, "bytes": len(l.body), "refs": sorted(l.refs)}
                for no, l in sorted(self.lines.items())
            ],
            "streams": {
                name: {
                    "cancelled": st.cancelled,
                    "matched": len(st.matched),
                    "delivered": st.delivered,
                    "unconfirmed_pages": [
                        p.page_no for p in st.pages.values() if not p.confirmed
                    ],
                }
                for name, st in self.streams.items()
            },
        }

    def close(self) -> None:
        try:
            self._fh.close()
        except Exception:
            pass
        try:
            self.gz_path.unlink(missing_ok=True)
        except Exception:
            pass


class SessionManager:
    def __init__(self, data_dir: Path) -> None:
        self.data_dir = Path(data_dir)
        self.uploads = self.data_dir / "uploads"
        self.uploads.mkdir(parents=True, exist_ok=True)
        self.sessions: dict[str, Session] = {}
        self.lock = threading.Lock()

    def create(
        self,
        src: IO[bytes],
        *,
        level: str,
        min_duration_ms: float,
        page_size: int,
        max_pending_bytes: int,
    ) -> Session:
        sid = uuid.uuid4().hex[:12]
        gz_path = self.uploads / f"{sid}.jsonl.gz"
        with open(gz_path, "wb") as out:
            shutil.copyfileobj(src, out)
        # 快速校验 gzip 头（读 1 字节即关闭）；真正的扫描仍是单次顺序解压
        try:
            with gzip.open(gz_path, "rb") as fh:
                fh.read(1)
        except OSError:
            gz_path.unlink(missing_ok=True)
            raise SourceNotGzip("uploaded file is not a valid gzip stream")
        sess = Session(
            sid,
            gz_path,
            level=level,
            min_duration_ms=min_duration_ms,
            page_size=page_size,
            max_pending_bytes=max_pending_bytes,
        )
        with self.lock:
            self.sessions[sid] = sess
        return sess

    def get(self, sid: str) -> Session | None:
        return self.sessions.get(sid)

    def close(self, sid: str) -> bool:
        with self.lock:
            sess = self.sessions.pop(sid, None)
        if sess is None:
            return False
        sess.close()
        return True
