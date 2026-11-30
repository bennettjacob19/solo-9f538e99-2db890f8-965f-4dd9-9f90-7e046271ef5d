"""端到端流程测试：两路命中同一行、暂停/续扫、停读短页、重取、单次解压、
乱序确认回收、共享正文保留、取页只处理本页所需。"""
import gzip
import io
import json

import pytest
from fastapi.testclient import TestClient

from app.main import app

client = TestClient(app)


# ---------------------------------------------------------------------------
# 工具
# ---------------------------------------------------------------------------
def make_gz(lines: list[dict]) -> bytes:
    buf = io.BytesIO()
    with gzip.GzipFile(fileobj=buf, mode="wb") as gz:
        for obj in lines:
            gz.write(json.dumps(obj).encode() + b"\n")
    return buf.getvalue()


def line_size(obj: dict) -> int:
    return len(json.dumps(obj).encode())


def upload(gz_bytes: bytes, **cfg) -> dict:
    data = {
        "level": str(cfg.get("level", "ERROR")),
        "min_duration_ms": str(cfg.get("min_duration_ms", 1000)),
        "page_size": str(cfg.get("page_size", 2)),
        "max_pending_bytes": str(cfg.get("max_pending_bytes", 1_000_000)),
    }
    r = client.post(
        "/sessions",
        files={"file": ("deploy.jsonl.gz", gz_bytes, "application/gzip")},
        data=data,
    )
    assert r.status_code == 201, r.text
    return r.json()


def next_page(sid: str, stream: str) -> dict:
    r = client.post(f"/sessions/{sid}/streams/{stream}/pages/next")
    assert r.status_code == 200, r.text
    return r.json()


# 两路命中同一行的样例日志
SAMPLE = [
    {"level": "INFO", "msg": "boot", "duration_ms": 5},                              # 1 不命中
    {"level": "ERROR", "msg": "db down", "duration_ms": 1500},                       # 2 两路命中（共享正文）
    {"level": "ERROR", "msg": "auth failure padding padding", "duration_ms": 12},    # 3 仅报错
    {"level": "WARN", "msg": "slow", "duration_ms": 1800},                           # 4 仅慢请求
    {"level": "ERROR", "msg": "disk full", "duration_ms": 2200},                     # 5 两路命中
    {"level": "INFO", "msg": "ok", "duration_ms": 3},                                # 6 不命中
]
SIZES = [line_size(x) for x in SAMPLE]
# 预算正好放下第 2、3 行；第 3 行要比第 4 行长，确认后才能刚好放下第 4 行
assert SIZES[2] > SIZES[3]
MAX_PENDING = SIZES[1] + SIZES[2]


@pytest.fixture()
def session():
    sid = upload(make_gz(SAMPLE), max_pending_bytes=MAX_PENDING)["session_id"]
    yield sid
    client.delete(f"/sessions/{sid}")


# ---------------------------------------------------------------------------
# 主流程：共享正文 → 暂停 → 确认续扫 → 停读短页
# ---------------------------------------------------------------------------
def test_shared_line_pause_resume_cancel_short_page(session):
    sid = session

    # errors 第一页：行 2、3；行 2 同时进 slow 暂存，正文只存一份、只计一次
    r = next_page(sid, "errors")
    assert [row["line_no"] for row in r["rows"]] == [2, 3]
    assert r["short"] is False
    assert r["staged_bytes"] == SIZES[1] + SIZES[2]
    errors_page = r["page_no"]

    st = client.get(f"/sessions/{sid}").json()
    shared = {l["line_no"]: l["refs"] for l in st["staged_lines"]}
    assert shared == {2: ["errors", "slow"], 3: ["errors"]}

    # slow 取页：扫到行 4 时预算不足 → 暂停，返回行号与暂存字节；已暂存的行 2 出短页
    r = next_page(sid, "slow")
    assert r["paused"] is True
    assert r["pause_line_no"] == 4
    assert r["staged_bytes"] == SIZES[1] + SIZES[2]
    assert [row["line_no"] for row in r["rows"]] == [2]
    assert r["short"] is True

    # 预读的一行（行 4）已就位但不计入暂存
    st = client.get(f"/sessions/{sid}").json()
    assert st["lookahead_line_no"] == 4
    assert st["staged_bytes"] == SIZES[1] + SIZES[2]

    # 未确认的页可按原页号重取，内容一致
    again = client.get(f"/sessions/{sid}/streams/errors/pages/{errors_page}").json()
    assert [row["line_no"] for row in again["rows"]] == [2, 3]

    # errors 确认第一页：行 3 无人再等被释放；行 2 仍被 slow 等待而保留
    r = client.post(f"/sessions/{sid}/streams/errors/pages/{errors_page}/ack").json()
    assert r["staged_bytes"] == SIZES[1]

    # slow 再取：空间够了接着扫，行 4 入暂存；行 5 又放不下 → 再次暂停在行 5
    r = next_page(sid, "slow")
    assert [row["line_no"] for row in r["rows"]] == [4]
    assert r["paused"] is True and r["pause_line_no"] == 5
    assert r["staged_bytes"] == SIZES[1] + SIZES[3]

    # slow 停读（取消）：行 2、行 4 全部释放
    r = client.post(f"/sessions/{sid}/streams/slow/cancel").json()
    assert r["staged_bytes"] == 0

    # errors 继续：行 5 只命中 errors（slow 已取消），扫到 EOF，出短页
    r = next_page(sid, "errors")
    assert [row["line_no"] for row in r["rows"]] == [5]
    assert r["eof"] is True
    assert r["short"] is True


# ---------------------------------------------------------------------------
# 单次顺序解压：取页/重取/确认/取消都不再打开源文件
# ---------------------------------------------------------------------------
def test_single_decompression_pass(monkeypatch):
    import app.session as sess_mod

    real_open = gzip.open
    calls = []

    def counting_open(*args, **kwargs):
        calls.append(1)
        return real_open(*args, **kwargs)

    monkeypatch.setattr(sess_mod.gzip, "open", counting_open)

    sid = upload(make_gz(SAMPLE), max_pending_bytes=MAX_PENDING)["session_id"]
    assert len(calls) == 2  # 上传头校验 1 次 + 扫描句柄 1 次
    calls.clear()

    p1 = next_page(sid, "errors")["page_no"]
    next_page(sid, "slow")
    client.get(f"/sessions/{sid}/streams/errors/pages/{p1}")
    client.post(f"/sessions/{sid}/streams/errors/pages/{p1}/ack")
    next_page(sid, "slow")
    client.post(f"/sessions/{sid}/streams/slow/cancel")
    next_page(sid, "errors")
    client.get(f"/sessions/{sid}")

    assert calls == []  # 上述操作没有触发任何重新解压
    client.delete(f"/sessions/{sid}")


# ---------------------------------------------------------------------------
# 每页行数上限与按序出页
# ---------------------------------------------------------------------------
def test_page_size_limit_and_order():
    lines = [
        {"level": "ERROR", "msg": f"e{i}", "duration_ms": 1} for i in range(5)
    ]
    sid = upload(make_gz(lines), page_size=2)["session_id"]

    r1 = next_page(sid, "errors")
    r2 = next_page(sid, "errors")
    r3 = next_page(sid, "errors")
    assert [row["line_no"] for row in r1["rows"]] == [1, 2]
    assert [row["line_no"] for row in r2["rows"]] == [3, 4]
    assert [row["line_no"] for row in r3["rows"]] == [5]
    assert r3["short"] is True and r3["eof"] is True
    assert (r1["page_no"], r2["page_no"], r3["page_no"]) == (1, 2, 3)

    # 单页 limit 可小于 page_size，但不能超过
    sid2 = upload(make_gz(lines), page_size=2)["session_id"]
    r = client.post(f"/sessions/{sid2}/streams/errors/pages/next?limit=1").json()
    assert len(r["rows"]) == 1
    r = client.post(f"/sessions/{sid2}/streams/errors/pages/next?limit=9").json()
    assert len(r["rows"]) == 2  # 被 page_size 截断
    client.delete(f"/sessions/{sid}")
    client.delete(f"/sessions/{sid2}")


# ---------------------------------------------------------------------------
# 错误分支
# ---------------------------------------------------------------------------
def test_error_branches(session):
    sid = session
    p1 = next_page(sid, "errors")["page_no"]

    # 确认后不可重取、不可重复确认
    client.post(f"/sessions/{sid}/streams/errors/pages/{p1}/ack")
    r = client.get(f"/sessions/{sid}/streams/errors/pages/{p1}")
    assert r.status_code == 409
    r = client.post(f"/sessions/{sid}/streams/errors/pages/{p1}/ack")
    assert r.status_code == 409

    # 不存在的页 / 流 / 会话
    assert client.get(f"/sessions/{sid}/streams/errors/pages/99").status_code == 404
    assert client.post(f"/sessions/{sid}/streams/errors/pages/99/ack").status_code == 404
    assert client.post(f"/sessions/{sid}/streams/bogus/pages/next").status_code == 404
    assert client.get("/sessions/nope").status_code == 404

    # 取消后该路不能再取页；重复取消幂等
    client.post(f"/sessions/{sid}/streams/slow/cancel")
    assert client.post(f"/sessions/{sid}/streams/slow/pages/next").status_code == 409
    assert client.post(f"/sessions/{sid}/streams/slow/cancel").status_code == 200


def test_bad_upload_and_bad_lines():
    # 非 gzip 上传被拒
    r = client.post(
        "/sessions",
        files={"file": ("x.gz", b"not a gzip", "application/gzip")},
        data={"max_pending_bytes": "1000"},
    )
    assert r.status_code == 400

    # 坏 JSON 行、非对象行被跳过且不计费
    buf = io.BytesIO()
    with gzip.GzipFile(fileobj=buf, mode="wb") as gz:
        gz.write(b'{"level":"ERROR","msg":"ok","duration_ms":1}\n')
        gz.write(b"this is not json\n")
        gz.write(b"[1,2,3]\n")
        gz.write(b'{"level":"ERROR","msg":"ok2","duration_ms":1}\n')
    sid = upload(buf.getvalue(), page_size=10)["session_id"]
    r = next_page(sid, "errors")
    assert [row["line_no"] for row in r["rows"]] == [1, 4]
    assert r["eof"] is True
    client.delete(f"/sessions/{sid}")


def test_docs_and_openapi():
    assert client.get("/docs").status_code == 200
    spec = client.get("/openapi.json").json()
    assert "/sessions" in spec["paths"]


# ---------------------------------------------------------------------------
# 乱序确认：先确认后面的页，该路行号与页记录立即回收，前面的页留给下一班
# ---------------------------------------------------------------------------
def test_out_of_order_ack_reclaims_immediately():
    lines = [{"level": "ERROR", "msg": f"e{i}", "duration_ms": 1} for i in range(6)]
    sid = upload(make_gz(lines), page_size=2)["session_id"]

    p1 = next_page(sid, "errors")["page_no"]  # 行 1,2
    p2 = next_page(sid, "errors")["page_no"]  # 行 3,4
    p3 = next_page(sid, "errors")["page_no"]  # 行 5,6
    assert (p1, p2, p3) == (1, 2, 3)

    st = client.get(f"/sessions/{sid}").json()["streams"]["errors"]
    assert st["matched"] == 6 and st["delivered"] == 6  # 累计命中 / 已发
    assert st["kept_line_nos"] == 6 and st["kept_pages"] == 3  # 实际保留

    # 先确认第 3 页（第 1 页留给下一班）：页 3 记录与行号 5,6 立即回收
    r = client.post(f"/sessions/{sid}/streams/errors/pages/{p3}/ack").json()
    st = r["streams"]["errors"]
    assert st["kept_pages"] == 2 and st["kept_line_nos"] == 4
    assert st["unconfirmed_pages"] == [1, 2]
    assert st["matched"] == 6 and st["delivered"] == 6  # 累计值不动

    # 已确认的页：重取 409、再确认 409；从未发出的页 404
    assert client.get(f"/sessions/{sid}/streams/errors/pages/{p3}").status_code == 409
    assert client.post(f"/sessions/{sid}/streams/errors/pages/{p3}/ack").status_code == 409
    assert client.get(f"/sessions/{sid}/streams/errors/pages/4").status_code == 404
    assert client.post(f"/sessions/{sid}/streams/errors/pages/4/ack").status_code == 404

    # 前面未确认的页不受影响：页 1、2 仍可按原页号重取
    again = client.get(f"/sessions/{sid}/streams/errors/pages/{p1}").json()
    assert [row["line_no"] for row in again["rows"]] == [1, 2]

    # 再确认第 1 页：只回收页 1 的行号，页 2 仍保留
    r = client.post(f"/sessions/{sid}/streams/errors/pages/{p1}/ack").json()
    st = r["streams"]["errors"]
    assert st["kept_pages"] == 1 and st["kept_line_nos"] == 2
    assert st["unconfirmed_pages"] == [2]
    assert client.get(f"/sessions/{sid}/streams/errors/pages/{p1}").status_code == 409

    # 确认最后一页：该路不再保留任何行号与页记录，累计值仍在
    r = client.post(f"/sessions/{sid}/streams/errors/pages/{p2}/ack").json()
    st = r["streams"]["errors"]
    assert st["kept_pages"] == 0 and st["kept_line_nos"] == 0
    assert st["matched"] == 6 and st["delivered"] == 6
    client.delete(f"/sessions/{sid}")


# ---------------------------------------------------------------------------
# 两路共用正文：一路确认后另一路还在等的正文保留，暂存字节仍只算一份
# ---------------------------------------------------------------------------
def test_shared_body_survives_other_stream_ack():
    lines = [
        {"level": "ERROR", "msg": "alpha", "duration_ms": 1500},  # 1 两路命中
        {"level": "ERROR", "msg": "beta", "duration_ms": 2500},   # 2 两路命中
        {"level": "ERROR", "msg": "gamma", "duration_ms": 5},     # 3 仅 errors
    ]
    sizes = [line_size(x) for x in lines]
    sid = upload(make_gz(lines), page_size=2)["session_id"]

    pe1 = next_page(sid, "errors")["page_no"]  # 行 1,2
    pe2 = next_page(sid, "errors")["page_no"]  # 行 3
    ps1 = next_page(sid, "slow")["page_no"]    # 行 1,2（与 errors 共享正文）

    st = client.get(f"/sessions/{sid}").json()
    assert st["staged_bytes"] == sum(sizes)  # 共享行只存一份、只计一次
    refs = {l["line_no"]: l["refs"] for l in st["staged_lines"]}
    assert refs[1] == ["errors", "slow"] and refs[2] == ["errors", "slow"]

    # errors 乱序确认第 2 页（行 3 仅 errors 在等）：正文释放、字节扣减
    r = client.post(f"/sessions/{sid}/streams/errors/pages/{pe2}/ack").json()
    assert r["staged_bytes"] == sizes[0] + sizes[1]

    # errors 再确认第 1 页（行 1,2 与 slow 共享）：slow 还在等，
    # 正文保留、字节不减；errors 路自己的行号与页记录已全部回收
    r = client.post(f"/sessions/{sid}/streams/errors/pages/{pe1}/ack").json()
    assert r["staged_bytes"] == sizes[0] + sizes[1]
    refs = {l["line_no"]: l["refs"] for l in r["staged_lines"]}
    assert refs == {1: ["slow"], 2: ["slow"]}
    assert r["streams"]["errors"]["kept_line_nos"] == 0
    assert r["streams"]["errors"]["kept_pages"] == 0

    # slow 仍可按原页号重取行 1,2，正文完整
    again = client.get(f"/sessions/{sid}/streams/slow/pages/{ps1}").json()
    assert [row["line_no"] for row in again["rows"]] == [1, 2]
    assert again["rows"][0]["body"]["msg"] == "alpha"

    # slow 确认后正文才释放，字节归零
    r = client.post(f"/sessions/{sid}/streams/slow/pages/{ps1}/ack").json()
    assert r["staged_bytes"] == 0
    assert r["staged_lines"] == []
    client.delete(f"/sessions/{sid}")


# ---------------------------------------------------------------------------
# 取页只处理本页所需：待发已够一页时不再碰源文件
# ---------------------------------------------------------------------------
def test_next_page_only_scans_what_the_page_needs():
    # 4 行全部同时命中两路
    lines = [
        {"level": "ERROR", "msg": f"m{i}", "duration_ms": 1500} for i in range(4)
    ]
    sid = upload(make_gz(lines), page_size=2)["session_id"]

    # errors 取第 1 页：恰好扫 2 行，一行不多
    r = next_page(sid, "errors")
    assert [row["line_no"] for row in r["rows"]] == [1, 2]
    assert client.get(f"/sessions/{sid}").json()["lines_scanned"] == 2

    # errors 扫描的副作用已把行 1,2 放进 slow 待发：slow 取页零扫描
    st = client.get(f"/sessions/{sid}").json()["streams"]["slow"]
    assert st["kept_line_nos"] == 2 and st["kept_pages"] == 0  # 全部在待发
    r = next_page(sid, "slow")
    assert [row["line_no"] for row in r["rows"]] == [1, 2]
    assert client.get(f"/sessions/{sid}").json()["lines_scanned"] == 2  # 没动
    st = client.get(f"/sessions/{sid}").json()["streams"]["slow"]
    assert st["kept_line_nos"] == 2 and st["kept_pages"] == 1  # 转为待确认

    # errors 取第 2 页：再扫 2 行到 EOF，正好本页所需
    r = next_page(sid, "errors")
    assert [row["line_no"] for row in r["rows"]] == [3, 4]
    assert client.get(f"/sessions/{sid}").json()["lines_scanned"] == 4
    client.delete(f"/sessions/{sid}")


def test_refetch_after_cancel_is_409_not_500():
    """停读后页记录已回收：重取按 409 处理（旧实现会 KeyError 成 500）。"""
    lines = [{"level": "ERROR", "msg": "x", "duration_ms": 1500}]
    sid = upload(make_gz(lines), page_size=2)["session_id"]
    p1 = next_page(sid, "errors")["page_no"]
    client.post(f"/sessions/{sid}/streams/errors/cancel")
    assert client.get(f"/sessions/{sid}/streams/errors/pages/{p1}").status_code == 409
    assert client.post(f"/sessions/{sid}/streams/errors/pages/{p1}/ack").status_code == 409
    client.delete(f"/sessions/{sid}")
