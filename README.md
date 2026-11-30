# 部署日志双路分页器（log-pager）

值班员从**同一份**部署日志里查两类问题：

- **errors 路**：按级别（`level` 字段，默认 `ERROR`）查报错；
- **slow 路**：按毫秒耗时下限（`duration_ms` 字段，默认 `1000`）查慢请求。

源文件是 gzip 压缩的 JSONL，在 `/docs`（Swagger UI）上传。**整个会话只做一次顺序解压扫描**，两路各自按原行号顺序分页取结果；暂存区有字节上限，超了会暂停扫描，确认/取消释放空间后续扫。

## 启动

```bash
# Docker（推荐）
docker compose up --build
# → http://localhost:8000/docs

# 本地开发
pip install -r requirements-dev.txt
uvicorn app.main:app --reload

# 测试
python -m pytest tests/ -v
```

## 使用流程

1. `POST /sessions` — 上传 `*.jsonl.gz`，表单参数：
   `level`、`min_duration_ms`、`page_size`（每页行数上限）、`max_pending_bytes`（待确认日志的暂存字节上限）。
2. `POST /sessions/{sid}/streams/{errors|slow}/pages/next` — 取下一页（可选 `?limit=` 小于 page_size）。
3. `GET  /sessions/{sid}/streams/{stream}/pages/{page_no}` — **未确认**的页按原页号重取。
4. `POST /sessions/{sid}/streams/{stream}/pages/{page_no}/ack` — 确认一页，释放该页中无人再等的正文。
5. `POST /sessions/{sid}/streams/{stream}/cancel` — 停读一路，释放其全部暂存。
6. `GET  /sessions/{sid}` — 状态（暂存字节、暂停行号、预读行号、每路进度）。
7. `DELETE /sessions/{sid}` — 关闭会话、删除上传文件。

## 语义约定

- **字节计费**：按原始行字节数（不含换行符）计；两路命中同一行只暂存一份正文、只计一次；已发未确认的行仍计入暂存；预读的一行不计入。
- **暂停/续扫**：下一行（含预读行）放不下（`staged_bytes + 行字节 > max_pending_bytes`，等于上限可放）时暂停扫描，响应带 `paused=true`、`pause_line_no`、`staged_bytes`；任一路确认一页或取消后，释放无人再等的正文，下一次取页时空间够了就接着扫。
- **短页**：EOF、扫描暂停、或另一路停读时，有结果即交付不足 `page_size` 的短页（`short=true`）。
- **页序**：每路各自按原行号顺序出页，页号从 1 递增；已确认/已取消的页正文已释放，重取返回 409。
- **单次解压**：源文件在会话生命周期内只有一个顺序扫描句柄，取页/重取/确认/取消都不会重新解压（上传时另有 1 字节的 gzip 头校验）。
- **匹配规则**：`level` 字符串精确匹配（忽略大小写）；`duration_ms` 为数值且 `>= min_duration_ms`；坏 JSON 行、非对象行直接跳过且不计费。

## 做成

- gzip JSONL 上传（/docs 可传），会话级配置四参数。
- 单次顺序解压扫描，双路（errors/slow）共享；两路命中同一行共用一份暂存正文（refs 计数）。
- 暂存字节上限背压：暂停时返回行号与暂存字节；预读一行不计费。
- 确认/取消释放无人再等的正文，空间够了续扫；一路停读后另一路可出短页。
- 每页行数上限（会话级 + 单页 limit）、未确认页按原页号重取、已发未确认行计入暂存。
- 状态查询、会话删除清理；Dockerfile + docker-compose.yml。

## 测过

- `tests/test_flow.py`（6 个用例全过，Python 3.11 + FastAPI 0.165）：
  - 两路命中同一行的样例：共享正文只计一次 → 暂停在行 4 → 确认续扫 → 再暂停在行 5 → slow 停读 → errors 出 EOF 短页；
  - 单次解压：monkeypatch 计数 `gzip.open`，取页/重取/确认/取消均不再打开源文件；
  - 每页行数上限与按序出页、单页 limit 截断；
  - 错误分支：重复确认/重取已确认页 409、未知页/流/会话 404、取消后取页 409、非 gzip 上传 400、坏行跳过；
  - `/docs` 与 OpenAPI 可用。
- 真机冒烟：uvicorn 起服务，curl 走通上传 → 双路取页 → 重取 → 确认续扫 → 停读短页 → 删除全流程。
- docker-compose.yml 通过 YAML 解析校验；本机无 docker 守护进程，镜像构建未实际执行。

## 待补

- 会话与暂存全在内存，重启即失；无 TTL 过期清理（僵尸会话占内存）。
- 单进程模型；多 worker 需要外置共享状态（如 Redis）与文件锁。
- 无鉴权/多租户隔离；上传大小无限制、无限流。
- 匹配字段固定为 `level` / `duration_ms`；不支持多级别、正则、时间窗过滤。
- 续扫是惰性的（下次取页时触发）；没有后台主动推进或 WebSocket/Webhook 通知。
- 坏行只跳过，没有死信队列/统计指标（如 Prometheus）。
