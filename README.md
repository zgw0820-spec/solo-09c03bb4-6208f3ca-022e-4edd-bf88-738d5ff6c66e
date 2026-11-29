# 网关日志双流分流服务（5xx / 慢请求）

值班员从**同一份 gzip 压缩的 NDJSON 网关访问日志**里，分别查询两类记录：

- **5xx 流**（`five_xx`）：状态码 `>= 500`
- **慢请求流**（`slow`）：耗时 `duration_ms >= slow_threshold_ms`（含等于）

服务对上传文件**只做一次 gzip 解压扫描**，在同一个扫描过程中把命中记录分别投递给两路；
两路相互独立，可在扫描进行中各自分批长轮询读取，按原顺序、每条只交付一次，
并支持单路「停读」与「取消」。

---

## 1. 日志格式

每行一条 JSON（NDJSON），gzip 压缩后上传。字段支持常见别名：

| 含义 | 接受的键 |
| --- | --- |
| 请求编号 | `request_id`（或 `id` / `req_id`） |
| 状态码 | `status`（或 `status_code` / `code`） |
| 耗时（毫秒） | `duration_ms`（或 `duration` / `latency_ms` / `elapsed_ms`） |

示例行：

```json
{"request_id": "req-0001", "status": 503, "duration_ms": 820}
```

无法解析的行（坏 JSON、缺字段、类型错误）会被跳过并计入 `lines_invalid`，不会中断扫描。

---

## 2. 快速开始（Docker Compose）

```bash
docker compose up --build
# 服务监听 http://localhost:8000 ，数据与暂存落在宿主机 ./runtime
curl http://localhost:8000/healthz
```

可在 `docker-compose.yml` 通过环境变量调整：

| 变量 | 默认 | 含义 |
| --- | --- | --- |
| `DEFAULT_MAX_MEMORY` | `1000` | 每路内存最多保留的未读记录条数 N（上传时可覆盖） |
| `MAX_BATCH` | `500` | 单次读取返回的最大条数 |
| `MAX_WAIT_SECONDS` | `30` | 长轮询最大等待秒数 |
| `LOGS_DATA_DIR` | `/data` | 上传文件与各路独占暂存的根目录 |

---

## 3. API 一览

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| `POST` | `/jobs` | 上传 gzip 日志 + 慢请求阈值，启动一次共享扫描 |
| `GET` | `/jobs` | 列出所有任务 |
| `GET` | `/jobs/{job_id}` | 任务与两路的实时状态 |
| `GET` | `/jobs/{job_id}/streams/{five_xx\|slow}` | 长轮询读取一批（每条仅一次，保序） |
| `POST` | `/jobs/{job_id}/streams/{name}/stop` | **停读**：解除在途读取，保留积压，不再接收新命中 |
| `POST` | `/jobs/{job_id}/streams/{name}/cancel` | **取消**：删除该路独占暂存、清空积压、停止积压 |
| `DELETE` | `/jobs/{job_id}` | 删除任务及其全部文件 |
| `GET` | `/healthz` | 健康检查 |

### 上传

```bash
curl -X POST http://localhost:8000/jobs \
  -F "file=@gateway.ndjson.gz;type=application/gzip" \
  -F "slow_threshold_ms=500" \
  -F "max_memory=1000"
```

- `slow_threshold_ms`：慢请求阈值（毫秒，含等于），必填。
- `max_memory`：该任务**每路**内存最多保留的未读记录条数 N，可配置；缺省取服务默认值。

### 分批读取（长轮询）

```bash
curl "http://localhost:8000/jobs/$JOB_ID/streams/five_xx?max_records=100&wait_seconds=5"
```

响应：

```json
{
  "job_id": "...",
  "stream": "five_xx",
  "records": [ {"request_id": "req-0001", "status": 503, "duration_ms": 820, "line_no": 12} ],
  "count": 1,
  "state": "finished",
  "scan_done": true,
  "finished": true,
  "memory_records": 0,
  "spill_records": 0,
  "published": 12,
  "delivered": 12
}
```

- 同一请求编号若既 5xx 又慢，会**分别**出现在两路；但在每一路内只交付一次。
- 客户端循环读取，直到响应里 `finished=true`（扫描完成且该路已无积压）。
- `wait_seconds` 内有数据即返回；扫描进行中无数据时最多等待该时长。

### 停读（stop）示例

> 值班员不再看这一路，但**保留已有积压**（必要时在磁盘），扫描线程不再为它积压新记录；另一路不受影响。

```bash
curl -X POST http://localhost:8000/jobs/$JOB_ID/streams/slow/stop
# -> {"stream": "slow", "state": "stopped", "memory_records": ..., "spill_records": ...}

# 另一路 5xx 仍可一直读到末尾
curl "http://localhost:8000/jobs/$JOB_ID/streams/five_xx?max_records=100&wait_seconds=5"
```

### 取消（cancel）示例

> 彻底放弃这一路：**立即删除它独占的磁盘暂存文件**、清空内存积压并停止继续积压；另一路照常读完。

```bash
curl -X POST http://localhost:8000/jobs/$JOB_ID/streams/slow/cancel
# -> {"stream": "slow", "state": "cancelled", "memory_records": 0, "spill_records": 0}

# 之后再读该路返回 409
curl -i http://localhost:8000/jobs/$JOB_ID/streams/slow   # HTTP/1.1 409 Conflict

# 另一路不受影响
curl "http://localhost:8000/jobs/$JOB_ID/streams/five_xx?max_records=100&wait_seconds=5"
```

完整可运行示例见 [`scripts/demo.sh`](scripts/demo.sh)（`./scripts/demo.sh [base_url]`）。

---

## 4. 设计与关键保证

```
                一次 gzip.open 解压扫描（单线程）
                          │  逐行解析
              ┌───────────┴───────────┐
        status>=500?            duration>=阈值?
              │                         │
        StreamState(5xx)        StreamState(slow)
        内存 N 条 + 独占盘暂存    内存 N 条 + 独占盘暂存
              │                         │
        长轮询分批读取 A          长轮询分批读取 B   （互相独立）
```

- **一次解压扫描**：扫描线程对 gzip 文件只 `gzip.open` 一次（有测试断言打开次数为 1），
  在同一趟遍历里向两路投递，避免重复解压。
- **扫描期间即可读**：记录边扫描边入队，读取端通过条件变量长轮询，无需等扫描结束。
- **保序 + 单次交付**：每路用「磁盘暂存（最老前缀）+ 内存（后续）」的 FIFO 队列，
  读取先盘后内存，严格保持日志原顺序，弹出即交付，不重复。
- **内存上限 N + 磁盘暂存**：内存达到 N 时，把整批内存积压转入该路**独占**的 spill 文件，
  之后新记录直接追加到该文件直到被读空；扫描线程永不因消费者慢而阻塞。
  每个 spill 文件只属于一路，取消/删除互不影响。
- **并发读写安全**：所有队列为持锁操作。读取遇到「写端仍打开时的临时 EOF」时，
  只保留读取位置、**绝不删除文件**；只有写端关闭且全部记录读空后才回收文件，
  从而避免在扫描中途误删仍在追加的暂存文件而丢记录。
- **停读 vs 取消**：
  - `stop`：置 `stopped`，唤醒在途读取、保留积压（含盘文件）、丢弃后续命中；
  - `cancel`：置 `cancelled`，关闭并删除独占 spill、清空内存、后续命中一律丢弃，再读返回 409。
  - 二者都只作用于被操作的那一路，另一路的扫描与读取完全不受影响。

代码结构：

| 文件 | 职责 |
| --- | --- |
| `app/stream.py` | 单路有界缓冲：内存 N 条 + 独占磁盘暂存、保序、单次交付、停读/取消 |
| `app/manager.py` | 任务管理 + 单趟 gzip 扫描，向两路投递；坏行容错、错误记录 |
| `app/main.py` | FastAPI 路由：上传、长轮询读取、停读、取消、状态、删除 |
| `tests/` | 缓冲层 / 扫描层 / API 层测试 |
| `scripts/smoke_test.py` | 对**真实运行服务**的端到端断言脚本 |
| `scripts/demo.sh` | curl 全流程演示（含 stop / cancel） |

---

## 5. 本地开发与自测

```bash
python3 -m venv .venv
. .venv/bin/activate
pip install -r requirements-dev.txt

# 单元 + 接口测试（共 28 个，使用 httpx ASGITransport，无需起真实端口）
pytest

# 端到端：先起服务，再对真实 HTTP 跑断言
LOGS_DATA_DIR=./runtime uvicorn app.main:app --port 8000
python scripts/smoke_test.py http://127.0.0.1:8000
```

---

## 6. 未完成项 / 已知边界

- 本沙箱环境**没有 Docker 守护进程**，因此 `Dockerfile` / `docker-compose.yml` 已编写并通过
  YAML 与构建逻辑核对，但**未能在此环境实际 `docker compose up` 验证**；已用真实 `uvicorn`
  进程 + HTTP 端到端测试覆盖等价运行路径。请在有 Docker 的环境执行一次
  `docker compose up --build` 做最终确认。
- 上传采用一次性读入内存（`await file.read()`），面向常规网关日志；超大文件可改为流式落盘。
- 暂存文件为明文 NDJSON（与输入一致），未做加密；多副本/高可用不在当前单机范围内。
- 任务为内存注册表，进程重启后历史任务不可见（磁盘文件仍在 `LOGS_DATA_DIR`，需人工清理）。
- 没有内置鉴权，默认假设部署在受信网络内；如需对外开放应在网关层加认证。
