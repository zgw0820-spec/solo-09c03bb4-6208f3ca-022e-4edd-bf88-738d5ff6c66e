# 网关日志双流分流服务（5xx / 慢请求 + 并发复盘）

值班员从**同一份 gzip 压缩的 NDJSON 网关访问日志**里，分别查询两类记录：

- **5xx 流**（`five_xx`）：状态码 `>= 500`
- **慢请求流**（`slow`）：耗时 `duration_ms >= slow_threshold_ms`（含等于）

上传时还可开启**并发复盘**（`enable_replay=true`）：从每条记录的 UTC 结束
时间戳与耗时还原请求占用区间，给出**最高在途并发**以及**最早连续维持该峰值
的起止时刻**，帮助值班员判断网关并发槽应该调到多少。

服务对上传文件**只做一次 gzip 解压扫描**，在同一个扫描过程中把命中记录分别投递给两路，
并在开启复盘时同步采集复盘事件；两路相互独立，可在扫描进行中各自分批长轮询读取，
按原顺序、每条只交付一次，并支持单路「停读」与「取消」。复盘在扫描结束后于后台
线程计算，不影响两路读取。

---

## 1. 日志格式

### 1.1 两路分流字段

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

### 1.2 并发复盘字段（仅 `enable_replay=true` 时要求）

开启复盘后，**每个非空行**都必须能还原出一个占用区间
`[end_time_ms - duration_ms, end_time_ms)`，因此每行还须包含：

| 含义 | 接受的键 | 要求 |
| --- | --- | --- |
| UTC 结束时间戳（毫秒） | `end_time_ms`（或 `end_ts_ms` / `ended_at_ms` / `end_ms`） | 整数，非负 |
| 耗时（毫秒） | `duration_ms`（或 `duration` / `latency_ms` / `elapsed_ms`） | 整数，**严格大于 0** |

- 时间戳与耗时一律使用**整数毫秒**；布尔值、浮点、字符串数字都会被拒绝。
- 请求从开始时刻计入在途，到结束时刻退出（半开区间）：同一时刻一进一出时，
  结束事件先于开始事件处理，两条首尾相接的区间不会在该时刻叠加。
- 日志行**允许乱序**：服务在后台做外部排序后再扫描时间线。
- 只要有一个非空行无法还原占用区间（坏 JSON、缺字段、类型错误、耗时 ≤ 0、
  结束时间早于推导出的开始时间），复盘即标记 `failed` 并在 `error` 中给出含行号的原因；
  两路分流仍按各自的容错规则照常工作。空行始终被忽略。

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
| `REPLAY_SORT_CHUNK` | `10000` | 复盘每个内存排序块缓冲的事件数（分析内存上限） |
| `REPLAY_MERGE_FAN_IN` | `32` | 复盘外部归并排序每轮最多合并的 run 路数 |

---

## 3. API 一览

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| `POST` | `/jobs` | 上传 gzip 日志 + 慢请求阈值，启动一次共享扫描（可带 `enable_replay`） |
| `GET` | `/jobs` | 列出所有任务 |
| `GET` | `/jobs/{job_id}` | 任务、两路与复盘的实时状态 |
| `GET` | `/jobs/{job_id}/streams/{five_xx\|slow}` | 长轮询读取一批（每条仅一次，保序） |
| `POST` | `/jobs/{job_id}/streams/{name}/stop` | **停读**：解除在途读取，保留积压，不再接收新命中 |
| `POST` | `/jobs/{job_id}/streams/{name}/cancel` | **取消**：删除该路独占暂存、清空积压、停止积压 |
| `GET` | `/jobs/{job_id}/replay` | 并发复盘报告与状态（未开启复盘返回 404） |
| `DELETE` | `/jobs/{job_id}` | 删除任务及其全部文件 |
| `GET` | `/healthz` | 健康检查 |

### 上传

```bash
curl -X POST http://localhost:8000/jobs \
  -F "file=@gateway.ndjson.gz;type=application/gzip" \
  -F "slow_threshold_ms=500" \
  -F "max_memory=1000" \
  -F "enable_replay=true"
```

- `slow_threshold_ms`：慢请求阈值（毫秒，含等于），必填。
- `max_memory`：该任务**每路**内存最多保留的未读记录条数 N，可配置；缺省取服务默认值。
- `enable_replay`：`true` / `false`（表单布尔值，缺省 `false`）。开启后按 1.2 节
  的严格格式校验每个非空行，并在任务快照里多出 `replay` 字段。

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

### 并发复盘（replay）示例

> 上传时开启 `enable_replay=true`。复盘与两路分流共用同一次解压；扫描一结束两路
> 就能读到末尾，即使复盘仍在后台计算，或复盘已经失败。

```bash
# 1) 上传开启复盘的日志（每行带整数毫秒的 UTC 结束时间戳与正整数耗时）
curl -X POST http://localhost:8000/jobs \
  -F "file=@gateway.ndjson.gz;type=application/gzip" \
  -F "slow_threshold_ms=500" \
  -F "enable_replay=true"

# 2) 轮询复盘结果；计算完成前 state 为 pending/processing
curl "http://localhost:8000/jobs/$JOB_ID/replay"
```

`ready` 响应示例：

```json
{
  "job_id": "...",
  "scan_done": true,
  "enabled": true,
  "state": "ready",
  "error": null,
  "peak_concurrency": 3,
  "peak_start_ms": 200,
  "peak_end_ms": 250,
  "request_count": 4,
  "event_count": 8,
  "max_buffered_events": 8,
  "merge_phases": 0,
  "chunk_size": 10000,
  "fan_in": 32
}
```

- 状态机：`pending`（扫描/落盘中）→ `processing`（后台外部排序 + 时间线扫描）
  → `ready` / `failed`。
- **空日志**：`state=ready`、`peak_concurrency=0`，`peak_start_ms` 与
  `peak_end_ms` 均为 `null`（时段留空）。
- **失败**：解压失败，或任一非空行无法还原占用区间时 `state=failed`，
  `error` 给出原因（坏行会带行号），且 `peak_concurrency=null`。
- `peak_start_ms` / `peak_end_ms` 是**最早**一段连续维持最高并发的半开区间
  `[start, end)`；同一时刻一进一出、并发水平没有下降时，时段保持连续。
- 未开启复盘的任务调用该接口返回 `404`；任务不存在同样 `404`。

完整可运行示例见 [`scripts/demo.sh`](scripts/demo.sh)（`./scripts/demo.sh [base_url]`）。

---

## 4. 设计与关键保证

```
                一次 gzip.open 解压扫描（单线程）
                          │  逐行解析
              ┌───────────┼──────────────────────┐
        status>=500?  duration>=阈值?      enable_replay?
              │            │                     │
        StreamState   StreamState          每行还原 [start,end)
        (5xx)          (slow)               生成 (+1/-1) 两个事件
        内存 N 条      内存 N 条             定长块排序后落 run 文件
        + 独占盘暂存   + 独占盘暂存                  │
              │            │              扫描结束后后台线程：
        长轮询读取 A  长轮询读取 B          有界 fan-in 外部归并排序
        （互相独立）                         → 时间线扫描求峰值（内存有界）
```

- **一次解压扫描**：扫描线程对 gzip 文件只 `gzip.open` 一次（有测试断言打开次数为 1），
  在同一趟遍历里向两路投递并采集复盘事件，避免重复解压。
- **扫描期间即可读**：记录边扫描边入队，读取端通过条件变量长轮询，无需等扫描结束。
- **保序 + 单次交付**：每路用「磁盘暂存（最老前缀）+ 内存（后续）」的 FIFO 队列，
  读取先盘后内存，严格保持日志原顺序，弹出即交付，不重复。
- **内存上限 N + 磁盘暂存**：内存达到 N 时，把整批内存积压转入该路**独占**的 spill 文件，
  之后新记录直接追加到该文件直到被读空；扫描线程永不因消费者慢而阻塞。
  每个 spill 文件只属于一路，取消/删除互不影响。
- **并发读写安全**：所有队列为持锁操作。读取遇到「写端仍打开时的临时 EOF」时，
  只保留读取位置、**绝不删除文件**；只有写端关闭且全部记录读空后才回收文件，
  从而避免在扫描中途误删仍在追加的暂存文件而丢记录。
- **复盘分析内存不随日志行数增长**：每条记录只产出两个定长二进制事件
  （9 字节：8 字节时间戳 + 1 字节增量），按 `REPLAY_SORT_CHUNK` 切块，块满即在
  独占的 `replay/` 目录落一个已排序 run；后台用每轮至多 `REPLAY_MERGE_FAN_IN`
  路的外部归并把 run 合成全局有序序列，再单遍扫描时间线求峰值。任意时刻内存中
  只保留「一个块 + 每路一个归并头」，与总行数无关；run 文件在报告产出或任务删除时清理。
- **复盘与两路解耦**：复盘在独立后台线程计算，状态为 `pending/processing/ready/failed`；
  扫描线程结束即对两路 `finish()`，因此扫描结束后两路一定能读完，不受复盘进度或成败影响。
- **复盘严格、分流容错**：开启复盘后任一非空行无法还原区间即令复盘 `failed`
  （错误含行号），但同一行在两路分流里仍按原有「坏行跳过、计入 `lines_invalid`」处理。
- **停读 vs 取消**：
  - `stop`：置 `stopped`，唤醒在途读取、保留积压（含盘文件）、丢弃后续命中；
  - `cancel`：置 `cancelled`，关闭并删除独占 spill、清空内存、后续命中一律丢弃，再读返回 409。
  - 二者都只作用于被操作的那一路，另一路的扫描与读取完全不受影响。

代码结构：

| 文件 | 职责 |
| --- | --- |
| `app/stream.py` | 单路有界缓冲：内存 N 条 + 独占磁盘暂存、保序、单次交付、停读/取消 |
| `app/replay.py` | 复盘：行级区间还原校验、事件切块落盘、有界外部归并排序、峰值时间线扫描 |
| `app/manager.py` | 任务管理 + 单趟 gzip 扫描，向两路投递并驱动复盘；坏行容错、错误记录 |
| `app/main.py` | FastAPI 路由：上传、长轮询读取、停读、取消、复盘报告、状态、删除 |
| `tests/` | 缓冲层 / 扫描层 / 复盘层 / API 层测试 |
| `scripts/smoke_test.py` | 对**真实运行服务**的端到端断言脚本（含复盘成功/失败/默认关闭） |
| `scripts/verify_replay_memory.py` | 用 tracemalloc 实测复盘分析内存有界，并与全量参考算法对账 |
| `scripts/demo.sh` | curl 全流程演示（含 stop / cancel / 复盘成功与失败） |

---

## 5. 本地开发与自测

```bash
python3 -m venv .venv
. .venv/bin/activate
pip install -r requirements-dev.txt

# 单元 + 接口测试（共 68 个，使用 httpx ASGITransport，无需起真实端口）
pytest

# 复盘分析内存有界性实测（tracemalloc + 全量参考算法对账）
python scripts/verify_replay_memory.py

# 端到端：先起服务，再对真实 HTTP 跑断言
LOGS_DATA_DIR=./runtime uvicorn app.main:app --port 8000
python scripts/smoke_test.py http://127.0.0.1:8000
```

---

## 6. 未完成项 / 已知边界

- 本沙箱环境**没有 Docker 守护进程**，因此 `Dockerfile` / `docker-compose.yml` 已编写并通过
  YAML 与构建逻辑核对，但**未能在此环境实际 `docker compose up` 验证**；已用真实 `uvicorn`
  进程 + HTTP 端到端测试（`scripts/smoke_test.py` 全绿）覆盖等价运行路径。请在有 Docker
  的环境执行一次 `docker compose up --build` 做最终确认。
- 复盘的事件 run 文件为定长二进制格式（`<qB`，每事件 9 字节），落在任务目录下的
  `replay/` 子目录；报告产出或删除任务后即清理，未做加密。
- 上传采用一次性读入内存（`await file.read()`），面向常规网关日志；超大文件可改为流式落盘。
- 暂存文件为明文 NDJSON（与输入一致），未做加密；多副本/高可用不在当前单机范围内。
- 任务为内存注册表，进程重启后历史任务不可见（磁盘文件仍在 `LOGS_DATA_DIR`，需人工清理）。
- 没有内置鉴权，默认假设部署在受信网络内；如需对外开放应在网关层加认证。
