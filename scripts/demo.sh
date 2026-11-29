#!/usr/bin/env bash
# 端到端演示：生成 gzip NDJSON 网关日志，上传后分别读取 5xx 与慢请求两路，
# 并演示「停读 stop」与「取消 cancel」两个 API 的区别。
#
# 用法：
#   ./scripts/demo.sh [BASE_URL]
# 依赖：curl、jq、python3
set -euo pipefail

BASE="${1:-http://127.0.0.1:8000}"
TMP="$(mktemp -d)"
trap 'rm -rf "$TMP"' EXIT

echo "== 1) 生成样例日志（30 行，含 5xx、慢请求、二者重叠、坏行）=="
LOG="$TMP/gateway.ndjson.gz"
python3 - "$LOG" <<'PY'
import gzip, json, sys
path = sys.argv[1]
with gzip.open(path, "wt", encoding="utf-8") as fh:
    for i in range(30):
        rec = {
            "request_id": f"req-{i:04d}",
            "status": 503 if i % 10 == 0 else (200 if i % 3 else 404),
            "duration_ms": 1000 if i % 7 == 0 else i,
        }
        fh.write(json.dumps(rec) + "\n")
    fh.write("this-line-is-not-json\n")  # 坏行：应被跳过而非中断扫描
print("wrote", path)
PY
ls -l "$LOG"

echo
echo "== 2) 上传：慢请求阈值 500ms，每路内存最多保留 N=4 条（其余落盘）=="
JOB=$(curl -sS -X POST "$BASE/jobs" \
  -F "file=@$LOG;type=application/gzip" \
  -F "slow_threshold_ms=500" \
  -F "max_memory=4")
echo "$JOB" | jq .
JOB_ID=$(echo "$JOB" | jq -r .job_id)

echo
echo "== 3) 分批读取 5xx 一路（长轮询，每条只交付一次，按原顺序）=="
curl -sS "$BASE/jobs/$JOB_ID/streams/five_xx?max_records=10&wait_seconds=2" | jq \
  '{stream, count, state, finished, ids: [.records[].request_id]}'

echo
echo "== 4) 分批读取慢请求一路（与 5xx 相互独立，可读到末尾）=="
curl -sS "$BASE/jobs/$JOB_ID/streams/slow?max_records=10&wait_seconds=2" | jq \
  '{stream, count, state, finished, ids: [.records[].request_id]}'

echo
echo "== 5) 停读 STOP 示例：解除在途长轮询、保留积压、不再接收新命中 =="
curl -sS -X POST "$BASE/jobs/$JOB_ID/streams/slow/stop" | jq \
  '{stream, state, memory_records, spill_records}'

echo
echo "== 6) 再建一个任务演示取消 CANCEL：清理该路独占暂存并停止积压 =="
JOB2=$(curl -sS -X POST "$BASE/jobs" \
  -F "file=@$LOG;type=application/gzip" \
  -F "slow_threshold_ms=1" \
  -F "max_memory=1")
JOB2_ID=$(echo "$JOB2" | jq -r .job_id)
sleep 1  # 让扫描产生积压/落盘
echo "取消前状态："
curl -sS "$BASE/jobs/$JOB2_ID" | jq '.streams.slow | {state, memory_records, spill_records, spill_file}'
echo "调用 cancel："
curl -sS -X POST "$BASE/jobs/$JOB2_ID/streams/slow/cancel" | jq \
  '{stream, state, memory_records, spill_records}'
echo "取消后再读该路 -> 预期 409："
curl -sS -o /dev/null -w "HTTP %{http_code}\n" "$BASE/jobs/$JOB2_ID/streams/slow"
echo "另一路（5xx）不受影响，照常读完："
curl -sS "$BASE/jobs/$JOB2_ID/streams/five_xx?max_records=100&wait_seconds=2" | jq \
  '{stream, count, finished, ids: [.records[].request_id]}'

echo
echo "== 7) 并发复盘：开启 enable_replay，上传带 UTC 结束时间戳的日志 =="
REPLAY_LOG="$TMP/replay.ndjson.gz"
python3 - "$REPLAY_LOG" <<'PY'
import gzip, json, sys
# 区间（故意乱序）：[100,600) [200,700) [650,800) [0,250)
# 峰值并发 3，最早连续维持峰值的时段 [200,250)
rows = [
    {"request_id": "r1", "status": 200, "end_time_ms": 600, "duration_ms": 500},
    {"request_id": "r2", "status": 503, "end_time_ms": 700, "duration_ms": 500},
    {"request_id": "r3", "status": 200, "end_time_ms": 800, "duration_ms": 150},
    {"request_id": "r4", "status": 500, "end_time_ms": 250, "duration_ms": 250},
]
with gzip.open(sys.argv[1], "wt", encoding="utf-8") as fh:
    for rec in rows:
        fh.write(json.dumps(rec) + "\n")
print("wrote", sys.argv[1])
PY
JOB3=$(curl -sS -X POST "$BASE/jobs" \
  -F "file=@$REPLAY_LOG;type=application/gzip" \
  -F "slow_threshold_ms=500" \
  -F "max_memory=4" \
  -F "enable_replay=true")
JOB3_ID=$(echo "$JOB3" | jq -r .job_id)
echo "复盘状态（计算中为 pending/processing，完成后 ready）："
curl -sS "$BASE/jobs/$JOB3_ID/replay" | jq .

echo
echo "== 8) 复盘失败示例：存在无法还原占用区间的非空行 =="
BAD_LOG="$TMP/bad-replay.ndjson.gz"
python3 - "$BAD_LOG" <<'PY'
import gzip, json, sys
with gzip.open(sys.argv[1], "wt", encoding="utf-8") as fh:
    fh.write(json.dumps({"request_id": "x",
                         "end_time_ms": 100, "duration_ms": 10}) + "\n")
    fh.write("this-line-cannot-be-restored\n")
PY
JOB4=$(curl -sS -X POST "$BASE/jobs" \
  -F "file=@$BAD_LOG;type=application/gzip" \
  -F "slow_threshold_ms=100" \
  -F "enable_replay=true")
JOB4_ID=$(echo "$JOB4" | jq -r .job_id)
curl -sS "$BASE/jobs/$JOB4_ID/replay" | jq '{state, error, peak_concurrency}'

echo
echo "== 9) 查看任务状态并清理 =="
curl -sS "$BASE/jobs/$JOB2_ID" | jq '{job_id, scan_done, lines_total, lines_invalid}'
curl -sS -X DELETE "$BASE/jobs/$JOB_ID"   | jq .
curl -sS -X DELETE "$BASE/jobs/$JOB2_ID" | jq .
curl -sS -X DELETE "$BASE/jobs/$JOB3_ID" | jq .
curl -sS -X DELETE "$BASE/jobs/$JOB4_ID" | jq .
echo "demo finished."
