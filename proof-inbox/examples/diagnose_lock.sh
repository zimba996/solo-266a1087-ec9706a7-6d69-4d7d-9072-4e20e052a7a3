#!/usr/bin/env bash
# 锁竞争排障：用 /proc/locks + 线程日志 + 可选 strace 核对 SQLite 写锁等待。
#
# 在 Docker Compose 环境（镜像已装 strace，且 COPY 了 examples）：
#   docker compose up -d --build
#   docker compose exec proof-inbox bash /srv/examples/diagnose_lock.sh 20
# 然后在宿主机另开终端跑：HOLD=25 bash examples/demo_lock.sh
#
# 本机直跑（无 strace 时只做 /proc/locks 与日志提示）：
#   DB_PATH=/workspace/proof-inbox/data/registry.db \
#   bash examples/diagnose_lock.sh 12
#
# 本脚本不依赖 jq/pgrep；用 /proc 找 uvicorn 进程。
set -euo pipefail

DB_PATH="${DB_PATH:-/data/registry.db}"
TRACE_SECONDS="${1:-12}"
BASE="${BASE:-http://127.0.0.1:8000}"

echo "== 1. 登记库文件与 /proc/locks 中的锁 =="
if [ ! -e "$DB_PATH" ]; then
  echo "DB 不存在: $DB_PATH（先起服务并跑过演示）"
else
  stat -c 'db=%n dev=%d inode=%i' "$DB_PATH"
  DB_INO="$(stat -c '%i' "$DB_PATH")"
  echo "-- 匹配 inode=$DB_INO 的锁（POSIX WRITE 即外部 BEGIN IMMEDIATE 持有者）--"
  awk -v ino="$DB_INO" '{
    n=split($6, a, ":");
    if (n==3 && a[3]==ino) print
  }' /proc/locks || true
fi

echo
echo "== 2. 服务 /health 锁/补齐状态 =="
python3 - "$BASE" <<'PY'
import json, sys, urllib.request
try:
    h = json.load(urllib.request.urlopen(sys.argv[1] + "/health", timeout=5))
except Exception as e:
    print("health unavailable:", e); raise SystemExit(0)
print(json.dumps({
    "registered": h.get("registered"),
    "backfill_pending": h.get("backfill_pending"),
    "backfill": h.get("backfill"),
    "registration": h.get("registration"),
    "watcher_thread_alive": h.get("watch", {}).get("thread_alive"),
}, indent=2, ensure_ascii=False))
PY

echo
echo "== 3. 找 uvicorn 进程 =="
PID=""
for p in /proc/[0-9]*; do
  if tr '\0' ' ' < "$p/cmdline" 2>/dev/null | grep -q "uvicorn app.main:app"; then
    PID="${p#/proc/}"; break
  fi
done
if [ -z "$PID" ]; then
  echo "找不到 uvicorn 进程"; exit 0
fi
echo "uvicorn pid=$PID"

echo
echo "== 4. 最近的锁/补齐线程日志标记 =="
for log in /srv/../data/lock-drill/uvicorn.log /workspace/proof-inbox/data/lock-drill/uvicorn.log /tmp/pi-uvicorn.*.log; do
  [ -f "$log" ] || continue
  echo "-- $log"
  grep -E "REG_WRITE_BLOCKED|REG_WRITE_RECOVERED|BACKFILL_" "$log" | tail -n 25 || true
done

echo
echo "== 5. strace 跟踪 ${TRACE_SECONDS}s（fcntl 锁操作 + nanosleep 退避）=="
if command -v strace >/dev/null 2>&1; then
  echo "观察重点：fcntl(F_SETLK/F_SETLKW, F_WRLCK) = -1 EAGAIN 反复出现 = 写锁等待；"
  echo "锁释放后首次 fcntl 成功，随后日志出现 REG_WRITE_RECOVERED / BACKFILL_COMPLETE。"
  timeout "$TRACE_SECONDS" strace -f -tt -e trace=fcntl,fcntl64,flock,clock_nanosleep -p "$PID" || true
else
  echo "当前环境无 strace（Docker 镜像内已安装）。锁等待证据见上一步线程日志，"
  echo "以及 examples/lock_drill.py 报告中的 /proc/locks 快照与耗时测量。"
fi
