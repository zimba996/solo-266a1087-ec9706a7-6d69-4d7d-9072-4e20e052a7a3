#!/usr/bin/env bash
# 锁竞争修复的端到端 API 演示：
#   一批已登记稿件 -> 独立 SQLite 连接 BEGIN IMMEDIATE 持锁超过旧等待时间
#   -> 持锁时查清单/发 PDF 照常、/health 显示待补 -> 解锁后原进程自动补齐
#   -> 记录解锁到补齐耗时与实际枚举目录项数 -> 锁后新稿继续入列。
#
# 用法：
#   ./examples/demo_lock.sh                 # 默认 Docker Compose（需 docker）
#   MODE=local ./examples/demo_lock.sh      # 本机 uvicorn（无 docker 的环境）
#   HOLD=30 MODE=local ./examples/demo_lock.sh
#
# 产物（宿主）：
#   data/lock-drill/report.json   全部测量与断言
#   data/lock-drill/drill.out     演练输出
#   data/lock-drill/uvicorn.log   本机模式服务线程日志（compose 为 server.log）
# 演示全程出图目录 data/inbox 路径与 inode 不变（不做改名/换目录）。
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(cd "$HERE/.." && pwd)"
MODE="${MODE:-compose}"
BASE="${BASE:-http://127.0.0.1:8000}"
HOLD="${HOLD:-25}"
DATA_DIR="$ROOT/data"
DRILL_DIR="$DATA_DIR/lock-drill"
REPORT="$DRILL_DIR/report.json"

pass_hint() { echo "$*"; }

SRV_PID=""
LOG_FOLLOW_PID=""

cleanup() {
  if [ "$MODE" = compose ]; then
    [ -n "$LOG_FOLLOW_PID" ] && kill "$LOG_FOLLOW_PID" >/dev/null 2>&1 || true
    (cd "$ROOT" && docker compose down --remove-orphans >/dev/null 2>&1 || true)
  else
    [ -n "$SRV_PID" ] && kill "$SRV_PID" >/dev/null 2>&1 || true
  fi
}
trap cleanup EXIT

wait_health() {
  for _ in $(seq 1 90); do
    code=$(curl -sS -o /dev/null -w '%{http_code}' "$BASE/health" 2>/dev/null || true)
    [ "$code" = "200" ] && return 0
    sleep 1
  done
  echo "service did not become healthy"
  return 1
}

echo "== 0. 准备数据目录 $DATA_DIR =="
if [ "$MODE" = compose ]; then
  (cd "$ROOT" && docker compose down --remove-orphans >/dev/null 2>&1 || true)
fi
rm -rf "$DATA_DIR"
mkdir -p "$DRILL_DIR"

SERVER_LOG="$DRILL_DIR/uvicorn.log"

echo "== 1. 启动服务（MODE=$MODE）=="
if [ "$MODE" = compose ]; then
  (cd "$ROOT" && docker compose up -d --build)
  SERVER_LOG="$DRILL_DIR/server.log"
  (
    cd "$ROOT" && docker compose logs -f --no-color proof-inbox > "$SERVER_LOG" 2>&1
  ) &
  LOG_FOLLOW_PID=$!
else
  PY="${PY:-python3}"
  DEPS="${PI_DEPS:-/tmp/pi-deps}"
  if ! PYTHONPATH="$DEPS" "$PY" -c "import fastapi" 2>/dev/null; then
    echo "  安装依赖到 $DEPS ..."
    "$PY" -m pip install --target "$DEPS" -r "$ROOT/requirements.txt"
  fi
  INBOX_DIR="$DATA_DIR/inbox" DB_PATH="$DATA_DIR/registry.db" \
    PYTHONPATH="$DEPS${PYTHONPATH:+:$PYTHONPATH}" \
    "$PY" -m uvicorn app.main:app --host 127.0.0.1 --port "${PORT:-8000}" \
    --app-dir "$ROOT" > "$SERVER_LOG" 2>&1 &
  SRV_PID=$!
fi

wait_health
echo "  health:"
curl -sS "$BASE/health" | jq -c '{ok, registered, backfill: .backfill.state, registration: .registration.write_blocked, watch_alive: .watch.thread_alive}' 2>/dev/null || true

echo
echo "== 2. 运行锁竞争核验演练（持锁 ${HOLD}s）=="
set +e
python3 "$ROOT/examples/lock_drill.py" \
  --base-url "$BASE" \
  --data-dir "$DATA_DIR" \
  --hold "$HOLD" \
  --holder "$MODE" \
  --server-log "$SERVER_LOG" \
  --report "$REPORT" 2>&1 | tee "$DRILL_DIR/drill.out"
DRILL_RC=${PIPESTATUS[0]}
set -e

echo
echo "== 3. 产物与日志 =="
echo "  报告: $REPORT"
echo "  输出: $DRILL_DIR/drill.out"
echo "  服务线程日志: $SERVER_LOG"
if [ "$MODE" = compose ]; then
  (cd "$ROOT" && docker compose logs --no-color proof-inbox > "$DRILL_DIR/container.log" 2>&1 || true)
  echo "  容器完整日志: $DRILL_DIR/container.log"
fi
echo
if [ "$DRILL_RC" -eq 0 ]; then
  echo "DEMO_LOCK_RESULT: PASS"
else
  echo "DEMO_LOCK_RESULT: FAIL (drill exit=$DRILL_RC)"
  echo "---- 服务日志末尾 60 行 ----"
  tail -n 60 "$SERVER_LOG" 2>/dev/null || true
fi
exit "$DRILL_RC"
