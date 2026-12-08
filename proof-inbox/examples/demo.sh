#!/usr/bin/env bash
# 端到端可运行样例：换目录漏单 + 原进程内恢复 + 边出图边恢复。
#
# 用法：
#   ./examples/demo.sh            # 默认用 Docker Compose
#   MODE=local ./examples/demo.sh # 本机 venv + uvicorn（无 docker 的环境）
#
# 演示流程：
#   1) 起服务，发布 m-001/m-002，确认进待校清单；
#   2) 把出图目录改名（inode 不变，监听仍挂旧 inode）→ 服务进入 detached；
#   3) 旧目录改名后再出图（写进改名后的旧目录）→ 不入清单；
#   4) 不建新目录直接调恢复 → 报错 409（可重试）；
#   5) 建新目录，向其中投放漏收稿 m-003/m-004，恢复前再发 m-005；
#   6) 调恢复：报告 first_seen / entries_seen；
#   7) 恢复期间后台持续出图 m-100..，验证积压未补完也能登记新稿；
#   8) 全程校验断言，打印待校清单与恢复报告。
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(cd "$HERE/.." && pwd)"
MODE="${MODE:-compose}"
BASE="${BASE:-http://127.0.0.1:8000}"
DATA_DIR="$ROOT/data"
INBOX="$DATA_DIR/inbox"
OLD_INBOX="$DATA_DIR/inbox.old-$$"

pass=0; fail=0
check() { # check <描述> <条件命令...>
  local desc="$1"; shift
  if "$@"; then echo "  [PASS] $desc"; pass=$((pass+1));
  else echo "  [FAIL] $desc"; fail=$((fail+1)); fi
}
req() { curl -sS -o /tmp/pi-body.$$ -w '%{http_code}' "$@"; }
ids() { jq -r '.manuscripts[]' "$1" 2>/dev/null || true; }
export -f ids
wait_health() {
  for _ in $(seq 1 60); do
    code=$(curl -sS -o /dev/null -w '%{http_code}' "$BASE/health" || true)
    [ "$code" = "200" ] && return 0
    sleep 1
  done
  echo "service did not become healthy"; return 1
}
# 等到清单中出现指定稿号（inotify/兜底扫描异步生效）
wait_id() {
  local want="$1"
  for _ in $(seq 1 30); do
    curl -sS "$BASE/manuscripts" > /tmp/pi-list.$$
    if ids /tmp/pi-list.$$ | grep -qx "$want"; then return 0; fi
    sleep 0.5
  done
  return 1
}

cleanup() {
  if [ "$MODE" = compose ]; then
    (cd "$ROOT" && docker compose down -v >/dev/null 2>&1 || true)
  else
    [ -n "${SRV_PID:-}" ] && kill "$SRV_PID" >/dev/null 2>&1 || true
  fi
  rm -f /tmp/pi-*.$$
}
trap cleanup EXIT

echo "== 0. 准备数据目录 =="
rm -rf "$DATA_DIR"; mkdir -p "$DATA_DIR"

echo "== 1. 启动服务（$MODE）=="
if [ "$MODE" = compose ]; then
  (cd "$ROOT" && docker compose up -d --build)
else
  PY="${PY:-python3}"
  DEPS="${PI_DEPS:-/tmp/pi-deps}"
  if ! PYTHONPATH="$DEPS" "$PY" -c "import fastapi" 2>/dev/null; then
    "$PY" -m pip install --target "$DEPS" -r "$ROOT/requirements.txt"
  fi
  INBOX_DIR="$INBOX" DB_PATH="$DATA_DIR/registry.db" PYTHONPATH="$DEPS${PYTHONPATH:+:$PYTHONPATH}" \
    "$PY" -m uvicorn app.main:app --host 127.0.0.1 --port 8000 \
    --app-dir "$ROOT" >/tmp/pi-uvicorn.$$ 2>&1 &
  SRV_PID=$!
fi
wait_health
curl -sS "$BASE/health" | jq .

echo "== 2. 正常出图 m-001/m-002 =="
for m in m-001 m-002; do
  code=$(req -X POST "$BASE/publish" -H 'Content-Type: application/json' -d "{\"manuscript\":\"$m\"}")
  check "发布 $m 返回 200" test "$code" = "200"
  check "$m 进入待校清单" wait_id "$m"
done

echo "== 3. 出图目录改名（inode 保持，监听仍挂旧 inode）=="
mv "$INBOX" "$OLD_INBOX"
sleep 2
curl -sS "$BASE/health" | jq '.watch, .path_exists, .inode_mismatch'
check "服务进入 detached 状态" bash -c "curl -sS $BASE/health | jq -e '.watch.detached == true'"

echo "== 4. 改名后向旧目录出图 m-099（模拟仍在出图的上游），不应入清单 =="
# 服务端 /publish 此时 503；直接把 PDF 投进改名后的旧目录
cp "$OLD_INBOX/m-001.pdf" "$OLD_INBOX/m-099.pdf"
code=$(req -X POST "$BASE/publish" -H 'Content-Type: application/json' -d '{"manuscript":"m-099b"}')
check "新目录缺失时 /publish 返回 503" test "$code" = "503"
# 等一个兜底扫描周期，确认旧 inode 上的新稿不会被任何路径捞回
sleep 7
curl -sS "$BASE/manuscripts" > /tmp/pi-list.$$
check "旧目录新稿 m-099 不入清单" bash -c "! ids /tmp/pi-list.$$ | grep -qx m-099"
check "原有登记 m-001/m-002 继续可查" bash -c "ids /tmp/pi-list.$$ | grep -qx m-001"

echo "== 5. 新目录未建好，先调恢复 -> 期望 409 =="
code=$(req -X POST "$BASE/recover")
body=$(cat /tmp/pi-body.$$)
echo "    http=$code body=$body"
check "恢复接口在新目录缺失时报 409" test "$code" = "409"

echo "== 6. 建新目录，投放漏收稿 m-003/m-004，恢复前再投 m-005 =="
mkdir -p "$INBOX"
# 用最小合法 PDF 即可，服务只认 <稿号>.pdf 文件名
make_pdf() { printf '%%PDF-1.4\n%%%%EOF\n' > "$INBOX/$1.pdf"; }
make_pdf m-003; make_pdf m-004; make_pdf m-005
# 再放一个非 PDF 目录项，验证 entries_seen 统计的是“全部目录项”
mkdir -p "$INBOX/subdir"; echo note > "$INBOX/readme.txt"
curl -sS "$BASE/manuscripts" > /tmp/pi-list.$$
check "恢复前漏收稿尚未登记" bash -c "! ids /tmp/pi-list.$$ | grep -qx m-003"

echo "== 7. 边出图边恢复：后台持续发布 m-100..m-107 =="
(
  for i in $(seq 100 107); do
    curl -sS -o /dev/null -X POST "$BASE/publish" \
      -H 'Content-Type: application/json' -d "{\"manuscript\":\"m-$i\"}" || true
    sleep 0.3
  done
) &
PUB_PID=$!

echo "== 8. 调恢复（原进程内改挂新 inode + 补收）=="
code=$(req -X POST "$BASE/recover")
body=$(cat /tmp/pi-body.$$)
echo "    http=$code"; echo "$body" | jq . 2>/dev/null || echo "$body"
check "恢复返回 200" test "$code" = "200"
# 后台 m-100 系列可能在恢复枚举时已落盘，因此 first_seen 至少包含漏收 3 件
check "补收首次登记 >= 3 件（含 m-003/004/005）" bash -c "test $(echo "$body" | jq '.first_seen') -ge 3"
# 三个漏收稿 + readme.txt + subdir = 至少 5 个目录项（m-100 系列可能更多）
check "entries_seen 为实际枚举目录项数(>=5)" bash -c "test $(echo "$body" | jq '.entries_seen') -ge 5"
# 校验枚举项数口径一致：PDF 数 + 非 PDF 项
check "报告内 pdf_entries 与 entries_seen 口径自洽" bash -c "test $(echo "$body" | jq '.pdf_entries') -le $(echo "$body" | jq '.entries_seen')"
wait "$PUB_PID"

echo "== 9. 恢复后校验 =="
for m in m-003 m-004 m-005 m-100 m-101 m-102 m-103 m-104 m-105 m-106 m-107; do
  check "$m 已登记" wait_id "$m"
done
sleep 1
curl -sS "$BASE/manuscripts" > /tmp/pi-list.$$
check "m-099 始终未入清单" bash -c "! ids /tmp/pi-list.$$ | grep -qx m-099"
check "清单内稿号无重复（每稿仅登记一次）" bash -c "test \"\$(ids /tmp/pi-list.$$ | sort | uniq -d | wc -l)\" -eq 0"
check "detached 已解除" bash -c "curl -sS $BASE/health | jq -e '.watch.detached == false'"
check "watch 已绑定新 inode" bash -c "curl -sS $BASE/health | jq -e '.inode_mismatch == false'"

echo "== 10. 恢复后再出图 m-200，验证监听工作正常 =="
code=$(req -X POST "$BASE/publish" -H 'Content-Type: application/json' -d '{"manuscript":"m-200"}')
check "恢复后 /publish 200" test "$code" = "200"
check "m-200 进入清单" wait_id m-200

echo
echo "================ 待校清单 ================"
curl -sS "$BASE/manuscripts" | jq '.manuscripts'
echo "================ 恢复报告 ================"
curl -sS "$BASE/recoveries" | jq '.runs'
echo
echo "RESULT: pass=$pass fail=$fail"
[ "$fail" -eq 0 ]
