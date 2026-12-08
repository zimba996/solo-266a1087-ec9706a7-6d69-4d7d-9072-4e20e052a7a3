#!/usr/bin/env bash
# 用目录 inode + strace 定位“换目录漏单”（在容器内运行；镜像已装 strace）。
#
# 背景：inotify_add_watch 绑定的是路径解析时刻的目录 inode。
#   mv inbox inbox.old 之后，旧 inode（连同 watch）还在；mkdir inbox 得到
#   新 inode，服务却仍监听旧 inode，于是新目录里的稿件全部漏收。
#
# 本脚本不依赖 pgrep/jq（slim 镜像默认没有），只用 /proc 与 python3：
#   1) 对比 /data/inbox 路径当前 inode 与服务 watch 绑定的 inode；
#   2) 打印 /proc/<pid>/fdinfo 中现存 inotify watch 的 wd/ino；
#   3) strace 跟踪服务进程的 inotify_* 调用（需要 CAP_SYS_PTRACE）。
set -euo pipefail

BASE="${BASE:-http://127.0.0.1:8000}"
INBOX="${INBOX:-/data/inbox}"

echo "== 1. 路径当前 inode =="
if [ -e "$INBOX" ]; then
  stat -c 'path=%n inode=%i' "$INBOX"
else
  echo "$INBOX 不存在（新目录尚未建好）"
fi

echo
echo "== 2. 服务自报：watch 绑定 inode vs 路径当前 inode =="
python3 - "$BASE" <<'PY'
import json, sys, urllib.request
data = json.load(urllib.request.urlopen(sys.argv[1] + "/health"))
w = data["watch"]
print(json.dumps({
    "path_exists": data["path_exists"],
    "path_inode_now": data["path_inode_now"],
    "bound_dir_inode": w["bound_dir_inode"],
    "detached": w["detached"],
    "inode_mismatch": data["inode_mismatch"],
    "reason": w["reason"],
}, indent=2, ensure_ascii=False))
PY

# 在 /proc 中找 uvicorn 服务进程
PID=""
for p in /proc/[0-9]*; do
  if tr '\0' ' ' < "$p/cmdline" 2>/dev/null | grep -q "uvicorn app.main:app"; then
    PID="${p#/proc/}"; break
  fi
done
if [ -z "$PID" ]; then
  echo "找不到 uvicorn 进程"; exit 0
fi
echo
echo "== 3. /proc/$PID/fdinfo 中的 inotify watch（wd + ino）=="
for fd in /proc/$PID/fd/*; do
  target="$(readlink "$fd" 2>/dev/null || true)"
  case "$target" in
    *inotify*)
      echo "-- $fd -> $target"
      grep inotify "$(dirname "$fd")/$(basename "$fd" | sed 's#fd/#fdinfo/#')" 2>/dev/null || true
      ;;
  esac
done

echo
echo "== 4. strace 跟踪 8 秒（另开终端执行 mv/mkdir 与 curl -X POST $BASE/recover）=="
if command -v strace >/dev/null 2>&1; then
  timeout 8 strace -f -e trace=inotify_add_watch,inotify_rm_watch,fstatat,newfstatat -p "$PID" || true
else
  echo "镜像内未找到 strace（Dockerfile 已 apt install；自建镜像请确认构建成功）"
fi
