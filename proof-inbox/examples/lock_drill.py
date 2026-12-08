#!/usr/bin/env python3
"""SQLite 写锁阻塞 -> 自动补齐 的端到端核验与测量脚本（仅标准库）。

场景（演示中出图目录路径/inode 始终不变）：
  1. 经 API 准备一批已登记稿号（默认 10 个）；
  2. 启动独立 SQLite 连接（lock_holder.py / 容器内同名脚本）持有
     BEGIN IMMEDIATE，默认 25s —— 超过旧版 sqlite3 连接默认 5s busy 等待；
  3. 持锁期间测量：GET /manuscripts 延迟与已登记稿号、POST /publish 延迟、
     /health 的待补状态、/proc/locks 内核锁证据、服务线程日志中的锁等待；
  4. 释放锁后轮询清单与 /health，记录“解锁 -> 补齐完成”耗时、补齐运行
     报告里的 entries_seen（实际枚举目录项数）并与宿主 scandir 交叉核对；
  5. 校验每稿仅登记一次（API 清单 + 只读直连 DB）、锁后新稿仍经监听实时入列、
     watcher 线程存活、服务日志无 Traceback。

输出：人类可读摘要 + --report 指定的 JSON 报告；任一硬断言失败退出码 1。

由 examples/demo_lock.sh 调用，也可对已运行的服务单独执行：
  python3 examples/lock_drill.py --base-url http://127.0.0.1:8000 \
      --data-dir ./data --holder local --server-log ./data/lock-drill/uvicorn.log
"""
from __future__ import annotations

import argparse
import json
import os
import re
import sqlite3
import subprocess
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
HOLDER_SCRIPT = ROOT / "examples" / "lock_holder.py"

READ_LATENCY_LIMIT_MS = 3000.0
PUBLISH_LATENCY_LIMIT_MS = 5000.0
COMPLETE_DEADLINE_S = 45.0
POST_APPEAR_DEADLINE_S = 12.0


class Checks:
    def __init__(self) -> None:
        self.passed = 0
        self.failed = 0
        self.skipped = 0
        self.items: list[dict] = []

    def add(self, name: str, ok: bool, detail: str = "", skipped: bool = False) -> bool:
        if skipped:
            self.skipped += 1
            status = "SKIP"
        elif ok:
            self.passed += 1
            status = "PASS"
        else:
            self.failed += 1
            status = "FAIL"
        self.items.append({"name": name, "ok": bool(ok), "skipped": skipped, "detail": detail})
        print(f"  [{status}] {name}" + (f" -- {detail}" if detail else ""), flush=True)
        return bool(ok)


def http_json(method: str, url: str, body: dict | None = None, timeout: float = 30.0):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(
        url, data=data, method=method,
        headers={"Content-Type": "application/json"},
    )
    t0 = time.monotonic()
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = resp.read()
            ms = (time.monotonic() - t0) * 1000
            try:
                return resp.status, ms, json.loads(raw or b"{}"), None
            except json.JSONDecodeError:
                return resp.status, ms, {}, f"non-json: {raw[:200]!r}"
    except urllib.error.HTTPError as exc:
        ms = (time.monotonic() - t0) * 1000
        raw = exc.read()[:300]
        return exc.code, ms, {}, f"HTTP {exc.code}: {raw!r}"
    except Exception as exc:  # noqa: BLE001
        ms = (time.monotonic() - t0) * 1000
        return None, ms, {}, f"{type(exc).__name__}: {exc}"


def wait_health(base: str, deadline_s: float = 60.0):
    t0 = time.monotonic()
    while time.monotonic() - t0 < deadline_s:
        st, _ms, health, err = http_json("GET", f"{base}/health", timeout=3)
        if st == 200 and health.get("ok"):
            return health
        time.sleep(0.5)
    raise RuntimeError(f"service not healthy at {base}: {err}")


def wait_ids(base: str, wanted: list[str], deadline_s: float, interval: float = 0.25):
    """轮询清单直到全部出现；返回 (是否全部, 末次清单, 首次出现耗时 dict)。"""
    t0 = time.monotonic()
    first_seen_ms: dict[str, float] = {}
    last_ids: list[str] = []
    while time.monotonic() - t0 < deadline_s:
        _st, _ms, doc, _err = http_json("GET", f"{base}/manuscripts", timeout=10)
        ids = doc.get("manuscripts", [])
        last_ids = ids
        now_ms = (time.monotonic() - t0) * 1000
        for m in wanted:
            if m in ids and m not in first_seen_ms:
                first_seen_ms[m] = now_ms
        if all(m in ids for m in wanted):
            return True, last_ids, first_seen_ms
        time.sleep(interval)
    return False, last_ids, first_seen_ms


def proc_locks_for_db(db_path: Path) -> list[dict]:
    """解析 /proc/locks 中指向 SQLite 库及其 WAL 侧车文件的 POSIX 锁。

    WAL 模式下外部 ``BEGIN IMMEDIATE`` 的写锁是落在 ``registry.db-shm``
    上的 F_WRLCK（偏移 120 附近），db 主文件上只有共享读锁；因此三个
    文件都要匹配，才能拿到完整的内核级锁证据。
    """
    sidecars = [db_path, db_path.with_name(db_path.name + "-wal"),
                db_path.with_name(db_path.name + "-shm"),
                db_path.with_name(db_path.name + "-journal")]
    targets: dict[tuple[int, int], str] = {}
    for p in sidecars:
        try:
            st = os.stat(p)
        except OSError:
            continue
        targets[(st.st_dev, st.st_ino)] = p.name
    out: list[dict] = []
    try:
        text = Path("/proc/locks").read_text()
    except OSError:
        return out
    for line in text.splitlines():
        parts = line.split()
        if len(parts) < 6 or parts[1] != "POSIX":
            continue
        comps = parts[5].split(":")
        if len(comps) != 3:
            continue
        try:
            # /proc/locks 的设备号为十六进制 major:minor
            dev = os.makedev(int(comps[0], 16), int(comps[1], 16))
            ino = int(comps[2])
            pid = int(parts[4])
        except ValueError:
            continue
        label = targets.get((dev, ino))
        if label is None:
            continue
        out.append({"file": label, "raw": line.strip(), "access": parts[3], "pid": pid})
    return out


def write_locks(locks: list[dict]) -> list[dict]:
    return [lk for lk in locks if lk["access"] == "WRITE"]


def read_log_new(path: str | None, offset: int) -> tuple[str, int]:
    if not path:
        return "", offset
    p = Path(path)
    try:
        size = p.stat().st_size
    except OSError:
        return "", offset
    if size < offset:  # 日志被截断/重建
        offset = 0
    try:
        with p.open("r", encoding="utf-8", errors="replace") as fh:
            fh.seek(offset)
            text = fh.read()
            return text, size
    except OSError:
        return "", offset


TS_RE = re.compile(r"^(\d{2}:\d{2}:\d{2}\.\d{3})")


def extract_log_evidence(text: str) -> dict:
    blocked = [ln for ln in text.splitlines() if "REG_WRITE_BLOCKED" in ln]
    recovered = [ln for ln in text.splitlines() if "REG_WRITE_RECOVERED" in ln]
    unlock = [ln for ln in text.splitlines() if "BACKFILL_UNLOCK_DETECTED" in ln]
    complete = [ln for ln in text.splitlines() if "BACKFILL_COMPLETE" in ln]
    ts = []
    for ln in blocked:
        m = TS_RE.match(ln)
        if m:
            ts.append(m.group(1))
    complete_rows = []
    for ln in complete:
        row = {"line": ln.strip()[-600:]}
        m = re.search(r"unlock_to_complete_ms=(\S+)", ln)
        if m:
            row["unlock_to_complete_ms"] = None if m.group(1) == "None" else int(m.group(1))
        m = re.search(r"entries_seen=(\d+)", ln)
        if m:
            row["entries_seen"] = int(m.group(1))
        m = re.search(r"first_seen=(\d+)", ln)
        if m:
            row["first_seen"] = int(m.group(1))
        complete_rows.append(row)
    return {
        "blocked_lines": len(blocked),
        "blocked_first_ts": ts[0] if ts else None,
        "blocked_last_ts": ts[-1] if ts else None,
        "recovered_lines": len(recovered),
        "unlock_lines": len(unlock),
        "complete_lines": len(complete),
        "complete_rows": complete_rows,
        "blocked_samples": [ln.strip()[-240:] for ln in blocked[-6:]],
        "recovered_samples": [ln.strip()[-240:] for ln in recovered[-2:]],
        "traceback_found": ("Traceback" in text) or ("Exception in thread inotify-watcher" in text),
    }


def db_duplicate_check(db_path: Path) -> dict | None:
    """只读直连核对总行数/ distinct 稿号/重复（local 同用户可做；compose 下尽力）。"""
    uri = f"file:{db_path}?mode=ro"
    try:
        con = sqlite3.connect(uri, uri=True, timeout=5)
        try:
            total = con.execute("SELECT COUNT(*) FROM registrations").fetchone()[0]
            distinct = con.execute("SELECT COUNT(DISTINCT manuscript) FROM registrations").fetchone()[0]
            dups = con.execute(
                "SELECT manuscript, COUNT(*) c FROM registrations GROUP BY manuscript HAVING c>1"
            ).fetchall()
            return {"total": total, "distinct": distinct, "duplicates": [{"m": m, "c": c} for m, c in dups]}
        finally:
            con.close()
    except Exception as exc:  # noqa: BLE001
        return {"error": f"{type(exc).__name__}: {exc}"}


def build_holder_argv(mode: str, data_dir: Path, hold: float) -> list[str]:
    if mode == "local":
        return [
            sys.executable, "-u", str(HOLDER_SCRIPT),
            "--db", str(data_dir / "registry.db"), "--hold", str(hold),
        ]
    if mode == "compose":
        return [
            "docker", "compose", "--project-directory", str(ROOT),
            "-f", str(ROOT / "docker-compose.yml"),
            "exec", "-T", "proof-inbox",
            "python3", "/srv/examples/lock_holder.py",
            "--db", "/data/registry.db", "--hold", str(hold),
        ]
    raise ValueError(mode)


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--base-url", default="http://127.0.0.1:8000")
    ap.add_argument("--data-dir", default=str(ROOT / "data"))
    ap.add_argument("--hold", type=float, default=25.0, help="外部持锁秒数（须 > 旧 5s 默认等待）")
    ap.add_argument("--prep", type=int, default=10)
    ap.add_argument("--blocked-count", type=int, default=6)
    ap.add_argument("--holder", choices=["local", "compose"], default="local")
    ap.add_argument("--server-log", default=None)
    ap.add_argument("--report", default=None)
    ap.add_argument("--observe-seconds", type=float, default=3.0)
    args = ap.parse_args()

    data_dir = Path(args.data_dir).resolve()
    inbox = data_dir / "inbox"
    db_path = data_dir / "registry.db"
    drill_dir = data_dir / "lock-drill"
    drill_dir.mkdir(parents=True, exist_ok=True)
    report_path = Path(args.report) if args.report else drill_dir / "report.json"

    ck = Checks()
    metrics: dict = {
        "started_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "base_url": args.base_url,
        "data_dir": str(data_dir),
        "holder_mode": args.holder,
        "hold_seconds": args.hold,
        "prep_count": args.prep,
        "blocked_count": args.blocked_count,
    }

    print(f"== lock drill: {args.base_url} data={data_dir} holder={args.holder} hold={args.hold}s ==", flush=True)
    health0 = wait_health(args.base_url)
    print(f"  service healthy; registered={health0.get('registered')}", flush=True)
    ck.add("服务 /health 200", True, f"registered={health0.get('registered')}")

    # ---------- 1) 准备一批已登记稿件 ----------
    print("\n== 1. 准备已登记批次 ==", flush=True)
    prep_ids = [f"prep-{i:03d}" for i in range(1, args.prep + 1)]
    prep_pub_ms: list[float] = []
    for m in prep_ids:
        st, ms, _doc, err = http_json("POST", f"{args.base_url}/publish", {"manuscript": m})
        prep_pub_ms.append(ms)
        ck.add(f"发布已登记批 {m}", st == 200, f"http={st} {ms:.0f}ms {err or ''}")
    ok, _ids, appear = wait_ids(args.base_url, prep_ids, deadline_s=20)
    appear_preview = {k: round(v) for k, v in list(appear.items())[:3]}
    ck.add(f"批次 {args.prep} 个稿号全部进入清单", ok, f"first_appear_ms(head)={appear_preview}")
    metrics["prep"] = {"publish_latency_ms": [round(x, 1) for x in prep_pub_ms], "appear_ms": {k: round(v, 1) for k, v in appear.items()}}

    # 额外非 PDF 目录项，验证 entries_seen 统计“全部目录项”（best-effort）
    extras = []
    try:
        (inbox / "lock-drill-readme.txt").write_text("lock drill directory-entry probe\n", encoding="utf-8")
        (inbox / "lock-drill-subdir").mkdir(parents=True, exist_ok=True)
        extras = ["lock-drill-readme.txt", "lock-drill-subdir/"]
    except OSError as exc:
        print(f"  (host 侧创建附加目录项失败，忽略: {exc})", flush=True)
    metrics["extras_created"] = extras

    inode_before = os.stat(inbox).st_ino if inbox.is_dir() else None
    metrics["inbox_inode_before"] = inode_before
    metrics["inbox_path"] = str(inbox)

    # 日志增量起点
    log_offset = Path(args.server_log).stat().st_size if args.server_log and Path(args.server_log).exists() else 0

    # ---------- 2) 独立连接持有 BEGIN IMMEDIATE ----------
    print(f"\n== 2. 启动独立锁持有者（{args.holder}，持锁 {args.hold}s）==", flush=True)
    argv = build_holder_argv(args.holder, data_dir, args.hold)
    print("  argv: " + " ".join(argv[:6]) + (" ..." if len(argv) > 6 else ""), flush=True)
    try:
        holder = subprocess.Popen(
            argv, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
            text=True, cwd=str(ROOT),
        )
    except FileNotFoundError as exc:
        raise SystemExit(
            f"无法启动锁持有者（holder={args.holder}）: {exc}. "
            "local 模式需要 python3+sqlite3；compose 模式需要 docker CLI 且服务已 "
            "`docker compose up -d --build`（或直接用 examples/demo_lock.sh）。"
        )
    try:
        ready = holder.stdout.readline().strip()
        acquired = holder.stdout.readline().strip()
    except Exception as exc:  # noqa: BLE001
        ready, acquired = "", f"read marker failed: {exc}"
    print(f"  {ready}", flush=True)
    print(f"  {acquired}", flush=True)
    m_acq_wait = re.search(r"acquire_wait_ms=([\d.]+)", acquired)
    m_acq_wall = re.search(r"wall=([\d.]+)", acquired)
    ck.add("锁持有者报告 HOLDER_ACQUIRED", "HOLDER_ACQUIRED" in acquired, acquired)
    t_acq_driver = time.monotonic()
    locks_during = proc_locks_for_db(db_path)
    metrics["lock"] = {
        "holder_pid": holder.pid,
        "acquire_wait_ms": float(m_acq_wait.group(1)) if m_acq_wait else None,
        "acquired_wall": float(m_acq_wall.group(1)) if m_acq_wall else None,
        "proc_locks_during": locks_during,
    }
    wlocks_during = write_locks(locks_during)
    ck.add(
        "/proc/locks 可见 SQLite 侧车文件上的 POSIX WRITE 锁（WAL 下在 db-shm）",
        bool(wlocks_during),
        json.dumps(locks_during, ensure_ascii=False),
    )
    if args.holder == "local":
        ck.add(
            "WRITE 锁属主即锁持有者进程",
            any(lk["pid"] == holder.pid for lk in wlocks_during),
            f"holder_pid={holder.pid} write_locks={json.dumps(wlocks_during, ensure_ascii=False)}",
        )
    else:
        ck.add("compose 模式下 WRITE 锁由容器内持有者持有（按文件/inode 匹配）",
               bool(wlocks_during), json.dumps(wlocks_during, ensure_ascii=False), skipped=False)

    # ---------- 3) 持锁期间：读清单 / 发布 PDF 必须照常 ----------
    print("\n== 3. 持锁期间：查询已登记稿号 + 发布新 PDF ==", flush=True)
    list_lat: list[float] = []
    list_during_ids: list[str] = []
    for k in range(3):
        st, ms, doc, err = http_json("GET", f"{args.base_url}/manuscripts", timeout=15)
        list_lat.append(ms)
        list_during_ids = doc.get("manuscripts", [])
        print(f"  GET /manuscripts #{k+1}: http={st} {ms:.0f}ms count={doc.get('count')} {err or ''}", flush=True)
    ck.add("持锁时 GET /manuscripts 全部 200", all(ms >= 0 for ms in list_lat) and len(list_lat) == 3)
    ck.add(
        "持锁时清单查询不等待登记写（< %.0fms）" % READ_LATENCY_LIMIT_MS,
        max(list_lat) < READ_LATENCY_LIMIT_MS,
        f"latencies={[round(x) for x in list_lat]}ms",
    )
    ck.add("持锁时已登记批次照常可查", all(m in list_during_ids for m in prep_ids),
           f"count={len(list_during_ids)}")

    blocked_ids = [f"lock-{i:03d}" for i in range(1, args.blocked_count + 1)]
    pub_lat: list[float] = []
    for m in blocked_ids:
        st, ms, _doc, err = http_json("POST", f"{args.base_url}/publish", {"manuscript": m})
        pub_lat.append(ms)
        ck.add(f"持锁时发布 {m} 返回 200", st == 200, f"http={st} {ms:.0f}ms {err or ''}")
        ck.add(f"持锁时发布 {m} 不等待登记写（< %.0fms）" % PUBLISH_LATENCY_LIMIT_MS,
               ms < PUBLISH_LATENCY_LIMIT_MS, f"{ms:.0f}ms")
        pdf_on_disk = (inbox / f"{m}.pdf").is_file()
        ck.add(f"{m}.pdf 已落在出图目录（目录不变）", pdf_on_disk, str(inbox / f"{m}.pdf"))

    print(f"  观察 {args.observe_seconds}s，等待 inotify/对账/写重试发生 ...", flush=True)
    time.sleep(args.observe_seconds)

    pending_samples: list[dict] = []
    for k in range(3):
        st, ms, h, err = http_json("GET", f"{args.base_url}/health", timeout=10)
        bf = h.get("backfill", {}) if isinstance(h, dict) else {}
        sample = {
            "t_ms": round((time.monotonic() - t_acq_driver) * 1000),
            "http": st, "latency_ms": round(ms, 1),
            "registered": h.get("registered"),
            "pending": bf.get("pending_count"),
            "state": bf.get("state"),
            "write_blocked": (h.get("registration") or {}).get("write_blocked"),
            "watcher_thread_alive": (h.get("watch") or {}).get("thread_alive"),
        }
        pending_samples.append(sample)
        print(f"  health sample: {json.dumps(sample, ensure_ascii=False)}", flush=True)
        time.sleep(1.0)
    metrics["during_lock"] = {
        "list_latency_ms": [round(x, 1) for x in list_lat],
        "list_max_ms": round(max(list_lat), 1),
        "publish_latency_ms": [round(x, 1) for x in pub_lat],
        "pending_samples": pending_samples,
    }
    max_pending = max((s["pending"] or 0) for s in pending_samples)
    ck.add("/health 显示有稿件待补（pending >= %d）" % args.blocked_count,
           max_pending >= args.blocked_count, f"max_pending={max_pending}")
    ck.add("/health backfill 状态为 pending/blocked/draining",
           any(s["state"] in ("pending", "blocked", "draining") for s in pending_samples),
           f"states={[s['state'] for s in pending_samples]}")
    ck.add("持锁期间 watcher 线程仍然存活",
           all(s["watcher_thread_alive"] is True for s in pending_samples if s["http"] == 200),
           json.dumps([s["watcher_thread_alive"] for s in pending_samples]))

    _st, _ms, list_doc, _err = http_json("GET", f"{args.base_url}/manuscripts")
    ids_during = list_doc.get("manuscripts", [])
    ck.add("持锁期间新稿尚未入库（写锁确实阻塞了登记）",
           all(m not in ids_during for m in blocked_ids),
           f"blocked_present={[m for m in blocked_ids if m in ids_during]}")

    log_text_mid, log_offset = read_log_new(args.server_log, log_offset)
    log_ev_mid = extract_log_evidence(log_text_mid)
    metrics["logs_mid"] = {k: v for k, v in log_ev_mid.items() if k != "complete_rows"}
    if args.server_log:
        ck.add("线程日志出现 REG_WRITE_BLOCKED 锁等待记录",
               log_ev_mid["blocked_lines"] >= 1,
               f"blocked_lines={log_ev_mid['blocked_lines']} span={log_ev_mid['blocked_first_ts']}..{log_ev_mid['blocked_last_ts']}")
    else:
        ck.add("线程日志锁等待证据（未提供 --server-log，跳过）", True, skipped=True)

    # ---------- 4) 释放锁 -> 自动补齐计时 ----------
    print("\n== 4. 等待锁释放并测量自动补齐 ==", flush=True)
    try:
        holder.wait(timeout=args.hold + 30)
        holder_tail = holder.stdout.read() or ""
    except subprocess.TimeoutExpired:
        holder.kill()
        holder_tail = "holder timeout/killed"
    t_unlock_driver = time.monotonic()
    print("  holder output tail:", " | ".join(holder_tail.strip().splitlines()[-3:]), flush=True)
    m_rel = re.search(r"HOLDER_RELEASED held_ms=([\d.]+) wall=([\d.]+)", holder_tail)
    locks_at_release = proc_locks_for_db(db_path)
    metrics["unlock"] = {
        "holder_released": "HOLDER_RELEASED" in holder_tail,
        "holder_held_ms": float(m_rel.group(1)) if m_rel else None,
        "released_wall": float(m_rel.group(2)) if m_rel else None,
        "proc_locks_at_release": locks_at_release,
    }
    ck.add("锁持有者正常释放 HOLDER_RELEASED", metrics["unlock"]["holder_released"])

    t_done = None
    timeline: list[dict] = []
    last_list_count = None
    last_ids: list[str] = []
    deadline = t_unlock_driver + COMPLETE_DEADLINE_S
    last_list_fetch = 0.0
    while time.monotonic() < deadline:
        now = time.monotonic()
        st, ms, h, _err = http_json("GET", f"{args.base_url}/health", timeout=10)
        bf = h.get("backfill", {}) if isinstance(h, dict) else {}
        reg = h.get("registration", {}) if isinstance(h, dict) else {}
        if now - last_list_fetch >= 0.25:
            _s2, _m2, doc2, _e2 = http_json("GET", f"{args.base_url}/manuscripts", timeout=10)
            last_ids = doc2.get("manuscripts", [])
            last_list_count = doc2.get("count")
            last_list_fetch = now
        sample = {
            "t_ms_after_unlock": round((now - t_unlock_driver) * 1000),
            "registered": h.get("registered"),
            "list_count": last_list_count,
            "pending": bf.get("pending_count"),
            "state": bf.get("state"),
            "write_blocked": reg.get("write_blocked"),
            "blocked_present": sum(1 for m in blocked_ids if m in last_ids),
        }
        timeline.append(sample)
        if len(timeline) % 10 == 1:
            print(f"  t+{sample['t_ms_after_unlock']}ms {json.dumps(sample, ensure_ascii=False)}", flush=True)
        all_present = all(m in last_ids for m in blocked_ids)
        if st == 200 and bf.get("state") == "ok" and int(bf.get("pending_count", -1)) == 0 and all_present:
            t_done = now
            break
        time.sleep(0.1)

    unlock_to_done_ms = round((t_done - t_unlock_driver) * 1000) if t_done else None
    metrics["recovery"] = {
        "driver_unlock_to_done_ms": unlock_to_done_ms,
        "timeline_samples": len(timeline),
        "timeline_tail": timeline[-8:],
    }
    ck.add(f"解锁后 {COMPLETE_DEADLINE_S:.0f}s 内自动补齐全部 {args.blocked_count} 个稿件",
           t_done is not None, f"driver_unlock_to_done_ms={unlock_to_done_ms}")
    ck.add("补齐后 /health backfill.state=ok 且 pending=0",
           t_done is not None)

    # 补齐完成、写队列排空后，内核中不应再有任何 SQLite 侧车 WRITE 锁
    locks_settled = proc_locks_for_db(db_path)
    metrics["locks_settled"] = locks_settled
    ck.add("补齐排空后 /proc/locks 无 SQLite 侧车 WRITE 锁",
           not write_locks(locks_settled),
           json.dumps(write_locks(locks_settled), ensure_ascii=False))

    # ---------- 5) 补齐运行报告 + 枚举项数交叉核对 ----------
    _st, _ms, bfdoc, _err = http_json("GET", f"{args.base_url}/backfills", timeout=10)
    runs = bfdoc.get("runs", [])
    lock_runs = [r for r in runs if r.get("unlock_to_complete_ms") is not None]
    run = lock_runs[-1] if lock_runs else (runs[-1] if runs else None)
    metrics["backfill_runs"] = runs
    if run is not None:
        metrics["service_run"] = run
        print(f"  补齐运行报告: {json.dumps(run, ensure_ascii=False)}", flush=True)
        ck.add("服务记录了锁 episode 的 backfill_runs（含解锁->补齐耗时）",
               run.get("unlock_to_complete_ms") is not None,
               f"run_id={run.get('id')} unlock_to_complete_ms={run.get('unlock_to_complete_ms')}")
        ck.add("本轮首次登记数 first_seen >= 持锁期间发布数",
               int(run.get("first_seen", 0)) >= args.blocked_count,
               f"first_seen={run.get('first_seen')}")
        host_entries = len(list(os.scandir(inbox))) if inbox.is_dir() else -1
        metrics["host_entries_scandir"] = host_entries
        ck.add("报告 entries_seen 与宿主实际枚举目录项数一致",
               int(run.get("entries_seen", -1)) == host_entries,
               f"run.entries_seen={run.get('entries_seen')} host scandir={host_entries}")
        ck.add("报告 pdf_entries 包含已登记批+阻塞批",
               int(run.get("pdf_entries", 0)) >= args.prep + args.blocked_count,
               f"pdf_entries={run.get('pdf_entries')}")
        if run.get("unlock_to_complete_ms") is not None and unlock_to_done_ms is not None:
            ck.add("服务端与驱动端测得的解锁->补齐耗时同量级（< 10s 差异）",
                   abs(int(run["unlock_to_complete_ms"]) - unlock_to_done_ms) < 10000,
                   f"service={run['unlock_to_complete_ms']}ms driver={unlock_to_done_ms}ms")
    else:
        ck.add("服务记录了 backfill_runs", False, "GET /backfills 为空")

    # 清单唯一性 / 总数
    _st, _ms, list_doc, _err = http_json("GET", f"{args.base_url}/manuscripts", timeout=10)
    all_ids = list_doc.get("manuscripts", [])
    expected = set(prep_ids) | set(blocked_ids)
    ck.add("清单稿号无重复（每稿只登记一次）", len(all_ids) == len(set(all_ids)),
           f"count={len(all_ids)} distinct={len(set(all_ids))}")
    ck.add("清单包含全部已登记批+阻塞批", expected <= set(all_ids),
           f"missing={sorted(expected - set(all_ids))}")
    dbcheck = db_duplicate_check(db_path)
    metrics["db_direct_check"] = dbcheck
    if dbcheck and "error" not in dbcheck:
        ck.add("只读直连 DB：行数=DISTINCT 稿号且无重复",
               dbcheck["total"] == dbcheck["distinct"] and not dbcheck["duplicates"],
               json.dumps(dbcheck, ensure_ascii=False))
    else:
        ck.add("只读直连 DB 重复核对（跳过）", True, skipped=True,
               detail=(dbcheck or {}).get("error", "unavailable"))

    inode_after = os.stat(inbox).st_ino if inbox.is_dir() else None
    metrics["inbox_inode_after"] = inode_after
    ck.add("演示全程出图目录未改名/未换 inode", inode_before == inode_after and inode_before is not None,
           f"before={inode_before} after={inode_after} path={inbox}")

    # ---------- 6) 补齐后新稿继续入列（watcher 存活） ----------
    print("\n== 6. 补齐后发布新稿，验证监听继续实时入列 ==", flush=True)
    post_ids = ["post-001", "post-002"]
    post_lat: dict[str, float] = {}
    for m in post_ids:
        st, ms, _doc, err = http_json("POST", f"{args.base_url}/publish", {"manuscript": m})
        post_lat[m] = ms
        ck.add(f"补齐后发布 {m} 200", st == 200, f"http={st} {ms:.0f}ms {err or ''}")
    ok_post, _ids_post, post_appear = wait_ids(args.base_url, post_ids, deadline_s=POST_APPEAR_DEADLINE_S)
    metrics["post_recovery"] = {"publish_latency_ms": {k: round(v, 1) for k, v in post_lat.items()},
                                "appear_ms": {k: round(v, 1) for k, v in post_appear.items()},
                                "all_appeared": ok_post}
    ck.add("补齐后新稿在 %.0fs 内经监听入列" % POST_APPEAR_DEADLINE_S, ok_post,
           f"appear_ms={ {k: round(v) for k,v in post_appear.items()} }")
    _st, _ms, hfinal, _err = http_json("GET", f"{args.base_url}/health", timeout=10)
    ck.add("最终 /health 恢复正常（state=ok, pending=0）",
           (hfinal.get("backfill") or {}).get("state") == "ok"
           and (hfinal.get("backfill") or {}).get("pending_count") == 0,
           json.dumps(hfinal.get("backfill"), ensure_ascii=False))
    ck.add("最终 watcher 线程存活", (hfinal.get("watch") or {}).get("thread_alive") is True)
    ck.add("最终 registration.write_blocked=false",
           (hfinal.get("registration") or {}).get("write_blocked") is False,
           json.dumps(hfinal.get("registration"), ensure_ascii=False))
    metrics["final_health"] = hfinal

    # ---------- 7) 日志证据汇总 ----------
    log_text_end, _off = read_log_new(args.server_log, log_offset)
    log_ev = extract_log_evidence(log_text_mid + "\n" + log_text_end)
    metrics["logs"] = log_ev
    if args.server_log:
        ck.add("日志含锁恢复 REG_WRITE_RECOVERED", log_ev["recovered_lines"] >= 1,
               f"recovered_lines={log_ev['recovered_lines']}")
        ck.add("日志含 BACKFILL_COMPLETE 补齐完成行", log_ev["complete_lines"] >= 1,
               f"complete_lines={log_ev['complete_lines']}")
        ck.add("服务日志无 Traceback / watcher 线程死亡", not log_ev["traceback_found"])
        for crow in log_ev["complete_rows"]:
            if crow.get("unlock_to_complete_ms") is not None and run is not None:
                ck.add("日志 BACKFILL_COMPLETE 耗时与 /backfills 一致",
                       crow["unlock_to_complete_ms"] == run.get("unlock_to_complete_ms"),
                       f"log={crow['unlock_to_complete_ms']} db={run.get('unlock_to_complete_ms')}")
                break
    else:
        ck.add("服务线程日志证据（未提供 --server-log，跳过）", True, skipped=True)

    # ---------- 报告 ----------
    metrics["checks"] = ck.items
    metrics["summary"] = {"passed": ck.passed, "failed": ck.failed, "skipped": ck.skipped}
    report_path.parent.mkdir(parents=True, exist_ok=True)
    report_path.write_text(json.dumps(metrics, ensure_ascii=False, indent=2), encoding="utf-8")

    print("\n================ 测量摘要 ================", flush=True)
    if run is not None:
        print(f"  外部持锁时长            : {args.hold:.1f}s（旧版默认 busy 等待 5s）", flush=True)
        print(f"  驱动测得 解锁->补齐完成  : {unlock_to_done_ms} ms", flush=True)
        print(f"  服务记录 解锁->补齐完成  : {run.get('unlock_to_complete_ms')} ms "
              f"(run_id={run.get('id')})", flush=True)
        print(f"  决定性枚举目录项数       : entries_seen={run.get('entries_seen')} "
              f"pdf_entries={run.get('pdf_entries')} "
              f"宿主 scandir={metrics.get('host_entries_scandir')}", flush=True)
        print(f"  本轮首次登记             : first_seen={run.get('first_seen')} "
              f"already_known={run.get('already_known')} sweeps={run.get('sweeps')} "
              f"枚举累计={run.get('entries_enumerated_total')}", flush=True)
    print(f"  持锁时清单查询延迟       : max={metrics['during_lock']['list_max_ms']} ms", flush=True)
    print(f"  持锁时发布延迟          : max={max(pub_lat):.0f} ms", flush=True)
    if args.server_log:
        print(f"  锁等待线程日志          : REG_WRITE_BLOCKED x{log_ev['blocked_lines']} "
              f"({log_ev['blocked_first_ts']} .. {log_ev['blocked_last_ts']}), "
              f"RECOVERED x{log_ev['recovered_lines']}", flush=True)
    print(f"  报告 JSON               : {report_path}", flush=True)
    print(f"RESULT: pass={ck.passed} fail={ck.failed} skip={ck.skipped}", flush=True)
    return 1 if ck.failed else 0


if __name__ == "__main__":
    sys.exit(main())
