"""校样收件服务（FastAPI）。

职责：
- 本地收件：监听出图目录，完稿 PDF 落盘即按唯一稿号登记；
- 出图端：按稿号发布完稿 PDF；
- 待校清单：查询已登记稿号（SQLite 持久化，重启不丢）；
- 恢复端：目录改名换 inode 后，在*原进程内*把 inotify 改挂新目录并补收漏单，
  新目录未建好时返回 409，可重试。
"""
from __future__ import annotations

import os
import threading
from contextlib import asynccontextmanager

from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, Field

from .backfill import BackfillManager
from .logutil import get_logger
from .naming import MANUSCRIPT_RE, manuscript_from_filename
from .pdfkit_lite import build_pdf
from .registry import Registry
from .watcher import InotifyWatcher

logger = get_logger("main")

INBOX_DIR = os.path.abspath(os.environ.get("INBOX_DIR", "/data/inbox"))
DB_PATH = os.path.abspath(os.environ.get("DB_PATH", "/data/registry.db"))

_recovery_lock = threading.Lock()


class PublishRequest(BaseModel):
    manuscript: str = Field(..., description="唯一稿号")
    title: str = Field(default="Final Manuscript")


class RecoveryResponse(BaseModel):
    ok: bool
    new_dir: str
    new_dir_inode: int
    entries_seen: int = Field(..., description="实际枚举到的目录项数")
    pdf_entries: int
    first_seen: int = Field(..., description="靠补收首次登记的件数")
    already_known: int
    recovery_run_id: int
    note: str


registry: Registry | None = None
watcher: InotifyWatcher | None = None
backfill: BackfillManager | None = None


def _on_file(full_path: str, name: str, inode: int | None, source: str):
    """watcher 回调：落盘 PDF -> 异步投递登记，立即返回 Ticket。

    登记写在独立写线程按队列执行并在锁冲突时重试；本回调（运行在
    inotify 线程）绝不等待 SQLite 写锁，因此外部长期持锁既不会卡住
    事件循环，也不会再因异常杀死监听线程。
    """
    manuscript = manuscript_from_filename(name)
    if manuscript is None or registry is None:
        return None
    try:
        return registry.submit_register(
            manuscript=manuscript,
            source=source,
            file_path=full_path,
            inode=inode,
        )
    except Exception:
        logger.exception("ON_FILE_SUBMIT_ERROR name=%s", name)
        return None


@asynccontextmanager
async def lifespan(app: FastAPI):
    global registry, watcher, backfill
    os.makedirs(os.path.dirname(DB_PATH), exist_ok=True)
    os.makedirs(INBOX_DIR, exist_ok=True)
    registry = Registry(DB_PATH)
    watcher = InotifyWatcher(INBOX_DIR, _on_file)
    # 换目录 detached 期间对账暂停，把补收报告口径留给显式 POST /recover；
    # 锁竞争场景目录不变，detached 恒为 False，自动补齐正常工作。
    backfill = BackfillManager(
        INBOX_DIR, registry,
        detached_provider=lambda: watcher.status().detached,
    )
    # 启动先全量扫描，把目录里已有的 PDF 补登记（重启场景：原有登记去重）。
    # register() 同步等待写线程结果；启动时无外部锁，毫秒级完成。
    names, _ = watcher.enumerate_dir()
    for idx, name in enumerate(names):
        manuscript = manuscript_from_filename(name)
        if manuscript is None:
            continue
        full = os.path.join(INBOX_DIR, name)
        try:
            ino = os.stat(full).st_ino
        except OSError:
            ino = None
        registry.register(
            manuscript=manuscript,
            source="startup_scan",
            reg_index=idx,
            file_path=full,
            inode=ino,
        )
    watcher.start()
    backfill.start()
    logger.info("SERVICE_READY inbox=%s db=%s", INBOX_DIR, DB_PATH)
    yield
    if backfill is not None:
        backfill.stop()
    watcher.stop()
    registry.close()


app = FastAPI(title="proof-inbox", version="1.0.0", lifespan=lifespan)


# ---------------- 出图端 ----------------
@app.post("/publish")
def publish(req: PublishRequest):
    """按唯一稿号发布完稿 PDF 到当前出图目录。"""
    if not MANUSCRIPT_RE.match(req.manuscript):
        raise HTTPException(400, "invalid manuscript id")
    if not os.path.isdir(INBOX_DIR):
        # 目录已改名、新目录尚未建好：无法出图
        raise HTTPException(
            503,
            f"inbox directory unavailable (renamed, new one not ready): {INBOX_DIR}",
        )
    fname = f"{req.manuscript}.pdf"
    full = os.path.join(INBOX_DIR, fname)
    if os.path.exists(full):
        raise HTTPException(409, f"already published: {req.manuscript}")
    data = build_pdf(req.manuscript, req.title)
    # 原子发布：先写临时文件再 rename，监听端只在 close_write/moved_to 后处理
    tmp = os.path.join(INBOX_DIR, f".{fname}.tmp-{os.getpid()}")
    with open(tmp, "wb") as fh:
        fh.write(data)
        fh.flush()
        os.fsync(fh.fileno())
    os.rename(tmp, full)
    return {"ok": True, "manuscript": req.manuscript, "path": full, "bytes": len(data)}


# ---------------- 待校清单 ----------------
@app.get("/manuscripts")
def list_manuscripts():
    """列出待校稿号（按首次登记顺序）。"""
    rows = registry.list_pending()
    return {
        "count": len(rows),
        "manuscripts": [r["manuscript"] for r in rows],
        "items": rows,
    }


@app.get("/manuscripts/{manuscript}")
def get_manuscript(manuscript: str):
    row = registry.get(manuscript)
    if row is None:
        raise HTTPException(404, f"not registered: {manuscript}")
    return row


# ---------------- 恢复端 ----------------
@app.post("/recover", response_model=RecoveryResponse)
def recover():
    """原进程内恢复收件：改挂新目录 inode 并补收漏单。

    新目录还没建好时返回 409，建好后重试即可。恢复结果以
    “补收首次登记件数 first_seen”和“实际枚举目录项数 entries_seen”为准。
    """
    if not _recovery_lock.acquire(blocking=False):
        raise HTTPException(409, "another recovery is in progress")
    try:
        if not os.path.isdir(INBOX_DIR):
            raise HTTPException(
                409,
                f"new inbox directory not ready yet: {INBOX_DIR}; "
                "create it and retry this request",
            )
        try:
            report = watcher.reattach()
        except FileNotFoundError as exc:
            raise HTTPException(409, str(exc)) from exc

        run_id = registry.record_recovery(
            new_dir=INBOX_DIR,
            entries_seen=report["entries_seen"],
            pdf_entries=report["pdf_entries"],
            first_seen=report["first_seen"],
            already_known=report["pdf_entries"] - report["first_seen"],
        )
        return RecoveryResponse(
            ok=True,
            new_dir=INBOX_DIR,
            new_dir_inode=os.stat(INBOX_DIR).st_ino,
            entries_seen=report["entries_seen"],
            pdf_entries=report["pdf_entries"],
            first_seen=report["first_seen"],
            already_known=report["pdf_entries"] - report["first_seen"],
            recovery_run_id=run_id,
            note="recovery completed in-place; watch reattached to new inode",
        )
    finally:
        _recovery_lock.release()


@app.get("/recoveries")
def list_recoveries():
    return {"count": len(registry.list_recoveries()), "runs": registry.list_recoveries()}


# ---------------- 锁阻塞后的自动补齐 ----------------
@app.get("/backfills")
def list_backfills():
    """历次“目录对账补齐”运行报告（含锁竞争 episode 的解锁->补齐耗时与枚举项数）。"""
    runs = registry.list_backfills()
    return {"count": len(runs), "runs": runs}


@app.post("/backfill")
def trigger_backfill():
    """手动触发一次目录对账补齐（自动循环与锁解除回调也会触发；通常无需调用）。"""
    if backfill is None:
        raise HTTPException(503, "backfill manager not ready")
    snap = backfill.reconcile(trigger="api")
    return {"ok": True, "backfill": snap}


# ---------------- 诊断 ----------------
@app.get("/health")
def health():
    st = watcher.status()
    path_exists = os.path.exists(INBOX_DIR)
    path_inode = os.stat(INBOX_DIR).st_ino if path_exists else None
    registered = len(registry.list_pending())
    bf = backfill.status() if backfill is not None else {}
    lock_stats = registry.lock_stats()
    pending_count = int(bf.get("pending_count", 0))
    # 有 PDF 已在目录但尚未入库 = 有待补稿件（无论当前是写阻塞还是正在排空）
    backfill_pending = pending_count > 0
    return {
        "ok": True,
        "inbox_path": INBOX_DIR,
        "path_exists": path_exists,
        "path_inode_now": path_inode,
        "inbox_dir_unchanged": True,
        "watch": {
            "watch_fd": st.watch_fd,
            "bound_dir_inode": st.dir_inode,
            "detached": st.detached,
            "reason": st.reason,
            "thread_alive": st.thread_alive,
        },
        "inode_mismatch": (
            path_inode is not None
            and st.dir_inode is not None
            and path_inode != st.dir_inode
        ),
        "registered": registered,
        "backfill_pending": backfill_pending,
        "pending_backfill": pending_count,
        "backfill": bf,
        "registration": lock_stats,
        "strace_hint": (
            "strace -f -e trace=fcntl,fcntl64,flock,clock_nanosleep -p <pid>   "
            "# 核对 SQLite 写锁等待；或看 proofinbox.* 线程日志 REG_WRITE_BLOCKED"
        ),
    }
