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
import re
import threading
from contextlib import asynccontextmanager

from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, Field

from .pdfkit_lite import build_pdf
from .registry import Registry
from .watcher import InotifyWatcher

INBOX_DIR = os.path.abspath(os.environ.get("INBOX_DIR", "/data/inbox"))
DB_PATH = os.path.abspath(os.environ.get("DB_PATH", "/data/registry.db"))
# 稿号规则：字母/数字/下划线/中划线，1-64 位；文件名固定为 <稿号>.pdf
MANUSCRIPT_RE = re.compile(r"^[A-Za-z0-9_-]{1,64}$")

_recovery_lock = threading.Lock()


def manuscript_from_filename(name: str) -> str | None:
    if not name.lower().endswith(".pdf"):
        return None
    stem = name[:-4]
    return stem if MANUSCRIPT_RE.match(stem) else None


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


def _on_file(full_path: str, name: str, inode: int | None, source: str) -> bool:
    """watcher 回调：落盘 PDF -> 按稿号登记，返回是否首次登记。"""
    manuscript = manuscript_from_filename(name)
    if manuscript is None:
        return False
    return registry.register(
        manuscript=manuscript,
        source=source,
        file_path=full_path,
        inode=inode,
    )


@asynccontextmanager
async def lifespan(app: FastAPI):
    global registry, watcher
    os.makedirs(os.path.dirname(DB_PATH), exist_ok=True)
    os.makedirs(INBOX_DIR, exist_ok=True)
    registry = Registry(DB_PATH)
    watcher = InotifyWatcher(INBOX_DIR, _on_file)
    # 启动先全量扫描，把目录里已有的 PDF 补登记（重启场景：原有登记去重）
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
        if registry.register(
            manuscript=manuscript,
            source="startup_scan",
            reg_index=idx,
            file_path=full,
            inode=ino,
        ):
            pass
    watcher.start()
    yield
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


# ---------------- 诊断 ----------------
@app.get("/health")
def health():
    st = watcher.status()
    path_exists = os.path.exists(INBOX_DIR)
    path_inode = os.stat(INBOX_DIR).st_ino if path_exists else None
    return {
        "ok": True,
        "inbox_path": INBOX_DIR,
        "path_exists": path_exists,
        "path_inode_now": path_inode,
        "watch": {
            "watch_fd": st.watch_fd,
            "bound_dir_inode": st.dir_inode,
            "detached": st.detached,
            "reason": st.reason,
        },
        "inode_mismatch": (
            path_inode is not None
            and st.dir_inode is not None
            and path_inode != st.dir_inode
        ),
        "registered": len(registry.list_pending()),
        "strace_hint": (
            "strace -f -e trace=inotify_add_watch,inotify_rm_watch,fstatat,newfstatat "
            "-p <pid>   # 观察 watch 绑定的目录 inode"
        ),
    }
