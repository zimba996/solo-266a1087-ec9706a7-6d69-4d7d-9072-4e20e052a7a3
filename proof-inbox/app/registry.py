"""持久化登记：每条稿号只登记一次，进程重启后原有登记继续可查。

锁竞争场景的并发模型（修复“外部维护连接长期持有 BEGIN IMMEDIATE”）：

- 数据库启用 **WAL**：读连接与写连接分离，读者不会被写锁（包括外部
  独立连接持有的 ``BEGIN IMMEDIATE``）阻塞，``GET /manuscripts``、
  ``GET /health`` 始终毫秒级返回；
- 所有写操作（登记、恢复/补齐运行记录）都投递到**单写线程 + 队列**，
  调用方（inotify 线程、周期扫描、FastAPI 请求线程）只入队，绝不直接
  等待 SQLite 写锁；
- 写线程遇到 ``database is locked`` / ``busy`` 时记录锁等待、退避后
  重试该任务；外部锁释放后队列自动排空，并通过 ``on_lock_released``
  回调通知补齐管理器立即枚举目录；
- ``registrations.manuscript`` 的 UNIQUE 约束是最终去重防线：inotify
  事件、周期扫描、锁后补齐可能重复投递同一稿号，只有第一次 INSERT
  生效，因此每个稿号永远只登记一次。
"""
from __future__ import annotations

import queue
import sqlite3
import threading
import time
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Callable, Optional

from .logutil import get_logger

logger = get_logger("registry")

SCHEMA = """
CREATE TABLE IF NOT EXISTS registrations (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    manuscript  TEXT NOT NULL UNIQUE,
    source      TEXT NOT NULL,            -- startup_scan | inotify | scan | recovery_scan | backfill_scan
    reg_index   INTEGER NOT NULL,         -- 扫描时的枚举序号（0 表示事件触发，无序号）
    file_path   TEXT NOT NULL,
    inode       INTEGER,
    created_at  TEXT NOT NULL DEFAULT (datetime('now')),
    detail      TEXT NOT NULL DEFAULT ''
);
CREATE TABLE IF NOT EXISTS recovery_runs (
    id             INTEGER PRIMARY KEY AUTOINCREMENT,
    ran_at         TEXT NOT NULL DEFAULT (datetime('now')),
    new_dir        TEXT NOT NULL,
    entries_seen   INTEGER NOT NULL,      -- 实际枚举到的目录项数
    pdf_entries    INTEGER NOT NULL,
    first_seen     INTEGER NOT NULL,      -- 靠补收首次登记的件数
    already_known  INTEGER NOT NULL,
    note           TEXT NOT NULL DEFAULT ''
);
CREATE TABLE IF NOT EXISTS backfill_runs (
    id                        INTEGER PRIMARY KEY AUTOINCREMENT,
    started_at                TEXT NOT NULL DEFAULT (datetime('now')),  -- 本轮待补首次发现
    completed_at              TEXT NOT NULL DEFAULT (datetime('now')),   -- 全部补齐确认
    unlock_at                 TEXT,                                      -- 检测到写锁解除（UTC ISO）
    unlock_to_complete_ms     INTEGER,                                   -- 解锁 -> 补齐完成耗时
    episode_elapsed_ms        INTEGER,                                   -- 首次发现待补 -> 完成
    entries_seen              INTEGER NOT NULL,                          -- 决定性枚举实际目录项数
    pdf_entries               INTEGER NOT NULL,
    pending_at_unlock         INTEGER NOT NULL DEFAULT 0,
    first_seen                INTEGER NOT NULL,                          -- 本轮首次登记稿号数
    already_known             INTEGER NOT NULL DEFAULT 0,
    sweeps                    INTEGER NOT NULL DEFAULT 1,               -- 本轮枚举次数
    entries_enumerated_total  INTEGER NOT NULL DEFAULT 0,               -- 本轮各次枚举目录项累计
    trigger                   TEXT NOT NULL DEFAULT 'periodic',
    note                      TEXT NOT NULL DEFAULT ''
);
"""

# 写线程每次锁等待在 SQLite 内部最多重试的时长；超时后我们自己退避重投。
WRITER_BUSY_TIMEOUT_MS = 500
READER_BUSY_TIMEOUT_MS = 2000
# 写线程遇到 BUSY 后的退避区间（秒）
RETRY_BACKOFF_MIN = 0.1
RETRY_BACKOFF_MAX = 1.0
# 锁等待日志的节流间隔（秒），避免几十个重试任务刷爆日志
BLOCK_LOG_THROTTLE_S = 1.0


def _utc_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"


class Ticket:
    """一次写操作的异步结果凭据。

    ``value`` 含义随任务类型而定：register 为 ``True``=首次插入 /
    ``False``=唯一约束冲突（已登记）；记录类任务为新行 id。
    """

    __slots__ = ("_event", "value", "error", "done_at")

    def __init__(self) -> None:
        self._event = threading.Event()
        self.value: object = None
        self.error: Optional[str] = None
        self.done_at: Optional[float] = None

    def wait(self, timeout: Optional[float] = None) -> object:
        self._event.wait(timeout)
        return self.value

    def resolve(self, value: object = None, error: Optional[str] = None) -> None:
        self.value = value
        self.error = error
        self.done_at = time.monotonic()
        self._event.set()


@dataclass
class _WriteTask:
    kind: str  # register | recovery | backfill
    sql: str
    params: tuple
    ticket: Ticket
    attempts: int = 0
    enqueued_mono: float = field(default_factory=time.monotonic)


class Registry:
    """SQLite 登记库：WAL + 读写分离 + 单写线程串行化所有写。"""

    def __init__(self, db_path: str, on_lock_released: Optional[Callable[[], None]] = None):
        self.db_path = db_path
        self._read_lock = threading.Lock()
        self._state_lock = threading.Lock()

        # ---- 写连接：只在 writer 线程中使用 ----
        self._wconn = sqlite3.connect(db_path, check_same_thread=False, timeout=5.0)
        self._wconn.row_factory = sqlite3.Row
        try:
            mode = self._wconn.execute("PRAGMA journal_mode=WAL").fetchone()
            logger.info("SQLITE_JOURNAL_MODE mode=%s db=%s", mode[0] if mode else "?", db_path)
        except sqlite3.DatabaseError as exc:  # 某些文件系统不支持 WAL，退回默认日志
            logger.warning("SQLITE_WAL_UNAVAILABLE err=%s (fallback to default journal)", exc)
        self._wconn.execute("PRAGMA synchronous=NORMAL")
        self._wconn.execute(f"PRAGMA busy_timeout={WRITER_BUSY_TIMEOUT_MS}")
        self._wconn.executescript(SCHEMA)
        self._wconn.commit()

        # ---- 读连接：FastAPI 工作线程并发只读，WAL 下不被写锁阻塞 ----
        self._rconn = sqlite3.connect(db_path, check_same_thread=False, timeout=5.0)
        self._rconn.row_factory = sqlite3.Row
        self._rconn.execute(f"PRAGMA busy_timeout={READER_BUSY_TIMEOUT_MS}")

        # ---- 写队列 / 写线程 ----
        self._q: "queue.Queue[Optional[_WriteTask]]" = queue.Queue()
        self._writer_stop = threading.Event()
        self._writer_thread = threading.Thread(
            target=self._writer_loop, name="registry-writer", daemon=True
        )

        # ---- 锁竞争可观测状态 ----
        self._write_blocked = False
        self.busy_attempts_total = 0
        self.block_episodes = 0
        self.last_blocked_mono: Optional[float] = None
        self.last_blocked_wall: Optional[str] = None
        self.last_unblocked_mono: Optional[float] = None
        self.last_unblocked_wall: Optional[str] = None
        self._last_block_log_mono = 0.0
        self.on_lock_released = on_lock_released

        self._writer_thread.start()
        logger.info("REGISTRY_READY db=%s writer_thread=%s", db_path, self._writer_thread.name)

    # ================= 写路径（异步） =================
    def submit_register(
        self,
        manuscript: str,
        source: str,
        file_path: str,
        inode: Optional[int],
        reg_index: int = 0,
        detail: str = "",
    ) -> Ticket:
        """投递一条登记写任务，立即返回 Ticket，绝不阻塞调用方等锁。"""
        ticket = Ticket()
        sql = (
            "INSERT INTO registrations"
            " (manuscript, source, reg_index, file_path, inode, detail)"
            " VALUES (?, ?, ?, ?, ?, ?)"
        )
        self._q.put(
            _WriteTask(
                kind="register",
                sql=sql,
                params=(manuscript, source, reg_index, file_path, inode, detail),
                ticket=ticket,
            )
        )
        return ticket

    def register(
        self,
        manuscript: str,
        source: str,
        file_path: str,
        inode: Optional[int],
        reg_index: int = 0,
        detail: str = "",
        wait_timeout: Optional[float] = 60.0,
    ) -> bool:
        """同步登记（启动扫描 / 恢复补收需要当场知道首次结果时使用）。

        底层仍由写线程执行；``wait_timeout`` 内未完成（极端长锁）时返回
        False，周期性补齐会保证最终一致与唯一去重。
        """
        ticket = self.submit_register(
            manuscript, source, file_path, inode, reg_index, detail
        )
        value = ticket.wait(wait_timeout)
        if ticket.error is not None:
            logger.error("REGISTRY_REGISTER_ERROR manuscript=%s err=%s", manuscript, ticket.error)
            return False
        return bool(value)

    def _submit_record(self, kind: str, sql: str, params: tuple) -> int:
        ticket = Ticket()
        self._q.put(_WriteTask(kind=kind, sql=sql, params=params, ticket=ticket))
        value = ticket.wait(60.0)
        if ticket.error is not None:
            raise RuntimeError(f"{kind} write failed: {ticket.error}") from None
        return int(value)  # type: ignore[arg-type]

    def record_recovery(
        self,
        new_dir: str,
        entries_seen: int,
        pdf_entries: int,
        first_seen: int,
        already_known: int,
        note: str = "",
    ) -> int:
        return self._submit_record(
            "recovery",
            "INSERT INTO recovery_runs"
            " (new_dir, entries_seen, pdf_entries, first_seen, already_known, note)"
            " VALUES (?, ?, ?, ?, ?, ?)",
            (new_dir, entries_seen, pdf_entries, first_seen, already_known, note),
        )

    def record_backfill(
        self,
        *,
        started_at: str,
        completed_at: str,
        unlock_at: Optional[str],
        unlock_to_complete_ms: Optional[int],
        episode_elapsed_ms: int,
        entries_seen: int,
        pdf_entries: int,
        pending_at_unlock: int,
        first_seen: int,
        already_known: int,
        sweeps: int,
        entries_enumerated_total: int,
        trigger: str,
        note: str = "",
    ) -> int:
        return self._submit_record(
            "backfill",
            "INSERT INTO backfill_runs"
            " (started_at, completed_at, unlock_at, unlock_to_complete_ms,"
            "  episode_elapsed_ms, entries_seen, pdf_entries, pending_at_unlock,"
            "  first_seen, already_known, sweeps, entries_enumerated_total, trigger, note)"
            " VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (
                started_at,
                completed_at,
                unlock_at,
                unlock_to_complete_ms,
                episode_elapsed_ms,
                entries_seen,
                pdf_entries,
                pending_at_unlock,
                first_seen,
                already_known,
                sweeps,
                entries_enumerated_total,
                trigger,
                note,
            ),
        )

    # ================= 读路径（只读连接，不与写锁争用） =================
    def _query_all(self, sql: str, params: tuple = ()) -> list[dict]:
        with self._read_lock:
            rows = self._rconn.execute(sql, params).fetchall()
            return [dict(r) for r in rows]

    def _query_one(self, sql: str, params: tuple = ()) -> Optional[dict]:
        with self._read_lock:
            row = self._rconn.execute(sql, params).fetchone()
            return dict(row) if row else None

    def list_pending(self) -> list[dict]:
        """待校清单：按登记顺序列出所有稿号。"""
        return self._query_all(
            "SELECT manuscript, source, reg_index, file_path, inode, created_at, detail"
            " FROM registrations ORDER BY id"
        )

    def get(self, manuscript: str) -> Optional[dict]:
        return self._query_one(
            "SELECT manuscript, source, reg_index, file_path, inode, created_at, detail"
            " FROM registrations WHERE manuscript = ?",
            (manuscript,),
        )

    def is_known(self, manuscript: str) -> bool:
        return self._query_one(
            "SELECT 1 AS x FROM registrations WHERE manuscript = ?", (manuscript,)
        ) is not None

    def known_manuscripts(self) -> set[str]:
        return {r["manuscript"] for r in self._query_all("SELECT manuscript FROM registrations")}

    def list_recoveries(self) -> list[dict]:
        return self._query_all("SELECT * FROM recovery_runs ORDER BY id")

    def list_backfills(self) -> list[dict]:
        return self._query_all("SELECT * FROM backfill_runs ORDER BY id")

    def get_backfill(self, run_id: int) -> Optional[dict]:
        return self._query_one("SELECT * FROM backfill_runs WHERE id = ?", (run_id,))

    # ================= 锁状态快照（/health 用） =================
    def lock_stats(self) -> dict:
        with self._state_lock:
            return {
                "journal_mode": "wal",
                "write_blocked": self._write_blocked,
                "queue_depth": self._q.qsize(),
                "writer_thread_alive": self._writer_thread.is_alive(),
                "busy_attempts_total": self.busy_attempts_total,
                "block_episodes": self.block_episodes,
                "last_blocked_at": self.last_blocked_wall,
                "last_unblocked_at": self.last_unblocked_wall,
                "writer_busy_timeout_ms": WRITER_BUSY_TIMEOUT_MS,
            }

    # ================= 写线程 =================
    def _writer_loop(self) -> None:
        while True:
            task = self._q.get()
            if task is None:
                logger.info("REGISTRY_WRITER_STOP")
                return
            try:
                self._run_task(task)
            except Exception:  # 写线程绝不能因单任务异常退出
                logger.exception("REGISTRY_WRITER_TASK_CRASH kind=%s", task.kind)
                task.ticket.resolve(error="writer task crashed (see server log)")

    def _run_task(self, task: _WriteTask) -> None:
        task.attempts += 1
        try:
            cur = self._wconn.execute(task.sql, task.params)
            self._wconn.commit()
        except sqlite3.IntegrityError as exc:
            # 唯一约束冲突 = 该稿已登记（事件/扫描/补齐重复投递），幂等成功
            self._wconn.rollback()
            if task.kind == "register":
                task.ticket.resolve(value=False)
                logger.debug(
                    "REG_DUPLICATE manuscript=%s attempt=%d", task.params[0], task.attempts
                )
            else:
                task.ticket.resolve(error=f"integrity error: {exc}")
            self._note_write_success()
            return
        except sqlite3.OperationalError as exc:
            msg = str(exc).lower()
            if "locked" in msg or "busy" in msg:
                self._handle_busy(task, exc)
                return
            self._wconn.rollback()
            logger.error("REG_WRITE_FAILED kind=%s err=%s", task.kind, exc)
            task.ticket.resolve(error=str(exc))
            return

        if task.kind == "register":
            task.ticket.resolve(value=True)
            logger.debug(
                "REG_REGISTERED manuscript=%s source=%s attempt=%d",
                task.params[0], task.params[1], task.attempts,
            )
        else:
            task.ticket.resolve(value=int(cur.lastrowid))
        self._note_write_success()

    def _handle_busy(self, task: _WriteTask, exc: sqlite3.OperationalError) -> None:
        """外部连接持有写锁：记录状态、节流打日志、退避后把任务重投队尾。"""
        self._wconn.rollback()
        now = time.monotonic()
        with self._state_lock:
            was_blocked = self._write_blocked
            self._write_blocked = True
            self.busy_attempts_total += 1
            self.last_blocked_mono = now
            self.last_blocked_wall = _utc_iso()
            throttled = now - self._last_block_log_mono >= BLOCK_LOG_THROTTLE_S
            if throttled:
                self._last_block_log_mono = now
                attempts_total = self.busy_attempts_total
                qdepth = self._q.qsize()
        if not was_blocked:
            self.block_episodes += 1
            logger.warning(
                "REG_WRITE_BLOCKED_START kind=%s manuscript=%s err=%s "
                "(external BEGIN IMMEDIATE hold? writer will retry)",
                task.kind, task.params[0] if task.params else "?", exc,
            )
        if throttled:
            logger.warning(
                "REG_WRITE_BLOCKED kind=%s attempt=%d task_attempt=%d "
                "busy_attempts_total=%d queue_depth=%d err=%s",
                task.kind, self.busy_attempts_total, task.attempts,
                attempts_total, qdepth, exc,
            )
        # 退避后重投；任务永不丢弃——目录补齐循环也会周期性兜底重投。
        backoff = min(
            RETRY_BACKOFF_MIN * (2 ** min(task.attempts - 1, 4)),
            RETRY_BACKOFF_MAX,
        )
        time.sleep(backoff)
        self._q.put(task)

    def _note_write_success(self) -> None:
        """一次成功提交后，若此前处于锁阻塞，宣告锁已解除并触发补齐。"""
        with self._state_lock:
            was_blocked = self._write_blocked
            self._write_blocked = False
            if was_blocked:
                self.last_unblocked_mono = time.monotonic()
                self.last_unblocked_wall = _utc_iso()
                attempts = self.busy_attempts_total
                episodes = self.block_episodes
        if was_blocked:
            logger.warning(
                "REG_WRITE_RECOVERED block_episodes=%d busy_attempts_total=%d "
                "lock released; writer queue draining",
                episodes, attempts,
            )
            cb = self.on_lock_released
            if cb is not None:
                try:
                    cb()
                except Exception:
                    logger.exception("ON_LOCK_RELEASED_CALLBACK_ERROR")

    def close(self) -> None:
        self._q.put(None)
        self._writer_thread.join(timeout=5.0)
        try:
            self._rconn.close()
        except sqlite3.Error:
            pass
        try:
            self._wconn.close()
        except sqlite3.Error:
            pass
        logger.info("REGISTRY_CLOSED")
