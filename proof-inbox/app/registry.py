"""持久化登记：每条稿号只登记一次，进程重启后原有登记继续可查。"""
from __future__ import annotations

import sqlite3
import threading
from typing import Iterable, Optional

SCHEMA = """
CREATE TABLE IF NOT EXISTS registrations (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    manuscript  TEXT NOT NULL UNIQUE,
    source      TEXT NOT NULL,            -- scan | inotify | recovery_scan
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
"""


class Registry:
    def __init__(self, db_path: str):
        self._lock = threading.Lock()
        self._conn = sqlite3.connect(db_path, check_same_thread=False)
        self._conn.row_factory = sqlite3.Row
        self._conn.executescript(SCHEMA)
        self._conn.commit()

    def register(
        self,
        manuscript: str,
        source: str,
        file_path: str,
        inode: Optional[int],
        reg_index: int = 0,
        detail: str = "",
    ) -> bool:
        """登记一个稿号；已存在则跳过并返回 False（保证每稿只登记一次）。"""
        with self._lock:
            try:
                self._conn.execute(
                    "INSERT INTO registrations"
                    " (manuscript, source, reg_index, file_path, inode, detail)"
                    " VALUES (?, ?, ?, ?, ?, ?)",
                    (manuscript, source, reg_index, file_path, inode, detail),
                )
                self._conn.commit()
                return True
            except sqlite3.IntegrityError:
                return False

    def is_known(self, manuscript: str) -> bool:
        with self._lock:
            row = self._conn.execute(
                "SELECT 1 FROM registrations WHERE manuscript = ?", (manuscript,)
            ).fetchone()
            return row is not None

    def list_pending(self) -> list[dict]:
        """待校清单：按登记顺序列出所有稿号。"""
        with self._lock:
            rows = self._conn.execute(
                "SELECT manuscript, source, reg_index, file_path, inode, created_at, detail"
                " FROM registrations ORDER BY id"
            ).fetchall()
            return [dict(r) for r in rows]

    def get(self, manuscript: str) -> Optional[dict]:
        with self._lock:
            row = self._conn.execute(
                "SELECT manuscript, source, reg_index, file_path, inode, created_at, detail"
                " FROM registrations WHERE manuscript = ?",
                (manuscript,),
            ).fetchone()
            return dict(row) if row else None

    def record_recovery(
        self,
        new_dir: str,
        entries_seen: int,
        pdf_entries: int,
        first_seen: int,
        already_known: int,
        note: str = "",
    ) -> int:
        with self._lock:
            cur = self._conn.execute(
                "INSERT INTO recovery_runs"
                " (new_dir, entries_seen, pdf_entries, first_seen, already_known, note)"
                " VALUES (?, ?, ?, ?, ?, ?)",
                (new_dir, entries_seen, pdf_entries, first_seen, already_known, note),
            )
            self._conn.commit()
            return int(cur.lastrowid)

    def list_recoveries(self) -> list[dict]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM recovery_runs ORDER BY id"
            ).fetchall()
            return [dict(r) for r in rows]

    def known_manuscripts(self) -> set[str]:
        with self._lock:
            rows = self._conn.execute("SELECT manuscript FROM registrations").fetchall()
            return {r["manuscript"] for r in rows}

    def close(self) -> None:
        with self._lock:
            self._conn.close()
