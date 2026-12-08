"""基于 inotify 的目录监听（Linux 专属，标准库 ctypes，无第三方依赖）。

关键行为（对应“换目录漏单”场景）：
- 监听的是打开目录时拿到的 *inode*，不是路径名字符串。
- 目录被改名（rename/mv）后，inotify 监听仍挂在旧 inode 上，收到
  IN_MOVE_SELF/IN_IGNORED 后状态转为 detached；本组件不会自动改挂新路径，
  旧 inode 上的事件也不再回调（旧目录改名后发布的稿件因此不入清单）。
- ``reattach()`` 显式在原进程内把监听切到当前路径对应的新目录 inode，
  并先做一次全量枚举补收，供恢复接口调用。inotify fd 进程内只建一次，
  恢复只替换 watch，select 循环不中断。
- 另有周期性全量 rescan 兜底：正常情况下即使 inotify 事件丢失也不漏，
  但 detached 期间 rescan 跳过（此时路径上还没有属于本服务的新目录）。
"""
from __future__ import annotations

import ctypes
import os
import selectors
import struct
import threading
import time
from dataclasses import dataclass
from typing import Callable, Optional

from .logutil import get_logger

logger = get_logger("watcher")

# ---- inotify 常量（来自 sys/inotify.h）----
IN_NONBLOCK = 0o4000
IN_CLOSE_WRITE = 0x00000008
IN_MOVED_TO = 0x00000080
IN_MOVE_SELF = 0x00000800
IN_IGNORED = 0x00008000
IN_Q_OVERFLOW = 0x00004000
WATCH_MASK = IN_CLOSE_WRITE | IN_MOVED_TO | IN_MOVE_SELF | IN_IGNORED | IN_Q_OVERFLOW

_libc = ctypes.CDLL("libc.so.6", use_errno=True)
_libc.inotify_init1.restype = ctypes.c_int
_libc.inotify_init1.argtypes = [ctypes.c_int]
_libc.inotify_add_watch.restype = ctypes.c_int
_libc.inotify_add_watch.argtypes = [ctypes.c_int, ctypes.c_char_p, ctypes.c_uint32]
_libc.inotify_rm_watch.restype = ctypes.c_int
_libc.inotify_rm_watch.argtypes = [ctypes.c_int, ctypes.c_int]

# struct inotify_event { int wd; uint32 mask; uint32 cookie; uint32 len; char name[]; }
_EVENT_HEADER = struct.Struct("iIII")


@dataclass
class WatchStatus:
    path: str
    watch_fd: Optional[int]
    dir_inode: Optional[int]
    detached: bool
    reason: str
    thread_alive: bool = False


# 回调返回值：
# - 实时事件/周期扫描路径：main._on_file 投递异步写任务并返回 Ticket（不等锁）；
# - 恢复补收路径：reattach 会等待 Ticket 得到“是否首次登记”的 bool 用于计数；
# 也兼容直接返回 bool 的旧回调。回调内部必须自行吞掉登记异常，
# 任何单个文件的处理失败都不允许杀死 inotify 线程。
# source: inotify（实时事件）| scan（周期兜底扫描）| recovery_scan（恢复补收）
FileCallback = Callable[[str, str, Optional[int], str], object]


def _callback_is_first(ret: object, wait_timeout: float = 30.0) -> bool:
    """把回调返回值归一成“是否首次登记”。

    新回调返回 Registry.Ticket（写线程异步执行）：恢复补收需要当场计数，
    这里等其结果；普通 bool 返回值直接采用。等待超时按未确认处理，
    持久层唯一约束 + 周期对账会保证最终不重不漏。
    """
    if hasattr(ret, "wait"):
        try:
            return bool(ret.wait(wait_timeout))  # type: ignore[attr-defined]
        except Exception:
            logger.exception("CALLBACK_TICKET_WAIT_ERROR")
            return False
    return ret is True


class InotifyWatcher:
    def __init__(
        self,
        path: str,
        on_file: FileCallback,
        rescan_interval: float = 5.0,
    ):
        self.path = os.path.abspath(path)
        self._on_file = on_file
        self._rescan_interval = rescan_interval
        self._fd: Optional[int] = None
        self._wd: Optional[int] = None
        self._inode: Optional[int] = None
        self._detached = False
        self._detach_reason = ""
        # rm_watch 是我们自己在 reattach 中触发的，随后的 IN_IGNORED 不算失联
        self._expect_ignore = False
        self._stop = threading.Event()
        self._thread: Optional[threading.Thread] = None
        self._lock = threading.Lock()

    # ---------- 生命周期 ----------
    def start(self) -> None:
        if not os.path.isdir(self.path):
            raise FileNotFoundError(f"inbox directory not found: {self.path}")
        self._fd = _libc.inotify_init1(IN_NONBLOCK)
        if self._fd < 0:
            err = ctypes.get_errno()
            raise OSError(err, f"inotify_init1 failed: {os.strerror(err)}")
        self._add_watch_locked()
        self._thread = threading.Thread(
            target=self._run, name="inotify-watcher", daemon=True
        )
        self._thread.start()

    def stop(self) -> None:
        self._stop.set()
        if self._thread:
            self._thread.join(timeout=2)
        if self._fd is not None:
            try:
                os.close(self._fd)
            except OSError:
                pass
            self._fd = None

    def status(self) -> WatchStatus:
        with self._lock:
            return WatchStatus(
                path=self.path,
                watch_fd=self._wd,
                dir_inode=self._inode,
                detached=self._detached,
                reason=self._detach_reason,
                thread_alive=bool(self._thread is not None and self._thread.is_alive()),
            )

    # ---------- 全量枚举 ----------
    def enumerate_dir(self, path: Optional[str] = None) -> tuple[list[str], int]:
        """枚举目录，返回 (排序后的全部目录项名, 实际枚举到的目录项数)。"""
        target = path or self.path
        with os.scandir(target) as it:
            names = sorted(entry.name for entry in it)
        return names, len(names)

    def rescan(self) -> int:
        """全量扫描当前路径，发现 PDF 就回调。返回触发回调的 PDF 数。"""
        names, _ = self.enumerate_dir()
        triggered = 0
        for name in names:
            if not name.lower().endswith(".pdf"):
                continue
            full = os.path.join(self.path, name)
            try:
                ino = os.stat(full).st_ino
            except OSError:
                ino = None
            try:
                self._on_file(full, name, ino, "scan")
            except Exception:
                # 登记层已异步化/内部重试；这里再兜底，保证扫描循环不中断
                logger.exception("WATCHER_RESCAN_CALLBACK_ERROR name=%s", name)
            triggered += 1
        return triggered

    # ---------- 恢复：原进程内重新挂到新目录并补收 ----------
    def reattach(self) -> dict:
        """显式恢复收件。

        新目录不存在时抛 FileNotFoundError（接口层转 409，建好后可重试）。
        返回枚举报告：entries_seen 为实际枚举到的目录项数，first_seen 为
        靠本次补收首次登记的件数。
        """
        with self._lock:
            if not os.path.isdir(self.path):
                raise FileNotFoundError(
                    f"new inbox directory not ready yet: {self.path}"
                )
            # 摘掉旧 inode 上的 watch；inotify fd 本身保留，select 循环不受影响
            if self._wd is not None:
                self._expect_ignore = True
                try:
                    _libc.inotify_rm_watch(self._fd, self._wd)
                except OSError:
                    pass
                self._wd = None

            names, entries_seen = self.enumerate_dir()
            pdf_names = [n for n in names if n.lower().endswith(".pdf")]
            first_seen = 0
            for name in pdf_names:
                full = os.path.join(self.path, name)
                try:
                    ino = os.stat(full).st_ino
                except OSError:
                    ino = None
                try:
                    ret = self._on_file(full, name, ino, "recovery_scan")
                except Exception:
                    logger.exception("REATTACH_CALLBACK_ERROR name=%s", name)
                    continue
                if _callback_is_first(ret):
                    first_seen += 1

            # 补收完成后再挂新 watch；补收期间到达的事件由注册去重兜底
            self._add_watch_locked()
            self._detached = False
            self._detach_reason = ""
            return {
                "entries_seen": entries_seen,
                "pdf_entries": len(pdf_names),
                "first_seen": first_seen,
            }

    # ---------- 内部实现 ----------
    def _add_watch_locked(self) -> None:
        wd = _libc.inotify_add_watch(self._fd, self.path.encode(), WATCH_MASK)
        if wd < 0:
            err = ctypes.get_errno()
            raise OSError(err, f"inotify_add_watch failed: {os.strerror(err)}")
        self._wd = wd
        self._inode = os.stat(self.path).st_ino

    def _mark_detached(self, reason: str) -> None:
        with self._lock:
            self._detached = True
            self._detach_reason = reason
            # 注意：不清空 self._wd。rename 只产生 IN_MOVE_SELF，内核 watch
            # 仍挂在旧 inode 上；reattach 时需要拿这个 wd 显式 rm_watch。

    def _run(self) -> None:
        sel = selectors.DefaultSelector()
        sel.register(self._fd, selectors.EVENT_READ)
        last_rescan = time.monotonic()
        while not self._stop.is_set():
            events = sel.select(timeout=1.0)
            if self._stop.is_set():
                break
            now = time.monotonic()
            if events:
                try:
                    buf = os.read(self._fd, 65536)
                except OSError:
                    break
                if buf:
                    try:
                        self._handle_buffer(buf)
                    except Exception:
                        # 关键修复：登记写被锁阻塞等任何异常都不得杀死
                        # inotify 线程，否则解锁后再也收不到新稿。
                        logger.exception("WATCHER_HANDLE_BUFFER_ERROR")
            # 周期兜底 rescan；detached 后不自动恢复、不扫新路径
            if not self._detached and now - last_rescan >= self._rescan_interval:
                try:
                    self.rescan()
                except FileNotFoundError:
                    self._mark_detached("inbox path disappeared during rescan")
                except Exception:
                    logger.exception("WATCHER_PERIODIC_RESCAN_ERROR")
                last_rescan = now
        sel.close()

    def _handle_buffer(self, buf: bytes) -> None:
        offset = 0
        while offset + _EVENT_HEADER.size <= len(buf):
            wd, mask, _cookie, name_len = _EVENT_HEADER.unpack_from(buf, offset)
            offset += _EVENT_HEADER.size
            raw_name = buf[offset:offset + name_len]
            offset += name_len
            name = raw_name.split(b"\0", 1)[0].decode("utf-8", "replace")

            with self._lock:
                current_wd = self._wd
                expect_ignore = self._expect_ignore

            if mask & IN_IGNORED:
                # 自己 rm_watch 触发的 IGNORED：吞掉标志，不改变状态
                if expect_ignore:
                    with self._lock:
                        self._expect_ignore = False
                    continue
                self._mark_detached("watch removed by kernel (IN_IGNORED)")
                continue
            if mask & IN_MOVE_SELF:
                # 只认真正属于当前 watch 的事件，忽略 reattach 前排队的旧事件
                if wd != current_wd:
                    continue
                self._mark_detached(
                    "watched directory was renamed/removed; "
                    "watch was bound to the old inode"
                )
                continue
            if mask & IN_Q_OVERFLOW:
                if not self._detached:
                    self.rescan()
                continue
            # reattach 后 wd 号可能复用，非当前 watch 的残留事件一律丢弃
            if wd != current_wd:
                continue
            if self._detached:
                # 旧 inode 上的任何文件事件都不再入清单
                continue
            if not name or not name.lower().endswith(".pdf"):
                continue
            if mask & (IN_CLOSE_WRITE | IN_MOVED_TO):
                full = os.path.join(self.path, name)
                try:
                    ino = os.stat(full).st_ino
                except OSError:
                    ino = None
                try:
                    self._on_file(full, name, ino, "inotify")
                except Exception:
                    logger.exception("WATCHER_EVENT_CALLBACK_ERROR name=%s", name)
