"""锁阻塞后的自动补齐（目录对账）。

为什么需要它：登记写被外部 ``BEGIN IMMEDIATE`` 长时间挡住时，inotify
事件只能把任务投进写队列；仅靠事件重试还不够稳——本管理器以**出图目录
为事实源**周期性枚举，把“目录里存在但库里没有”的 PDF 重新投递登记：

- 锁持有期间：每 ``TICK_INTERVAL`` 枚举一次（tick 绝不长等写锁），
  ``/health`` 的 ``backfill.pending_count`` 随目录实情增长，状态置为
  ``blocked``；写线程持续重试，请求线程与监听线程都不被阻塞；
- 写线程检测到锁解除（首次成功提交）→ 回调立刻 kick 本管理器：
  当次枚举记录为“决定性枚举”（``entries_seen`` 即这次实际枚举到的
  全部目录项数），随后短暂轮询确认本轮稿号全部入库，写一条
  ``backfill_runs``，记录解锁→补齐耗时；
- 每个稿号仍由 ``registrations.manuscript`` 唯一约束保证只登记一次；
- 锁外的普通漏单（如启动时目录已有 PDF、事件丢失）同样走这条对账，
  因此新稿在任何时刻都能继续入列。

演示中出图目录路径/inode 全程不变（不做改名/换目录）。
"""
from __future__ import annotations

import os
import threading
import time
from typing import Callable, Optional

from .logutil import get_logger
from .naming import manuscript_from_filename
from .registry import Registry, _utc_iso

logger = get_logger("backfill")

TICK_INTERVAL_S = 0.5          # 周期对账间隔
CONFIRM_POLL_S = 0.02          # 解锁后确认入库的轮询间隔
CONFIRM_TIMEOUT_S = 2.0        # 单次解锁确认上限；超时则交给后续 tick 收尾
RESUBMIT_EVERY_SWEEPS = 8      # 已投递但长期未确认时，周期性重投兜底


class BackfillManager:
    def __init__(
        self,
        inbox_dir: str,
        registry: Registry,
        interval: float = TICK_INTERVAL_S,
        detached_provider: Optional[Callable[[], bool]] = None,
    ):
        self.inbox_dir = os.path.abspath(inbox_dir)
        self.registry = registry
        self.interval = interval
        # 换目录/inode 场景下 watcher 处于 detached 时，对账同样暂停：
        # 该场景由显式 POST /recover 在原进程内改挂 + 补收，避免抢跑
        # 改变恢复报告口径；锁竞争场景目录不变，detached 恒为 False。
        self._detached_provider = detached_provider
        self._kick = threading.Event()
        self._stop = threading.Event()
        self._tick_lock = threading.Lock()
        self._state_lock = threading.Lock()
        self._thread: Optional[threading.Thread] = None
        self._episode: Optional[dict] = None
        self._snap: dict = {
            "state": "ok",            # ok | pending | blocked | draining | detached_paused
            "pending_count": 0,       # 目录中合法 PDF 稿号尚未入库的数量
            "last_entries_seen": 0,   # 最近一次枚举的全部目录项数
            "last_pdf_entries": 0,
            "episode_active": False,
            "sweeps_total": 0,
            "runs_total": 0,
            "last_run": None,
            "last_error": "",
        }
        # 写线程在锁恢复时回调；由 Registry 在 _note_write_success 中调用
        self.registry.on_lock_released = self._on_lock_released

    # ---------------- 生命周期 ----------------
    def start(self) -> None:
        self._thread = threading.Thread(target=self._loop, name="backfill-reconcile", daemon=True)
        self._thread.start()
        logger.info("BACKFILL_MANAGER_START interval=%ss dir=%s", self.interval, self.inbox_dir)

    def stop(self) -> None:
        self._stop.set()
        self._kick.set()
        if self._thread:
            self._thread.join(timeout=3.0)

    def kick(self) -> None:
        """唤醒对账循环（锁解除 / 手动触发）。"""
        self._kick.set()

    def status(self) -> dict:
        with self._state_lock:
            return dict(self._snap)

    # ---------------- 目录枚举（口径与恢复补收一致） ----------------
    @staticmethod
    def enumerate_dir(path: str) -> tuple[list[str], int]:
        """返回 (排序后的全部目录项名, 实际枚举到的目录项总数)。"""
        with os.scandir(path) as it:
            names = sorted(entry.name for entry in it)
        return names, len(names)

    # ---------------- 锁解除回调（registry-writer 线程） ----------------
    def _on_lock_released(self) -> None:
        now_mono = time.monotonic()
        with self._state_lock:
            ep = self._episode
            if ep is not None and ep["blocked_seen"] and ep["unlock_mono"] is None:
                ep["unlock_mono"] = self.registry.last_unblocked_mono or now_mono
                ep["unlock_wall"] = self.registry.last_unblocked_wall or _utc_iso()
                logger.info(
                    "BACKFILL_UNLOCK_DETECTED episode_candidates=%d unlock_wall=%s; kicked sweep",
                    len(ep["candidates"]), ep["unlock_wall"],
                )
        self._kick.set()

    # ---------------- 后台循环 ----------------
    def _loop(self) -> None:
        while not self._stop.is_set():
            # 有 kick 时立即醒；否则按间隔周期对账
            self._kick.wait(timeout=self.interval)
            self._kick.clear()
            if self._stop.is_set():
                break
            try:
                self.reconcile(trigger="timer")
            except Exception:
                logger.exception("BACKFILL_TICK_ERROR")

    # ---------------- 一次对账（tick 不长期阻塞） ----------------
    def reconcile(self, trigger: str = "timer") -> dict:
        """枚举目录 -> 找未登记 PDF -> 投递登记 -> 收尾本轮补齐记录。"""
        with self._tick_lock:
            return self._reconcile_locked(trigger)

    def _reconcile_locked(self, trigger: str) -> dict:
        if self._detached_provider is not None:
            try:
                detached = bool(self._detached_provider())
            except Exception:
                logger.exception("BACKFILL_DETACHED_PROVIDER_ERROR")
                detached = False
            if detached:
                with self._state_lock:
                    self._snap["state"] = "detached_paused"
                return self.status()
        try:
            names, entries_seen = self.enumerate_dir(self.inbox_dir)
        except FileNotFoundError:
            with self._state_lock:
                self._snap.update(state="ok", pending_count=0, last_error="inbox missing")
            return self.status()
        except OSError as exc:
            logger.warning("BACKFILL_ENUM_ERROR err=%s", exc)
            with self._state_lock:
                self._snap["last_error"] = f"enumerate failed: {exc}"
            return self.status()

        pdf_names = [n for n in names if n.lower().endswith(".pdf")]
        pdf_stems: list[tuple[str, str]] = []
        for name in pdf_names:
            stem = manuscript_from_filename(name)
            if stem is not None:
                pdf_stems.append((name, stem))

        known = self.registry.known_manuscripts()
        missing = [stem for _name, stem in pdf_stems if stem not in known]
        stats = self.registry.lock_stats()
        write_blocked = bool(stats["write_blocked"])
        now_mono = time.monotonic()

        finalize_ep: Optional[dict] = None
        active_ep: Optional[dict] = None
        with self._state_lock:
            ep = self._episode
            if missing:
                if ep is None:
                    ep = {
                        "start_mono": now_mono,
                        "start_wall": _utc_iso(),
                        "candidates": set(),
                        "submitted": set(),
                        "sweeps": 0,
                        "entries_total": 0,
                        "blocked_seen": False,
                        "busy_at_start": int(stats["busy_attempts_total"]),
                        "episodes_at_start": int(stats["block_episodes"]),
                        "unlock_mono": None,
                        "unlock_wall": None,
                        "decisive_entries": None,
                        "decisive_pdf": None,
                        "pending_at_unlock": 0,
                        "trigger": trigger,
                    }
                    self._episode = ep
                    logger.info(
                        "BACKFILL_EPISODE_START trigger=%s pending=%d entries_seen=%d pdf=%d",
                        trigger, len(missing), entries_seen, len(pdf_names),
                    )
                active_ep = ep
                ep["sweeps"] += 1
                ep["entries_total"] += entries_seen
                ep["candidates"].update(missing)
                # 锁状态以实时标志 + 写线程计数器增量双重判定（首个 tick 可能
                # 早于第一次 busy 失败，仅凭瞬时标志会漏判 blocked）。
                if (
                    write_blocked
                    or int(stats["busy_attempts_total"]) > ep["busy_at_start"]
                    or int(stats["block_episodes"]) > ep["episodes_at_start"]
                ):
                    ep["blocked_seen"] = True
                # 兜底：状态翻转发生在两次 tick/回调之间时，用 registry 时间戳补齐
                if (
                    ep["unlock_mono"] is None
                    and ep["blocked_seen"]
                    and not write_blocked
                    and stats["last_unblocked_mono"] is not None
                    and stats["last_unblocked_mono"] >= ep["start_mono"] - 1.0
                ):
                    ep["unlock_mono"] = stats["last_unblocked_mono"]
                    ep["unlock_wall"] = stats["last_unblocked_wall"] or _utc_iso()
                # 解锁后的第一次枚举 = 决定性枚举
                if ep["unlock_mono"] is not None and ep["decisive_entries"] is None:
                    ep["decisive_entries"] = entries_seen
                    ep["decisive_pdf"] = len(pdf_names)
                    ep["pending_at_unlock"] = len(missing)

                # 投递：新发现稿号立即投；每 8 轮全量重投一次，防任务意外丢失
                if ep["sweeps"] == 1 or ep["sweeps"] % RESUBMIT_EVERY_SWEEPS == 0:
                    todo = list(missing)
                else:
                    todo = [m for m in missing if m not in ep["submitted"]]
                for stem in todo:
                    ep["submitted"].add(stem)
                    full = os.path.join(self.inbox_dir, f"{stem}.pdf")
                    try:
                        ino = os.stat(full).st_ino
                    except OSError:
                        ino = None
                    self.registry.submit_register(
                        manuscript=stem,
                        source="backfill_scan",
                        file_path=full,
                        inode=ino,
                    )

                if write_blocked:
                    state = "blocked"
                elif ep["unlock_mono"] is not None:
                    state = "draining"
                else:
                    state = "pending"
                logger.info(
                    "BACKFILL_SWEEP sweep=%d state=%s entries_seen=%d pdf_entries=%d "
                    "missing=%d todo_submit=%d blocked=%s queue_depth=%d",
                    ep["sweeps"], state, entries_seen, len(pdf_names),
                    len(missing), len(todo), write_blocked, stats["queue_depth"],
                )
                self._snap.update(
                    state=state,
                    pending_count=len(missing),
                    last_entries_seen=entries_seen,
                    last_pdf_entries=len(pdf_names),
                    episode_active=True,
                    sweeps_total=self._snap["sweeps_total"] + 1,
                    last_error="",
                )
            else:
                # 目录已无未登记 PDF：本轮候选全部入库，直接收尾
                if ep is not None:
                    finalize_ep = ep
                    self._episode = None
                self._snap.update(
                    state="ok",
                    pending_count=0,
                    last_entries_seen=entries_seen,
                    last_pdf_entries=len(pdf_names),
                    episode_active=False,
                    last_error="",
                )

        # ---- 锁已解除但本 tick 枚举时仍有在途任务：短轮询确认后立即收尾 ----
        if finalize_ep is not None:
            self._finalize_episode(finalize_ep, trigger, entries_seen, len(pdf_names))
        elif active_ep is not None and active_ep["unlock_mono"] is not None:
            self._confirm_and_finalize(active_ep, trigger)
        return self.status()

    def _confirm_and_finalize(self, ep: dict, trigger: str) -> None:
        deadline = time.monotonic() + CONFIRM_TIMEOUT_S
        known = self.registry.known_manuscripts()
        while time.monotonic() < deadline:
            if ep["candidates"] <= known:
                break
            time.sleep(CONFIRM_POLL_S)
            known = self.registry.known_manuscripts()
        if ep["candidates"] <= known:
            self._finalize_episode(ep, trigger)
        else:
            # 仍有在途写任务（极端长队列）；保留 episode，后续 tick 继续收尾
            logger.warning(
                "BACKFILL_CONFIRM_TIMEOUT candidates=%d still_missing=%d; next tick continues",
                len(ep["candidates"]), len(ep["candidates"] - known),
            )

    def _finalize_episode(
        self,
        ep: dict,
        trigger: str,
        fallback_entries: Optional[int] = None,
        fallback_pdf: Optional[int] = None,
    ) -> None:
        complete_mono = time.monotonic()
        complete_wall = _utc_iso()
        # 兜底：若回调/ tick 都没记录到解锁点（例如收尾 tick 先于回调拿到
        # 全量已知），用 registry 的恢复时间戳；再不行就以完成时刻计。
        if ep["unlock_mono"] is None and ep["blocked_seen"]:
            stats = self.registry.lock_stats()
            if stats["last_unblocked_mono"] is not None:
                ep["unlock_mono"] = stats["last_unblocked_mono"]
                ep["unlock_wall"] = stats["last_unblocked_wall"] or complete_wall
            else:
                ep["unlock_mono"] = complete_mono
                ep["unlock_wall"] = complete_wall
        unlock_mono = ep["unlock_mono"]
        unlock_to_complete_ms: Optional[int] = None
        if unlock_mono is not None:
            unlock_to_complete_ms = max(0, int((complete_mono - unlock_mono) * 1000))
        episode_elapsed_ms = max(0, int((complete_mono - ep["start_mono"]) * 1000))
        entries_seen = ep["decisive_entries"] if ep["decisive_entries"] is not None else (
            fallback_entries or 0
        )
        pdf_entries = ep["decisive_pdf"] if ep["decisive_pdf"] is not None else (fallback_pdf or 0)
        first_seen = len(ep["candidates"])
        already_known = max(0, pdf_entries - first_seen)
        try:
            run_id = self.registry.record_backfill(
                started_at=ep["start_wall"],
                completed_at=complete_wall,
                unlock_at=ep["unlock_wall"],
                unlock_to_complete_ms=unlock_to_complete_ms,
                episode_elapsed_ms=episode_elapsed_ms,
                entries_seen=entries_seen,
                pdf_entries=pdf_entries,
                pending_at_unlock=ep["pending_at_unlock"],
                first_seen=first_seen,
                already_known=already_known,
                sweeps=ep["sweeps"],
                entries_enumerated_total=ep["entries_total"],
                trigger=trigger,
                note="auto backfill after registry write lock contention"
                if ep["blocked_seen"] else "periodic directory reconciliation",
            )
            run = self.registry.get_backfill(run_id)
        except Exception:
            logger.exception("BACKFILL_RECORD_FAILED")
            run = None
            run_id = None

        with self._state_lock:
            if self._episode is ep:
                self._episode = None
            self._snap.update(
                state="ok",
                pending_count=0,
                episode_active=False,
                runs_total=self._snap["runs_total"] + 1,
                last_run=run,
            )
        logger.info(
            "BACKFILL_COMPLETE run_id=%s first_seen=%d already_known=%d "
            "entries_seen=%d pdf_entries=%d sweeps=%d entries_enumerated_total=%d "
            "unlock_to_complete_ms=%s episode_elapsed_ms=%d blocked_seen=%s",
            run_id, first_seen, already_known, entries_seen, pdf_entries,
            ep["sweeps"], ep["entries_total"], unlock_to_complete_ms,
            episode_elapsed_ms, ep["blocked_seen"],
        )
