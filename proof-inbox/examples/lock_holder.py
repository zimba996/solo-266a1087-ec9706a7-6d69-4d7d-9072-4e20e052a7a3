#!/usr/bin/env python3
"""独立 SQLite 连接：持有 ``BEGIN IMMEDIATE`` 写锁，模拟“登记库维护写锁
被外部长期占用”。

用法（宿主机直跑，local 演示）::

    python3 examples/lock_holder.py --db data/registry.db --hold 22

Docker Compose 模式下在容器内运行（demo_lock.py 会自动这样调用）::

    docker compose exec -T proof-inbox python3 /srv/examples/lock_holder.py \\
        --db /data/registry.db --hold 22

输出稳定的单行标记（stdout 行缓冲/flush，便于编排方同步）：

    HOLDER_READY pid=<pid> db=<path>
    HOLDER_ACQUIRED acquire_wait_ms=<float> wall=<epoch>
    HOLDER_RELEASED held_ms=<float> wall=<epoch>

持锁期间不写任何数据，结束时 ROLLBACK 释放；因此不会改动登记库内容，
只制造写锁竞争。默认持锁 22s，超过旧版 sqlite3 连接默认 5s busy 等待。
"""
from __future__ import annotations

import argparse
import os
import sqlite3
import sys
import time


def main() -> int:
    ap = argparse.ArgumentParser(description="Hold a SQLite BEGIN IMMEDIATE write lock")
    ap.add_argument("--db", required=True, help="path to registry.db")
    ap.add_argument("--hold", type=float, default=22.0, help="seconds to hold the lock")
    ap.add_argument("--busy-timeout-ms", type=int, default=30000)
    args = ap.parse_args()

    print(f"HOLDER_READY pid={os.getpid()} db={args.db}", flush=True)

    # timeout / busy_timeout 只影响“本连接获取锁”的等待；演示中库空闲，
    # 通常立即拿到；保留重试能力以避免与服务瞬时写事务撞车。
    conn = sqlite3.connect(args.db, timeout=args.busy_timeout_ms / 1000.0)
    try:
        conn.execute(f"PRAGMA busy_timeout={args.busy_timeout_ms}")
        t0 = time.monotonic()
        conn.execute("BEGIN IMMEDIATE")
        t_acq = time.monotonic()
        print(
            f"HOLDER_ACQUIRED acquire_wait_ms={(t_acq - t0) * 1000:.1f} "
            f"wall={time.time():.3f} pid={os.getpid()}",
            flush=True,
        )
        time.sleep(args.hold)
        conn.rollback()
        print(
            f"HOLDER_RELEASED held_ms={(time.monotonic() - t_acq) * 1000:.1f} "
            f"wall={time.time():.3f} pid={os.getpid()}",
            flush=True,
        )
    finally:
        conn.close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
