"""统一线程日志：带毫秒时间戳与线程名，便于核对锁等待与补齐时序。

uvicorn 默认只配置 ``uvicorn.*`` logger；这里给 ``proofinbox`` 命名空间
挂一个写到 stderr 的 handler（容器/docker logs 与本机重定向都能捕获），
并关闭向 root 的传播以免 WARNING 以上被 lastResort 重复打印。
"""
from __future__ import annotations

import logging
import sys

LOGGER_NAMESPACE = "proofinbox"
_FORMAT = "%(asctime)s.%(msecs)03d %(levelname)-7s [%(threadName)s] %(name)s: %(message)s"


def configure_logging(level: int = logging.INFO) -> logging.Logger:
    root = logging.getLogger(LOGGER_NAMESPACE)
    if not root.handlers:
        handler = logging.StreamHandler(sys.stderr)
        handler.setFormatter(logging.Formatter(_FORMAT, datefmt="%H:%M:%S"))
        root.addHandler(handler)
    root.setLevel(level)
    root.propagate = False
    return root


def get_logger(name: str) -> logging.Logger:
    configure_logging()
    if name.startswith(LOGGER_NAMESPACE):
        return logging.getLogger(name)
    return logging.getLogger(f"{LOGGER_NAMESPACE}.{name}")
