"""稿号 / 文件名口径（main、watcher 恢复、backfill 补齐共用）。

约定：出图目录中 ``<稿号>.pdf`` 的文件名为合法稿件；稿号规则为
字母/数字/下划线/中划线，1-64 位。
"""
from __future__ import annotations

import re

MANUSCRIPT_RE = re.compile(r"^[A-Za-z0-9_-]{1,64}$")


def manuscript_from_filename(name: str) -> str | None:
    """目录项名 -> 稿号；非 ``<合法稿号>.pdf`` 返回 None。"""
    if not name.lower().endswith(".pdf"):
        return None
    stem = name[:-4]
    return stem if MANUSCRIPT_RE.match(stem) else None
