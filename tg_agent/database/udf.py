"""Общие SQLite UDF, регистрируемые на коннектах.

Нейтральный дом для UDF, нужных нескольким репозиториям (вставка сообщений и
фильтратор регистрируют одну и ту же функцию): репозиторий-репозиторий не
импортирует приватные символы соседа, оба берут отсюда.
"""

from __future__ import annotations

import re

from tg_agent.models import exclusion_matches, split_exclude_patterns

_CYRILLIC_RE = re.compile(r"[а-яА-ЯёЁ]")


def has_cyrillic_udf(text: str | None) -> int:
    """1, если в тексте есть кириллица, иначе 0 (None/пустая строка → 0)."""
    if not text:
        return 0
    return 1 if _CYRILLIC_RE.search(text) else 0


def sq_excluded_udf(text: str | None, exclude_patterns: str | None) -> int:
    """1, если текст содержит хоть один паттерн исключения (по строке на паттерн), иначе 0.

    Тот же критерий, что в уведомлениях (`exclusion_matches`): поиск по
    сохранённому запросу и матчер уведомлений не расходятся (#2047).
    Регистрируется на каждом коннекте в `open_connection`.
    """
    return int(exclusion_matches(text, split_exclude_patterns(exclude_patterns)))
