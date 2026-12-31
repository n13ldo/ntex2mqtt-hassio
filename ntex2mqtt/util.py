"""Small helpers ported from the original texecom2mqtt ``src/util.ts``."""

from __future__ import annotations

import re
import unicodedata


def slugify(text: str) -> str:
    """Lower-case, replace ``-``/``~`` with ``_``, keep alphanumerics and ``_``.

    Mirrors the original behaviour: ``slugify(str, { replacement: "_", strict: true })``
    followed by stripping leading/trailing underscores.
    """
    text = text.lower().replace("-", "_").replace("~", "_")
    # Replace anything that is not a letter, number or underscore with the
    # replacement character, then collapse to underscores.
    out = []
    for ch in unicodedata.normalize("NFKD", text):
        if ch.isalnum() or ch == "_":
            out.append(ch)
        else:
            out.append("_")
    result = "".join(out)
    # Collapse runs of underscores and strip from the edges.
    result = re.sub(r"_+", "_", result)
    return result.strip("_")


def normalize(text: bytes | str) -> str:
    """Clean a panel-supplied string.

    Mirrors the original: decode UTF-8, replace invalid characters with ``?``,
    replace NUL bytes with spaces, collapse duplicated whitespace and trim.
    """
    if isinstance(text, bytes):
        str_ = text.decode("utf-8", errors="replace")
    else:
        str_ = text
    str_ = str_.replace("\ufffd", "?")  # invalid UTF-8 characters
    str_ = str_.replace("\0", " ")  # NUL bytes
    str_ = re.sub(r"\s\s+", " ", str_)  # duplicated whitespace
    return str_.strip()


def round2(value: float) -> float:
    """Round to 2 decimal places, matching the original ``round()`` helper."""
    return round(value * 100) / 100


def join_with_or(items) -> str:
    """``a, b or c`` formatting used in config warnings."""
    items = list(items)
    if not items:
        return ""
    if len(items) == 1:
        return items[0]
    return f"{', '.join(items[:-1])} or {items[-1]}"