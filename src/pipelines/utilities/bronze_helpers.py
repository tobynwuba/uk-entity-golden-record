"""Pure helpers for bronze ingestion (safe to unit test without Spark).

Column-name rules (documented in docs/bronze-ingestion.md):
  1. Strip leading/trailing whitespace (Companies House CSV headers often
     have a space after commas).
  2. Replace "." and internal whitespace with "_".
  3. Collapse repeated "_" and strip leading/trailing "_".
  4. If the name is empty after that, use "col".
"""

from __future__ import annotations

import re
from datetime import date
from pathlib import Path
from typing import Optional

_DOT_OR_SPACE = re.compile(r"[.\s]+")
_MULTI_UNDERSCORE = re.compile(r"_+")

# BasicCompanyDataAsOneFile-YYYY-MM-DD(.csv|.zip) or similar
_CH_DATE = re.compile(
    r"BasicCompanyData(?:AsOneFile)?-(\d{4})-(\d{2})-(\d{2})",
    re.IGNORECASE,
)
# GLEIF golden-copy style: YYYYMMDD-HHMM-...gleif...
_GLEIF_DATE = re.compile(
    r"(?:^|[/\\_-])(\d{4})(\d{2})(\d{2})-(\d{4}).*gleif",
    re.IGNORECASE,
)


def sanitize_column_name(name: str) -> str:
    """Return a Spark-friendly column name from a raw CSV header."""
    cleaned = _DOT_OR_SPACE.sub("_", (name or "").strip())
    cleaned = _MULTI_UNDERSCORE.sub("_", cleaned).strip("_")
    return cleaned or "col"


def sanitize_column_names(names: list[str]) -> list[str]:
    """Sanitize a list of headers; append _2, _3, ... on collisions."""
    seen: dict[str, int] = {}
    out: list[str] = []
    for raw in names:
        base = sanitize_column_name(raw)
        count = seen.get(base, 0) + 1
        seen[base] = count
        out.append(base if count == 1 else f"{base}_{count}")
    return out


def quote_spark_column_name(name: str) -> str:
    """Build a backtick-quoted Spark column reference for F.col(...).

    Headers with dots (RegAddress.PostCode, Entity.LegalName) must be quoted,
    otherwise Spark treats the dot as struct field access and fails analysis.
    Any backtick inside the name is escaped by doubling it.
    """
    escaped = (name or "").replace("`", "``")
    return f"`{escaped}`"


def parse_snapshot_date_from_path(path: str) -> Optional[date]:
    """Parse a snapshot date from a Companies House or GLEIF landing file name.

    Returns None when the file name does not carry a date (for example the
    Day 1 sample CSVs named companies_house_basic_sample_N.csv).
    """
    name = Path(path or "").name
    match = _CH_DATE.search(name)
    if match:
        year, month, day = (int(g) for g in match.groups())
        return date(year, month, day)

    match = _GLEIF_DATE.search(name)
    if match:
        year, month, day = (int(g) for g in match.groups()[:3])
        return date(year, month, day)

    return None


def snapshot_date_string_from_path(path: str) -> Optional[str]:
    """ISO date string (YYYY-MM-DD) or None."""
    value = parse_snapshot_date_from_path(path)
    return value.isoformat() if value else None
