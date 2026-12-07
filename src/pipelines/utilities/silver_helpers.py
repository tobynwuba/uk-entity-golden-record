"""Pure helpers for silver cleaning (safe to unit test without Spark).

Company-number contract (Companies House / UK RA entity IDs):
  1. Keep the bronze value unchanged as company_number_raw (pipeline concern).
  2. normalise_company_number: trim, upper; left-pad digit-only 1–7 char
     values to 8; accept exactly 8 alphanumeric chars; otherwise null.
  3. is_valid_company_number: true iff normalisation returns non-null.
  4. Do not repair quote-shifted junk; invalid keys are dropped in silver.

UK date contract (Companies House Basic Company Data):
  1. Keep the bronze string as *_raw when the pipeline selects it.
  2. parse_uk_date: trim; parse strictly as dd/MM/yyyy; invalid or other
     formats (including ISO) return null. Empty dissolution dates are normal.
  3. Do not drop rows solely because a date failed to parse (pipeline warn).

Name contract:
  1. Keep company_name_raw when the pipeline selects it.
  2. normalise_name: trim; collapse any internal whitespace to a single space;
     blank -> null. Preserve original letter case for display.
  3. name_match_key: uppercase of normalise_name (for matching / blocking).

Postcode contract:
  1. Keep postcode_raw when the pipeline selects it.
  2. normalise_postcode: trim; uppercase; collapse internal whitespace to a
     single space; blank -> null. Do not invent outward/inward spacing.
"""

from __future__ import annotations

import re
from datetime import date, datetime

_DIGITS_SHORT = re.compile(r"^[0-9]{1,7}$")
_ALNUM_8 = re.compile(r"^[A-Z0-9]{8}$")
_UK_DATE = re.compile(r"^\d{2}/\d{2}/\d{4}$")
_WHITESPACE = re.compile(r"\s+")


def normalise_company_number(value: str | None) -> str | None:
    """Return an 8-character uppercase company number, or None if unusable."""
    if value is None:
        return None
    trimmed = value.strip()
    if not trimmed:
        return None
    upper = trimmed.upper()
    if _DIGITS_SHORT.fullmatch(upper):
        return upper.zfill(8)
    if _ALNUM_8.fullmatch(upper):
        return upper
    return None


def is_valid_company_number(value: str | None) -> bool:
    """True when normalise_company_number would return a non-null key."""
    return normalise_company_number(value) is not None


def parse_uk_date(value: str | None) -> date | None:
    """Parse a Companies House dd/MM/yyyy string into a date, or None."""
    if value is None:
        return None
    trimmed = value.strip()
    if not trimmed or not _UK_DATE.fullmatch(trimmed):
        return None
    try:
        return datetime.strptime(trimmed, "%d/%m/%Y").date()
    except ValueError:
        return None


def normalise_name(value: str | None) -> str | None:
    """Trim and collapse whitespace; preserve case. Blank -> None."""
    if value is None:
        return None
    collapsed = _WHITESPACE.sub(" ", value.strip())
    return collapsed or None


def name_match_key(value: str | None) -> str | None:
    """Uppercase normalised name for matching."""
    normalised = normalise_name(value)
    return normalised.upper() if normalised is not None else None


def normalise_postcode(value: str | None) -> str | None:
    """Trim, uppercase, collapse whitespace. Blank -> None."""
    if value is None:
        return None
    collapsed = _WHITESPACE.sub(" ", value.strip()).upper()
    return collapsed or None
