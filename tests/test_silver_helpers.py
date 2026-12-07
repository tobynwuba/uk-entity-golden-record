"""Unit tests for silver helper functions (no Spark required)."""

from __future__ import annotations

from datetime import date

import pytest

from utilities.silver_helpers import (
    is_valid_company_number,
    name_match_key,
    normalise_company_number,
    normalise_name,
    normalise_postcode,
    parse_uk_date,
)


@pytest.mark.parametrize(
    "raw,expected",
    [
        ("08209948", "08209948"),
        ("8230688", "08230688"),
        ("123456", "00123456"),
        ("sc606050", "SC606050"),
        ("SC606050", "SC606050"),
        ("NI059358", "NI059358"),
        ("FC031362", "FC031362"),
        (" 08209948 ", "08209948"),
        (None, None),
        ("", None),
        ("   ", None),
        ('"CONSERVATIVE WORKING MEN\'S CLUB LIMITED"""', None),
        ('" LIMITED"""', None),
        (" LONGFIELD ROAD", None),
        ('" THE FRAUDSTER & HIS LORDSHIP PUBLICATIONS"""" LTD"""', None),
        ("123456789", None),  # 9 digits — not padded, not 8-alnum after pad path
        ("SC60605", None),  # 7 alnum mixed — do not pad non-digit-only
        ("AB CD1234", None),
    ],
)
def test_normalise_company_number(raw: str | None, expected: str | None) -> None:
    assert normalise_company_number(raw) == expected


@pytest.mark.parametrize(
    "raw,expected",
    [
        ("08209948", True),
        ("8230688", True),
        ("SC606050", True),
        (None, False),
        ("", False),
        (" LONGFIELD ROAD", False),
        ('" LIMITED"""', False),
    ],
)
def test_is_valid_company_number(raw: str | None, expected: bool) -> None:
    assert is_valid_company_number(raw) is expected


@pytest.mark.parametrize(
    "raw,expected",
    [
        ("16/11/2020", date(2020, 11, 16)),
        ("04/05/2005", date(2005, 5, 4)),
        (" 04/05/2005 ", date(2005, 5, 4)),
        (None, None),
        ("", None),
        ("   ", None),
        ("2020-11-16", None),
        ("11/16/2020", None),  # US order — day 11 ok but month 16 invalid anyway
        ("16/11/20", None),
        ("31/02/2019", None),
        ("99/99/9999", None),
        ("16-11-2020", None),
    ],
)
def test_parse_uk_date(raw: str | None, expected: date | None) -> None:
    assert parse_uk_date(raw) == expected


@pytest.mark.parametrize(
    "raw,expected",
    [
        ("Example Ltd", "Example Ltd"),
        ("  Example   Ltd  ", "Example Ltd"),
        ("Example\tLtd", "Example Ltd"),
        ("! LTD", "! LTD"),
        (None, None),
        ("", None),
        ("   ", None),
    ],
)
def test_normalise_name(raw: str | None, expected: str | None) -> None:
    assert normalise_name(raw) == expected


@pytest.mark.parametrize(
    "raw,expected",
    [
        ("Example Ltd", "EXAMPLE LTD"),
        ("  Example   Ltd  ", "EXAMPLE LTD"),
        (None, None),
        ("", None),
    ],
)
def test_name_match_key(raw: str | None, expected: str | None) -> None:
    assert name_match_key(raw) == expected


@pytest.mark.parametrize(
    "raw,expected",
    [
        ("EC2A 4BX", "EC2A 4BX"),
        ("ec2a 4bx", "EC2A 4BX"),
        ("  ec2a   4bx ", "EC2A 4BX"),
        ("HG11ND", "HG11ND"),  # no space inventing
        (None, None),
        ("", None),
        ("   ", None),
    ],
)
def test_normalise_postcode(raw: str | None, expected: str | None) -> None:
    assert normalise_postcode(raw) == expected
