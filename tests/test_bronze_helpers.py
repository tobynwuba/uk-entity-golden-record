"""Unit tests for bronze helper functions (no Spark required)."""

from __future__ import annotations

import sys
from datetime import date
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src" / "pipelines"))

from utilities.bronze_helpers import (  # noqa: E402
    parse_snapshot_date_from_path,
    quote_spark_column_name,
    sanitize_column_name,
    sanitize_column_names,
    snapshot_date_string_from_path,
)


@pytest.mark.parametrize(
    "raw,expected",
    [
        ("CompanyNumber", "CompanyNumber"),
        (" CompanyNumber", "CompanyNumber"),
        ("RegAddress.PostCode", "RegAddress_PostCode"),
        (" PreviousName_1.CompanyName", "PreviousName_1_CompanyName"),
        ("Entity.LegalName", "Entity_LegalName"),
        ("  spaced name  ", "spaced_name"),
        ("...", "col"),
        ("", "col"),
    ],
)
def test_sanitize_column_name(raw: str, expected: str) -> None:
    assert sanitize_column_name(raw) == expected


def test_sanitize_column_names_dedupes() -> None:
    assert sanitize_column_names(["A.B", "A B", "A.B"]) == ["A_B", "A_B_2", "A_B_3"]


@pytest.mark.parametrize(
    "raw,expected",
    [
        ("CompanyNumber", "`CompanyNumber`"),
        ("RegAddress.PostCode", "`RegAddress.PostCode`"),
        ("Entity.LegalName", "`Entity.LegalName`"),
        (" PreviousName_1.CompanyName", "` PreviousName_1.CompanyName`"),
        ("name`with`ticks", "`name``with``ticks`"),
        ("", "``"),
    ],
)
def test_quote_spark_column_name(raw: str, expected: str) -> None:
    assert quote_spark_column_name(raw) == expected


@pytest.mark.parametrize(
    "path,expected",
    [
        (
            "/Volumes/uk_entity_mdm/bronze/raw_landing/BasicCompanyDataAsOneFile-2026-12-01.zip",
            date(2026, 12, 1),
        ),
        (
            "BasicCompanyDataAsOneFile-2026-12-01.csv",
            date(2026, 12, 1),
        ),
        (
            "/Volumes/x/20261201-0800-gleif-goldencopy-lei2-golden-copy.csv",
            date(2026, 12, 1),
        ),
        (
            "companies_house_basic_sample_5000.csv",
            None,
        ),
        (
            "gleif_lei2_sample_5000.csv",
            None,
        ),
    ],
)
def test_parse_snapshot_date_from_path(path: str, expected: date | None) -> None:
    assert parse_snapshot_date_from_path(path) == expected


def test_snapshot_date_string_from_path() -> None:
    assert (
        snapshot_date_string_from_path("BasicCompanyDataAsOneFile-2026-11-01.csv")
        == "2026-11-01"
    )
    assert snapshot_date_string_from_path("gleif_lei2_sample_5000.csv") is None
