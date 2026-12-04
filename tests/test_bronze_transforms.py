"""Local Spark tests for bronze DataFrame transforms."""

from __future__ import annotations

from pyspark.sql import Row, SparkSession

from utilities.bronze_transforms import (
    with_ingest_timestamp,
    with_sanitized_columns,
    with_snapshot_date,
)


def test_with_sanitized_columns_quotes_and_renames(spark: SparkSession) -> None:
    # Real-style headers: dotted CH/GLEIF names, a leading space, and a collision.
    df = spark.createDataFrame(
        [
            Row(
                **{
                    " CompanyNumber": "12345678",
                    "RegAddress.PostCode": "EC2A 4BX",
                    "Entity.LegalName": "Example Ltd",
                    "A.B": "first",
                    "A B": "second",
                }
            )
        ]
    )

    out = with_sanitized_columns(df)
    assert out.columns == [
        "CompanyNumber",
        "RegAddress_PostCode",
        "Entity_LegalName",
        "A_B",
        "A_B_2",
    ]

    row = out.collect()[0].asDict()
    assert row["CompanyNumber"] == "12345678"
    assert row["RegAddress_PostCode"] == "EC2A 4BX"
    assert row["Entity_LegalName"] == "Example Ltd"
    assert row["A_B"] == "first"
    assert row["A_B_2"] == "second"


def test_with_snapshot_date_and_ingest_timestamp(spark: SparkSession) -> None:
    df = spark.createDataFrame(
        [
            (
                "12345678",
                "/Volumes/uk_entity_mdm/bronze/raw_landing/"
                "BasicCompanyDataAsOneFile-2026-12-01.csv",
            ),
            (
                "87654321",
                "/Volumes/x/sample/companies_house_basic_sample_5000.csv",
            ),
        ],
        ["CompanyNumber", "_source_file"],
    )

    out = with_snapshot_date(with_ingest_timestamp(df))
    assert "_ingested_at" in out.columns
    assert "_snapshot_date" in out.columns

    rows = {r["CompanyNumber"]: r for r in out.collect()}
    assert rows["12345678"]["_snapshot_date"] == "2026-12-01"
    assert rows["87654321"]["_snapshot_date"] is None
    assert rows["12345678"]["_ingested_at"] is not None
