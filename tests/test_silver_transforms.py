"""Local Spark tests for silver DataFrame transforms."""

from __future__ import annotations

from datetime import date, datetime

from pyspark.sql import SparkSession

from utilities.silver_transforms import (
    clean_companies_house,
    is_valid_company_number_col,
    name_match_key_col,
    normalise_company_number_col,
    normalise_name_col,
    normalise_postcode_col,
    parse_uk_date_col,
)


def test_normalise_company_number_col(spark: SparkSession) -> None:
    df = spark.createDataFrame(
        [
            ("08209948",),
            ("8230688",),
            ("sc606050",),
            (" 08209948 ",),
            (None,),
            ("",),
            (" LONGFIELD ROAD",),
            ('"CONSERVATIVE WORKING MEN\'S CLUB LIMITED"""',),
            ('" LIMITED"""',),
            ('" THE FRAUDSTER & HIS LORDSHIP PUBLICATIONS"""" LTD"""',),
            ("SC60605",),
        ],
        ["CompanyNumber"],
    )

    out = df.select(
        "CompanyNumber",
        normalise_company_number_col("CompanyNumber").alias("company_number"),
        is_valid_company_number_col("CompanyNumber").alias("is_valid"),
    )
    rows = {r["CompanyNumber"]: r for r in out.collect()}

    assert rows["08209948"]["company_number"] == "08209948"
    assert rows["8230688"]["company_number"] == "08230688"
    assert rows["sc606050"]["company_number"] == "SC606050"
    assert rows[" 08209948 "]["company_number"] == "08209948"
    assert rows[None]["company_number"] is None
    assert rows[""]["company_number"] is None
    assert rows[" LONGFIELD ROAD"]["company_number"] is None
    assert rows['"CONSERVATIVE WORKING MEN\'S CLUB LIMITED"""']["company_number"] is None
    assert rows['" LIMITED"""']["company_number"] is None
    assert (
        rows['" THE FRAUDSTER & HIS LORDSHIP PUBLICATIONS"""" LTD"""']["company_number"]
        is None
    )
    assert rows["SC60605"]["company_number"] is None

    assert rows["08209948"]["is_valid"] is True
    assert rows["8230688"]["is_valid"] is True
    assert rows[" LONGFIELD ROAD"]["is_valid"] is False
    assert rows[None]["is_valid"] is False


def test_parse_uk_date_col(spark: SparkSession) -> None:
    df = spark.createDataFrame(
        [
            ("16/11/2020",),
            ("04/05/2005",),
            (" 04/05/2005 ",),
            (None,),
            ("",),
            ("2020-11-16",),
            ("31/02/2019",),
            ("16/11/20",),
        ],
        ["IncorporationDate"],
    )

    out = df.select(
        "IncorporationDate",
        parse_uk_date_col("IncorporationDate").alias("incorporation_date"),
    )
    rows = {r["IncorporationDate"]: r for r in out.collect()}

    assert rows["16/11/2020"]["incorporation_date"] == date(2020, 11, 16)
    assert rows["04/05/2005"]["incorporation_date"] == date(2005, 5, 4)
    assert rows[" 04/05/2005 "]["incorporation_date"] == date(2005, 5, 4)
    assert rows[None]["incorporation_date"] is None
    assert rows[""]["incorporation_date"] is None
    assert rows["2020-11-16"]["incorporation_date"] is None
    assert rows["31/02/2019"]["incorporation_date"] is None
    assert rows["16/11/20"]["incorporation_date"] is None


def test_normalise_name_and_match_key_col(spark: SparkSession) -> None:
    df = spark.createDataFrame(
        [
            ("Example Ltd",),
            ("  Example   Ltd  ",),
            (None,),
            ("",),
        ],
        ["CompanyName"],
    )

    out = df.select(
        "CompanyName",
        normalise_name_col("CompanyName").alias("company_name"),
        name_match_key_col("CompanyName").alias("company_name_match"),
    )
    rows = {r["CompanyName"]: r for r in out.collect()}

    assert rows["Example Ltd"]["company_name"] == "Example Ltd"
    assert rows["Example Ltd"]["company_name_match"] == "EXAMPLE LTD"
    assert rows["  Example   Ltd  "]["company_name"] == "Example Ltd"
    assert rows["  Example   Ltd  "]["company_name_match"] == "EXAMPLE LTD"
    assert rows[None]["company_name"] is None
    assert rows[None]["company_name_match"] is None
    assert rows[""]["company_name"] is None
    assert rows[""]["company_name_match"] is None


def test_normalise_postcode_col(spark: SparkSession) -> None:
    df = spark.createDataFrame(
        [
            ("EC2A 4BX",),
            ("ec2a 4bx",),
            ("  ec2a   4bx ",),
            ("HG11ND",),
            (None,),
            ("",),
        ],
        ["RegAddress_PostCode"],
    )

    out = df.select(
        "RegAddress_PostCode",
        normalise_postcode_col("RegAddress_PostCode").alias("postcode"),
    )
    rows = {r["RegAddress_PostCode"]: r for r in out.collect()}

    assert rows["EC2A 4BX"]["postcode"] == "EC2A 4BX"
    assert rows["ec2a 4bx"]["postcode"] == "EC2A 4BX"
    assert rows["  ec2a   4bx "]["postcode"] == "EC2A 4BX"
    assert rows["HG11ND"]["postcode"] == "HG11ND"
    assert rows[None]["postcode"] is None
    assert rows[""]["postcode"] is None


def test_clean_companies_house(spark: SparkSession) -> None:
    from pyspark.sql.types import StringType, StructField, StructType, TimestampType

    ingested = datetime(2026, 12, 4, 12, 0, 0)
    schema = StructType(
        [
            StructField("CompanyNumber", StringType(), True),
            StructField("CompanyName", StringType(), True),
            StructField("CompanyCategory", StringType(), True),
            StructField("CompanyStatus", StringType(), True),
            StructField("RegAddress_AddressLine1", StringType(), True),
            StructField("RegAddress_AddressLine2", StringType(), True),
            StructField("RegAddress_PostTown", StringType(), True),
            StructField("RegAddress_County", StringType(), True),
            StructField("RegAddress_Country", StringType(), True),
            StructField("RegAddress_PostCode", StringType(), True),
            StructField("CountryOfOrigin", StringType(), True),
            StructField("IncorporationDate", StringType(), True),
            StructField("DissolutionDate", StringType(), True),
            StructField("URI", StringType(), True),
            StructField("SICCode_SicText_1", StringType(), True),
            StructField("PreviousName_1_CompanyName", StringType(), True),
            StructField("_source_file", StringType(), True),
            StructField("_ingested_at", TimestampType(), True),
            StructField("_snapshot_date", StringType(), True),
        ]
    )
    df = spark.createDataFrame(
        [
            (
                "8230688",
                "  Example   Ltd  ",
                "Private Limited Company",
                "Active",
                "1 High Street",
                None,
                "London",
                None,
                "England",
                "ec2a  4bx",
                "United Kingdom",
                "16/11/2020",
                None,
                " http://example/08230688 ",
                "62020 - IT",
                None,
                "/Volumes/x/companies_house_basic_sample_5000.csv",
                ingested,
                None,
            ),
            (
                " LONGFIELD ROAD",
                "Junk Row",
                "Private Limited Company",
                "LS28 7DG",
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                "not-a-date",
                "",
                None,
                None,
                None,
                "/Volumes/x/companies_house_basic_sample_5000.csv",
                ingested,
                None,
            ),
        ],
        schema,
    )

    out = clean_companies_house(df)
    rows = {r["company_number_raw"]: r for r in out.collect()}

    good = rows["8230688"]
    assert good["company_number"] == "08230688"
    assert good["company_name"] == "Example Ltd"
    assert good["company_name_match"] == "EXAMPLE LTD"
    assert good["postcode"] == "EC2A 4BX"
    assert good["incorporation_date"].isoformat() == "2020-11-16"
    assert good["dissolution_date"] is None
    assert good["uri"] == "http://example/08230688"
    assert good["_sequence_date"].isoformat() == "2026-12-04"

    junk = rows[" LONGFIELD ROAD"]
    assert junk["company_number"] is None
    assert junk["company_status"] == "LS28 7DG"
    assert junk["incorporation_date"] is None
    assert junk["_sequence_date"].isoformat() == "2026-12-04"
