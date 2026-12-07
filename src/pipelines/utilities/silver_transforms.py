"""Pure PySpark column transforms for silver (no pyspark.pipelines import).

These helpers are used by the Lakeflow pipeline and by local Spark unit tests.
"""

from __future__ import annotations

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F


def normalise_company_number_col(col: Column | str) -> Column:
    """Spark equivalent of silver_helpers.normalise_company_number.

    Trim + upper; left-pad digit-only 1–7 char values to 8; accept exactly
    8 alphanumeric chars; otherwise null.
    """
    raw = F.col(col) if isinstance(col, str) else col
    trimmed = F.trim(raw)
    upper = F.upper(trimmed)
    return (
        F.when(raw.isNull() | (trimmed == F.lit("")), F.lit(None).cast("string"))
        .when(upper.rlike(r"^[0-9]{1,7}$"), F.lpad(upper, 8, "0"))
        .when(upper.rlike(r"^[A-Z0-9]{8}$"), upper)
        .otherwise(F.lit(None).cast("string"))
    )


def is_valid_company_number_col(col: Column | str) -> Column:
    """Boolean column: true when normalise_company_number_col is not null."""
    return normalise_company_number_col(col).isNotNull()


def parse_uk_date_col(col: Column | str) -> Column:
    """Spark equivalent of silver_helpers.parse_uk_date (dd/MM/yyyy -> DATE).

    Only strings matching dd/MM/yyyy are passed to to_date. That avoids Spark's
    default EXCEPTION timeParserPolicy aborting the job on near-misses like
    '16/11/20'. Invalid calendar dates (e.g. 31/02/2019) still become null.
    """
    raw = F.col(col) if isinstance(col, str) else col
    trimmed = F.trim(raw)
    return (
        F.when(trimmed.rlike(r"^\d{2}/\d{2}/\d{4}$"), F.to_date(trimmed, "dd/MM/yyyy"))
        .otherwise(F.lit(None).cast("date"))
    )


def _collapse_whitespace(col: Column) -> Column:
    """Trim and replace any internal whitespace run with a single space."""
    return F.regexp_replace(F.trim(col), r"\s+", " ")


def normalise_name_col(col: Column | str) -> Column:
    """Spark equivalent of silver_helpers.normalise_name."""
    raw = F.col(col) if isinstance(col, str) else col
    collapsed = _collapse_whitespace(raw)
    return F.when(raw.isNull() | (collapsed == F.lit("")), F.lit(None).cast("string")).otherwise(
        collapsed
    )


def name_match_key_col(col: Column | str) -> Column:
    """Spark equivalent of silver_helpers.name_match_key."""
    return F.upper(normalise_name_col(col))


def normalise_postcode_col(col: Column | str) -> Column:
    """Spark equivalent of silver_helpers.normalise_postcode."""
    raw = F.col(col) if isinstance(col, str) else col
    collapsed = F.upper(_collapse_whitespace(raw))
    return F.when(raw.isNull() | (collapsed == F.lit("")), F.lit(None).cast("string")).otherwise(
        collapsed
    )


def sequence_date_col(
    snapshot_date_col: Column | str = "_snapshot_date",
    ingested_at_col: Column | str = "_ingested_at",
) -> Column:
    """SCD2 ordering date: coalesce(snapshot_date, to_date(ingested_at))."""
    snapshot = (
        F.col(snapshot_date_col) if isinstance(snapshot_date_col, str) else snapshot_date_col
    )
    ingested = F.col(ingested_at_col) if isinstance(ingested_at_col, str) else ingested_at_col
    # Bronze stores _snapshot_date as a string (ISO) or null for samples.
    snapshot_as_date = F.to_date(snapshot)
    return F.coalesce(snapshot_as_date, F.to_date(ingested))


def clean_companies_house(df: DataFrame) -> DataFrame:
    """Project bronze Companies House into the silver clean column contract.

    Keeps raw values alongside cleaned fields where cleaning can lose
    information. Does not drop rows — the pipeline applies expect_or_drop.
    """
    return df.select(
        F.col("CompanyNumber").alias("company_number_raw"),
        normalise_company_number_col("CompanyNumber").alias("company_number"),
        F.col("CompanyName").alias("company_name_raw"),
        normalise_name_col("CompanyName").alias("company_name"),
        name_match_key_col("CompanyName").alias("company_name_match"),
        F.col("CompanyCategory").alias("company_category_raw"),
        normalise_name_col("CompanyCategory").alias("company_category"),
        F.col("CompanyStatus").alias("company_status_raw"),
        normalise_name_col("CompanyStatus").alias("company_status"),
        normalise_name_col("RegAddress_AddressLine1").alias("address_line_1"),
        normalise_name_col("RegAddress_AddressLine2").alias("address_line_2"),
        normalise_name_col("RegAddress_PostTown").alias("post_town"),
        normalise_name_col("RegAddress_County").alias("county"),
        normalise_name_col("RegAddress_Country").alias("country"),
        F.col("RegAddress_PostCode").alias("postcode_raw"),
        normalise_postcode_col("RegAddress_PostCode").alias("postcode"),
        normalise_name_col("CountryOfOrigin").alias("country_of_origin"),
        F.col("IncorporationDate").alias("incorporation_date_raw"),
        parse_uk_date_col("IncorporationDate").alias("incorporation_date"),
        F.col("DissolutionDate").alias("dissolution_date_raw"),
        parse_uk_date_col("DissolutionDate").alias("dissolution_date"),
        F.trim(F.col("URI")).alias("uri"),
        normalise_name_col("SICCode_SicText_1").alias("sic_text_1"),
        normalise_name_col("PreviousName_1_CompanyName").alias("previous_name_1"),
        F.col("_source_file"),
        F.col("_ingested_at"),
        F.col("_snapshot_date"),
        sequence_date_col().alias("_sequence_date"),
    )
