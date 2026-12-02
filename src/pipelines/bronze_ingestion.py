"""Bronze Lakeflow pipeline: Auto Loader CSV -> streaming tables.

Tables (published to the pipeline catalog/schema, default uk_entity_mdm.bronze):
  - companies_house
  - gleif_lei

Configuration keys (set in resources/bronze_ingestion.pipeline.yml):
  bronze.companies_house_path  directory of CH CSV files
  bronze.companies_house_glob  filename glob (pathGlobFilter)
  bronze.gleif_lei_path         directory of GLEIF Level 1 CSV files
  bronze.gleif_lei_glob         filename glob (pathGlobFilter)

Default paths point at the Day 1 sample folder so a first run stays small.
Helpers live under utilities/ (not listed as pipeline libraries). The pipeline
root_path is on sys.path so `from utilities...` works; see
https://docs.databricks.com/aws/en/ldp/import-workspace-files
"""

from __future__ import annotations

from pyspark import pipelines as dp
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from utilities.bronze_helpers import (
    quote_spark_column_name,
    sanitize_column_name,
    snapshot_date_string_from_path,
)

_META_COLS = {"_source_file", "_ingested_at", "_snapshot_date"}


def _conf(key: str, default: str) -> str:
    value = spark.conf.get(key, default)
    return value if value is not None and value != "" else default


def _read_csv_stream(path: str, path_glob: str) -> DataFrame:
    reader = (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("header", "true")
        .option("cloudFiles.inferColumnTypes", "false")
        .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
        .option("rescuedDataColumn", "_rescued_data")
    )
    if path_glob:
        reader = reader.option("pathGlobFilter", path_glob)
    return reader.load(path)


def _col(name: str):
    """Reference a DataFrame column, quoting names that contain dots or spaces."""
    return F.col(quote_spark_column_name(name))


def _with_file_metadata(df: DataFrame) -> DataFrame:
    """Attach source path and ingest time before column rename (keeps _metadata).

    `_metadata.file_path` is intentional struct-field access, so it is not
    wrapped in quote_spark_column_name.
    """
    return df.withColumn("_source_file", F.col("_metadata.file_path")).withColumn(
        "_ingested_at", F.current_timestamp()
    )


def _with_sanitized_columns(df: DataFrame) -> DataFrame:
    """Rename source headers; leave bronze metadata columns untouched."""
    seen: dict[str, int] = {}
    projections = []
    for original in df.columns:
        if original in _META_COLS:
            projections.append(_col(original))
            continue
        base = sanitize_column_name(original)
        count = seen.get(base, 0) + 1
        seen[base] = count
        renamed = base if count == 1 else f"{base}_{count}"
        projections.append(_col(original).alias(renamed))
    return df.select(*projections)


def _with_snapshot_date(df: DataFrame) -> DataFrame:
    parse_udf = F.udf(snapshot_date_string_from_path, "string")
    return df.withColumn("_snapshot_date", parse_udf(_col("_source_file")))


def _bronze_frame(path: str, path_glob: str) -> DataFrame:
    return _with_snapshot_date(
        _with_sanitized_columns(_with_file_metadata(_read_csv_stream(path, path_glob)))
    )


@dp.table(
    name="companies_house",
    comment="Bronze Companies House Basic Company Data (raw CSV via Auto Loader)",
)
@dp.expect(
    "company_number_present",
    "CompanyNumber IS NOT NULL AND trim(CompanyNumber) <> ''",
)
def companies_house() -> DataFrame:
    path = _conf(
        "bronze.companies_house_path",
        "/Volumes/uk_entity_mdm/bronze/raw_landing/sample",
    )
    glob = _conf("bronze.companies_house_glob", "companies_house_basic_sample_*.csv")
    return _bronze_frame(path, glob)


@dp.table(
    name="gleif_lei",
    comment="Bronze GLEIF LEI Level 1 golden copy (raw CSV via Auto Loader)",
)
@dp.expect(
    "lei_present",
    "LEI IS NOT NULL AND trim(LEI) <> ''",
)
def gleif_lei() -> DataFrame:
    path = _conf(
        "bronze.gleif_lei_path",
        "/Volumes/uk_entity_mdm/bronze/raw_landing/sample",
    )
    glob = _conf("bronze.gleif_lei_glob", "gleif_lei2_sample_*.csv")
    return _bronze_frame(path, glob)
