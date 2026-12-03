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

from utilities.bronze_transforms import (
    with_ingest_timestamp,
    with_sanitized_columns,
    with_snapshot_date,
)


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


def _with_source_file_from_metadata(df: DataFrame) -> DataFrame:
    """Attach `_source_file` from Auto Loader / Spark `_metadata.file_path`.

    Kept here (not in bronze_transforms) because local unit tests do not have
    `_metadata` on plain DataFrames; tests pass an explicit path column instead.
    """
    return df.withColumn("_source_file", F.col("_metadata.file_path"))


def _bronze_frame(path: str, path_glob: str) -> DataFrame:
    df = _read_csv_stream(path, path_glob)
    df = _with_source_file_from_metadata(df)
    df = with_ingest_timestamp(df)
    df = with_sanitized_columns(df)
    return with_snapshot_date(df)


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
