"""Silver Lakeflow pipeline: bronze Companies House -> cleaned streaming table.

Tables (published to the pipeline catalog/schema, default uk_entity_mdm.silver):
  - companies_house_clean

Configuration keys (set in resources/silver_ingestion.pipeline.yml):
  silver.companies_house_source  fully-qualified bronze table to stream

Helpers live under utilities/ (not listed as pipeline libraries). The pipeline
root_path is on sys.path so `from utilities...` works; see
https://docs.databricks.com/aws/en/ldp/import-workspace-files
"""

from __future__ import annotations

from pyspark import pipelines as dp
from pyspark.sql import DataFrame

from utilities.silver_transforms import clean_companies_house


def _conf(key: str, default: str) -> str:
    value = spark.conf.get(key, default)
    return value if value is not None and value != "" else default


@dp.table(
    name="companies_house_clean",
    comment=(
        "Silver Companies House: typed/standardised fields for matching and SCD2. "
        "Reads bronze only; invalid company numbers are dropped."
    ),
)
@dp.expect_or_drop(
    "valid_company_number",
    "company_number IS NOT NULL",
)
@dp.expect(
    "incorporation_date_parsed",
    "incorporation_date IS NOT NULL "
    "OR incorporation_date_raw IS NULL "
    "OR trim(incorporation_date_raw) = ''",
)
def companies_house_clean() -> DataFrame:
    source = _conf(
        "silver.companies_house_source",
        "uk_entity_mdm.bronze.companies_house",
    )
    return clean_companies_house(spark.readStream.table(source))
