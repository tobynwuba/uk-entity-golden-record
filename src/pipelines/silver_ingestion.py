"""Silver Lakeflow pipeline: bronze Companies House -> clean + SCD2 history.

Tables (published to the pipeline catalog/schema, default uk_entity_mdm.silver):
  - companies_house_clean
  - companies_house_history

Configuration keys (set in resources/silver_ingestion.pipeline.yml):
  silver.companies_house_source  fully-qualified bronze table to stream

Helpers live under utilities/ (not listed as pipeline libraries). The pipeline
root_path is on sys.path so `from utilities...` works; see
https://docs.databricks.com/aws/en/ldp/import-workspace-files

SCD2 history uses create_auto_cdc_flow with sequence_by=_sequence_date
(coalesce of bronze _snapshot_date and to_date(_ingested_at)). Lineage
columns are stored but do not open a new version by themselves.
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


dp.create_streaming_table(
    name="companies_house_history",
    comment=(
        "SCD2 history of Companies House silver entities. "
        "Versions are keyed by company_number and ordered by _sequence_date; "
        "Lakeflow adds __START_AT / __END_AT."
    ),
)

dp.create_auto_cdc_flow(
    target="companies_house_history",
    source="companies_house_clean",
    keys=["company_number"],
    sequence_by="_sequence_date",
    stored_as_scd_type="2",
    # Ordering column becomes __START_AT / __END_AT; do not also store it.
    except_column_list=["_sequence_date"],
    # Keep lineage on the row, but do not open a new version when only these change.
    track_history_except_column_list=[
        "_ingested_at",
        "_source_file",
        "_snapshot_date",
    ],
)
