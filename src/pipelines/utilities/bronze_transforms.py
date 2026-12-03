"""Pure PySpark DataFrame transforms for bronze (no pyspark.pipelines import).

These helpers are used by the Lakeflow pipeline and by local Spark unit tests.
"""

from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from utilities.bronze_helpers import (
    quote_spark_column_name,
    sanitize_column_names,
    snapshot_date_string_from_path,
)

# Columns the bronze pipeline adds before / during rename; leave them alone.
META_COLS = frozenset({"_source_file", "_ingested_at", "_snapshot_date"})


def quoted_col(name: str):
    """F.col(...) with backticks so dotted / spaced headers are not struct paths."""
    return F.col(quote_spark_column_name(name))


def with_sanitized_columns(
    df: DataFrame,
    preserve: frozenset[str] = META_COLS,
) -> DataFrame:
    """Rename source headers via sanitize_column_names; keep metadata columns."""
    data_cols = [c for c in df.columns if c not in preserve]
    renamed = sanitize_column_names(data_cols)
    rename_map = dict(zip(data_cols, renamed, strict=True))

    projections = []
    for original in df.columns:
        if original in preserve:
            projections.append(quoted_col(original))
            continue
        projections.append(quoted_col(original).alias(rename_map[original]))
    return df.select(*projections)


def with_ingest_timestamp(df: DataFrame) -> DataFrame:
    """Add `_ingested_at` as the current timestamp."""
    return df.withColumn("_ingested_at", F.current_timestamp())


def with_snapshot_date(df: DataFrame, source_file_col: str = "_source_file") -> DataFrame:
    """Add `_snapshot_date` by parsing the source file path column."""
    parse_udf = F.udf(snapshot_date_string_from_path, "string")
    return df.withColumn("_snapshot_date", parse_udf(quoted_col(source_file_col)))
