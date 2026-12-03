Bronze Lakeflow pipeline sources live here.

- `bronze_ingestion.py` is the pipeline transformation (listed in the bundle libraries).
- `utilities/bronze_helpers.py` is pure Python helpers (sanitize, quote, snapshot date).
- `utilities/bronze_transforms.py` is local-testable PySpark DataFrame transforms (no `pyspark.pipelines`).

See [docs/bronze-ingestion.md](../../docs/bronze-ingestion.md) for deploy and run steps.
