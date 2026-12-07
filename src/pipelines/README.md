Lakeflow pipeline sources live here.

## Bronze

- `bronze_ingestion.py` — Auto Loader CSV → `companies_house` / `gleif_lei`
- `utilities/bronze_helpers.py` — pure Python (sanitize, quote, snapshot date)
- `utilities/bronze_transforms.py` — local-testable PySpark transforms

See [docs/bronze-ingestion.md](../../docs/bronze-ingestion.md).

## Silver

- `silver_ingestion.py` — stream bronze → `companies_house_clean`
- `utilities/silver_helpers.py` — pure Python (company number, UK date, name, postcode)
- `utilities/silver_transforms.py` — column helpers + `clean_companies_house`

Deploy/run bronze first, then the silver pipeline (`resources/silver_ingestion.pipeline.yml`).
SCD2 history (`companies_house_history`) is a later step.
