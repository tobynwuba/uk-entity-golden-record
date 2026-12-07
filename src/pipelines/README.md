Lakeflow pipeline sources live here.

## Bronze

- `bronze_ingestion.py` — Auto Loader CSV → `companies_house` / `gleif_lei`
- `utilities/bronze_helpers.py` — pure Python (sanitize, quote, snapshot date)
- `utilities/bronze_transforms.py` — local-testable PySpark transforms

See [docs/bronze-ingestion.md](../../docs/bronze-ingestion.md).

## Silver

- `silver_ingestion.py` — stream bronze → `companies_house_clean` → SCD2 `companies_house_history`
- `utilities/silver_helpers.py` — pure Python (company number, UK date, name, postcode)
- `utilities/silver_transforms.py` — column helpers + `clean_companies_house`

Deploy/run bronze first, then the silver pipeline (`resources/silver_ingestion.pipeline.yml`).

History uses `create_auto_cdc_flow` with `keys=["company_number"]`,
`sequence_by="_sequence_date"`, and `stored_as_scd_type="2"`. Active versions have
`__END_AT IS NULL`. Monthly snapshot delete detection (`create_auto_cdc_from_snapshot_flow`)
can be added later if needed.
