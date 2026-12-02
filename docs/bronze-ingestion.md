# Bronze ingestion

How raw Companies House and GLEIF files land in Unity Catalog bronze tables.

## What bronze is

Bronze is the first lakehouse layer: keep the source close to how it arrived, add only light tracking columns, and do not clean or match yet. Silver (standardise, SCD2) and matching stay for later work.

## What this pipeline does

A Lakeflow declarative pipeline (`uk-entity-bronze-ingestion`) uses Auto Loader (`cloudFiles`) to watch a folder of CSV files and append new rows into two streaming tables:

| Table | Default source (samples) |
| --- | --- |
| `uk_entity_mdm.bronze.companies_house` | `/Volumes/uk_entity_mdm/bronze/raw_landing/sample/companies_house_basic_sample_*.csv` |
| `uk_entity_mdm.bronze.gleif_lei` | `/Volumes/uk_entity_mdm/bronze/raw_landing/sample/gleif_lei2_sample_*.csv` |

Auto Loader tracks which files it has already seen, so re-runs pick up new files instead of blindly reloading everything.

## Why zip files are not the Auto Loader input

Auto Loader does not read `.zip` archives as CSV. The Day 1 download script leaves full archives in `raw_landing/` and small CSV samples in `raw_landing/sample/`.

**Default (this PR):** the pipeline points at the sample folder so the first deploy stays cheap.

**Full files later:** run `scripts/extract_landing_zips.py` on Databricks (it can see `/Volumes/...`), which writes:

```text
/Volumes/uk_entity_mdm/bronze/raw_landing/extracted/companies_house/*.csv
/Volumes/uk_entity_mdm/bronze/raw_landing/extracted/gleif_lei/*.csv
```

Then set the path variables to those folders (see below) and redeploy.

## Column names and metadata

Companies House CSV headers often contain dots (`RegAddress.PostCode`) and sometimes a leading space after a comma. Before write, each header is:

1. trimmed
2. given `_` instead of `.` or spaces
3. de-duplicated if two headers collapse to the same name

Examples: `CompanyNumber` stays `CompanyNumber`; `RegAddress.PostCode` becomes `RegAddress_PostCode`.

Extra columns on every bronze row:

| Column | Meaning |
| --- | --- |
| `_ingested_at` | Timestamp when the pipeline processed the row |
| `_source_file` | File path from `_metadata.file_path` |
| `_snapshot_date` | Date parsed from the file name when possible (CH `BasicCompanyDataAsOneFile-YYYY-MM-DD`, GLEIF `YYYYMMDD-HHMM-...gleif...`); sample file names have no date, so this stays null |
| `_rescued_data` | Auto Loader rescued column for malformed fields |

Light **warn-only** expectations: `CompanyNumber` present on `companies_house`, `LEI` present on `gleif_lei`. Rows are not dropped.

## Deploy and run

From the repo root, with Databricks CLI auth already set (`databricks auth login`):

```bash
databricks bundle validate
databricks bundle deploy -t dev
databricks bundle run bronze_ingestion -t dev
```

Development mode prefixes the pipeline display name with `[dev <user>]`. The tables still publish to catalog/schema `uk_entity_mdm.bronze` as configured.

## Check row counts

In a SQL warehouse or notebook:

```sql
SELECT 'companies_house' AS table_name, count(*) AS row_count
FROM uk_entity_mdm.bronze.companies_house
UNION ALL
SELECT 'gleif_lei', count(*)
FROM uk_entity_mdm.bronze.gleif_lei;
```

Sample inputs from `download_data.py --sample 5000` are 5,000 data rows each (plus header). Do not treat that as a quality metric; it is only the sample size you requested.

## Switch from sample to full files

1. Confirm full zips are in `/Volumes/uk_entity_mdm/bronze/raw_landing/`.
2. On Databricks, run `scripts/extract_landing_zips.py` against that landing directory.
3. Point the bundle at the extracted folders, for example:

```bash
databricks bundle deploy -t dev \
  --var="companies_house_path=/Volumes/uk_entity_mdm/bronze/raw_landing/extracted/companies_house" \
  --var="companies_house_glob=*.csv" \
  --var="gleif_lei_path=/Volumes/uk_entity_mdm/bronze/raw_landing/extracted/gleif_lei" \
  --var="gleif_lei_glob=*.csv"
```

Or change the defaults under `targets.dev.variables` / `targets.prod.variables` in `databricks.yml`. The `prod` target already defaults to the extracted paths.

4. Run again. For a clean reload after changing inputs, use a full refresh in the pipeline UI or:

```bash
databricks bundle run bronze_ingestion -t dev --full-refresh
```

(Confirm the exact full-refresh flag with `databricks bundle run --help` for your CLI version.)

## Local helper tests

```bash
python -m pytest tests/test_bronze_helpers.py
```
