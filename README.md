# UK Entity Golden Record

Portfolio project for entity resolution / MDM on **Databricks Free Edition** (serverless-only).

Goal: match UK Companies House *Basic Company Data* to the GLEIF LEI golden copy (Level 1 now; Level 2 parent relationships later), and produce one golden record per entity with match evidence, data quality expectations, and lineage.

Bronze Auto Loader ingestion is in place, with GitHub Actions lint and unit tests. Silver, matching, and dbt come later.

## Problem statement

Organisations need a single, trustworthy view of legal entities across fragmented sources. Company registers, identifier utilities, and internal systems often disagree on names, addresses, status, and identifiers. Without a deliberate golden-record process, analytics, risk, KYC/KYB, and master data workflows double-count entities, miss relationships, and cannot explain why a survivor record was chosen.

Entity resolution (match, merge, survive) plus open identifier data such as the Legal Entity Identifier (LEI) is a practical way to build auditable golden records: every match decision carries evidence, every attribute has a survivorship rule, and lineage shows which source won.

## How the data works

Companies House publishes a monthly full snapshot of UK company basics (no official deltas). GLEIF publishes an LEI Golden Copy three times daily, with full files and change-only deltas. Many UK LEI records carry the Companies House number in the registration-authority fields, which is the first, deterministic match path; name and address matching covers the rest. Day 1 downloads the CH one-file zip and the GLEIF Level 1 full CSV (plus optional samples). Bronze loads those CSVs with Auto Loader ([docs/bronze-ingestion.md](docs/bronze-ingestion.md)). Planned next: GLEIF deltas into silver via `APPLY CHANGES` / SCD2, and monthly CH snapshot diffs. Source notes and glossary: [docs/data-sources.md](docs/data-sources.md).

## Target architecture

Planned stack: Unity Catalog, Auto Loader, Lakeflow declarative pipelines with expectations, Delta `MERGE` / `APPLY CHANGES` with SCD2, PySpark matching with blocking (Splink optional), survivorship, dbt-databricks for gold, Databricks Jobs, Asset Bundles, and GitHub Actions CI.

```mermaid
flowchart LR
  subgraph sources [Sources]
    CH["Companies House\nBasic Company Data"]
    GLEIF["GLEIF LEI\nGolden Copy L1"]
    PSC["CH PSC register\n(optional later)"]
  end

  subgraph uc [Unity Catalog]
    VOL["Managed volume\nbronze.raw_landing"]
    BRONZE["bronze"]
    SILVER["silver\n+ expectations\n+ SCD2"]
    MATCH["matching\n+ survivorship\n+ review queue"]
    GOLDEN["golden / gold"]
    DBT["dbt-databricks"]
  end

  CH --> VOL
  GLEIF --> VOL
  PSC -.-> VOL
  VOL --> BRONZE --> SILVER --> MATCH --> GOLDEN --> DBT
```

## Data sources and licences

| Source | What we use | Official access | Licence / reuse notes |
| --- | --- | --- | --- |
| Companies House | Free *Basic Company Data* monthly snapshot (`BasicCompanyDataAsOneFile-*.zip`) | [Bulk download](https://download.companieshouse.gov.uk/en_output.html), [data products](https://www.gov.uk/guidance/companies-house-data-products) | Public-register data: Companies House [imposes no reuse rules](https://www.gov.uk/guidance/companies-house-data-products); longer nuance in [docs/data-sources.md](docs/data-sources.md). |
| GLEIF | LEI Golden Copy Level 1 (`lei2`) full CSV zip | [Golden Copy download](https://www.gleif.org/en/lei-data/gleif-golden-copy/download-the-golden-copy), [publishes API](https://goldencopy.gleif.org/api/v2/golden-copies/publishes/lei2/latest.csv) | [CC0 1.0](https://creativecommons.org/publicdomain/zero/1.0/) per [LEI Data Terms of Use](https://www.gleif.org/en/meta/lei-data-terms-of-use). |
| Companies House PSC (optional, later) | PSC snapshot | [PSC data product](https://download.companieshouse.gov.uk/en_pscdata.html) | Same public-register reuse position as other CH register extracts. |

Field-level matching notes live in [docs/data-sources.md](docs/data-sources.md).

## Roadmap

- [x] **Day 1 setup** - gitignore, licence, README, data-sources doc, Asset Bundle skeleton, UC setup SQL, download script, placeholder folders
- [x] **Bronze ingestion** - Auto Loader / Lakeflow from the UC volume into bronze tables
- [ ] **Silver + expectations + SCD2** - standardise entities, data quality expectations, `APPLY CHANGES` / SCD2 history
- [ ] **Matching + survivorship + review queue** - blocking, match scores, survivor attributes, human review path
- [ ] **dbt gold + Job + OPTIMIZE** - dbt-databricks gold models, scheduled Job, table maintenance
- [x] **CI + docs** - GitHub Actions lint/tests (bundle validate in CI comes later with a Databricks token)

## Repository layout

```text
databricks.yml                 # Asset Bundle (dev default, prod placeholder)
resources/                     # Bundle resources (bronze pipeline)
.github/workflows/ci.yml       # GitHub Actions lint + pytest
requirements-dev.txt           # Local/CI pins (pytest, ruff, pyspark)
pyproject.toml                 # Ruff + pytest config
docs/data-sources.md           # Plain-language CH + GLEIF data notes
docs/bronze-ingestion.md       # Bronze Auto Loader deploy / run notes
docs/ci.md                     # What CI checks and how to run them locally
sql/setup/00_unity_catalog.sql # Catalog / schemas / volume
scripts/download_data.py       # CH + GLEIF download helper
scripts/extract_landing_zips.py# Unzip full landing files for Auto Loader
src/pipelines/                 # Lakeflow bronze ingestion (+ utilities/)
src/matching/                  # later: match + survivorship
dbt/                           # later: dbt-databricks project
tests/                         # unit tests (helpers + local Spark transforms)
data/                          # local downloads (gitignored)
```

## Getting started

Prerequisites: a Databricks workspace (Free Edition is fine), Python 3.10+, and permission to run SQL and use Unity Catalog volumes.

### 1. Install the Databricks CLI

```bash
curl -fsSL https://raw.githubusercontent.com/databricks/setup-cli/main/install.sh | sh
databricks -v
```

Or via package managers documented at [Databricks CLI installation](https://docs.databricks.com/aws/en/dev-tools/cli/install).

### 2. Authenticate

```bash
databricks auth login
```

Follow the browser / profile prompts for the workspace.

### 3. Validate the Asset Bundle

From the repo root:

```bash
databricks bundle validate
```

The Day 1 bundle defines name, variables, and `dev` / `prod` targets only. It does not deploy pipelines or jobs yet.

### 4. Run Unity Catalog setup SQL

1. Open `sql/setup/00_unity_catalog.sql`.
2. If `CREATE CATALOG` is not allowed on Free Edition, change `uk_entity_mdm` to the existing workspace catalog (same change in `databricks.yml` → `variables.catalog_name`).
3. Run the script in a SQL editor / warehouse attached to the workspace.

Expected result: `bronze`, `silver`, and `gold` schemas plus a managed volume `bronze.raw_landing` (path shaped like `/Volumes/<catalog>/bronze/raw_landing/`).

### 5. Download source files (use a sample for Day 1)

Full snapshots are large (hundreds of MiB each). For local development, request samples after download:

```bash
python scripts/download_data.py --sample 5000
```

Useful options:

```bash
python scripts/download_data.py --help
python scripts/download_data.py --out-dir data/raw --sample-dir data/sample --sample 1000
python scripts/download_data.py --skip-gleif          # Companies House only
python scripts/download_data.py --ch-url https://download.companieshouse.gov.uk/BasicCompanyDataAsOneFile-YYYY-MM-DD.zip
```

The script resolves the latest Companies House `BasicCompanyDataAsOneFile-*.zip` from the official listing (with a dated-filename fallback if the listing page is temporarily unavailable) and the latest GLEIF Level 1 CSV zip via the Golden Copy API.

### 6. Upload files to the Unity Catalog volume

CLI example (adjust the catalog name if it changed):

```bash
databricks fs cp --recursive data/raw/ dbfs:/Volumes/uk_entity_mdm/bronze/raw_landing/
# optional samples:
databricks fs cp --recursive data/sample/ dbfs:/Volumes/uk_entity_mdm/bronze/raw_landing/sample/
```

Files can also be uploaded through the workspace UI into the volume.

## Licence

Project source code is under the [MIT License](LICENSE), Copyright (c) 2026 Toby Nwuba. Upstream dataset licences are summarised in [Data sources and licences](#data-sources-and-licences); they are not replaced by the MIT grant.
