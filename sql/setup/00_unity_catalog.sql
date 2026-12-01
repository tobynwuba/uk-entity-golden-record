-- Unity Catalog bootstrap for the UK entity golden record project.
-- Day 1: create catalog (when allowed), bronze/silver/gold schemas, and a
-- managed volume for raw source files.
--
-- Free Edition note:
--   Creating a new catalog may not be permitted. If CREATE CATALOG fails,
--   set catalog_name below to your existing workspace catalog and re-run
--   only the schema and volume statements. Keep the same name in
--   databricks.yml (variables.catalog_name).

-- >>> Change this if you cannot create a new catalog on Free Edition.
CREATE CATALOG IF NOT EXISTS uk_entity_mdm
COMMENT 'UK entity resolution / golden record project catalog';

USE CATALOG uk_entity_mdm;

CREATE SCHEMA IF NOT EXISTS bronze
COMMENT 'Bronze layer: raw ingested Companies House and GLEIF files/tables';

CREATE SCHEMA IF NOT EXISTS silver
COMMENT 'Silver layer: cleaned, standardised entities with expectations and SCD2 history';

CREATE SCHEMA IF NOT EXISTS gold
COMMENT 'Gold layer: survivor golden records, match evidence, and dbt-facing models';

-- Managed volume for landing raw downloads (zip/csv) before Auto Loader / pipelines.
CREATE VOLUME IF NOT EXISTS bronze.raw_landing
COMMENT 'Raw landing zone for Companies House Basic Company Data and GLEIF LEI golden copy files';

-- Helpful path reminder (Unity Catalog Volume):
-- /Volumes/uk_entity_mdm/bronze/raw_landing/
