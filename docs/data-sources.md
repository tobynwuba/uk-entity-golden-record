# Data sources explained

Plain-language notes on the two public datasets this project starts with, and how they fit an MDM / golden-record workflow. Schedules and formats below are taken from official GLEIF and Companies House pages (linked inline). Matching and pipelines are still planned, not built.

## What GLEIF and an LEI are

GLEIF (Global Legal Entity Identifier Foundation) runs the public Global LEI Index: a worldwide directory of Legal Entity Identifiers. An LEI is a 20-character code that uniquely identifies a legal entity in financial and regulatory use. Each LEI record carries reference data such as the legal name, addresses, status, and a link back to the local registration authority that knows the entity under a national ID.

That registration-authority link is why LEI data is useful here. In the Level 1 CSV, `Entity.RegistrationAuthority.RegistrationAuthorityID` names the register (for Companies House: `RA000585` England and Wales, `RA000586` Northern Ireland, `RA000587` Scotland, per the [GLEIF Registration Authorities List](https://www.gleif.org/en/lei-data/code-lists/gleif-registration-authorities-list) and [LEI linking page](https://www.gleif.org/en/lei-data/lei-linking-to-registration-authorities)), and `Entity.RegistrationAuthority.RegistrationAuthorityEntityID` holds the entity's ID at that register. For UK companies on the Companies House register, that ID is typically the company number, which supports a deterministic join to Companies House `CompanyNumber` before any fuzzy name matching.

## How the GLEIF Golden Copy is published

Official overview: [GLEIF Golden Copy and Delta Files](https://www.gleif.org/en/lei-data/gleif-golden-copy/). Download page: [Download the Golden Copy](https://www.gleif.org/en/lei-data/gleif-golden-copy/download-the-golden-copy).

**Cadence.** GLEIF publishes three Golden Copy sets per day, documented as **02:00, 10:00, and 18:00 UTC**.

**Full files vs deltas.** Each publish includes a full Golden Copy (complete LEI population in that dataset) plus four delta files that contain only new or changed records since a Golden Copy published:

| Delta window (GLEIF docs) | API / file naming (publishes API) |
| --- | --- |
| Eight hours earlier | `IntraDay` |
| 24 hours earlier | `LastDay` |
| Seven days earlier | `LastWeek` |
| One month (31 days) earlier | `LastMonth` |

Deltas are the natural change feed after an initial full load. Full-file and delta downloads are available as **CSV, XML, and JSON** (unlike Concatenated Files, which GLEIF documents as XML-only on the same overview page).

**Three Golden Copy datasets** (Common Data File families):

| Dataset | Common name | Answers |
| --- | --- | --- |
| Level 1 LEI-CDF | `lei2` in the publishes API | Who is who (LEI + entity reference data) |
| Level 2 RR-CDF | `rr` | Who owns whom (direct / ultimate parent relationships where parents have LEIs) |
| Level 2 reporting exceptions | `repex` | Why parent relationships were not reported |

This repo's Day 1 download uses Level 1 full CSV only. Level 2 and deltas are planned for later phases.

## How Companies House Basic Company Data is published

Official product notes: [Companies House data products](https://www.gov.uk/guidance/companies-house-data-products). Bulk files: [download.companieshouse.gov.uk/en_output.html](https://download.companieshouse.gov.uk/en_output.html). Field sizes: [Free Data Product field list (PDF)](https://resources.companieshouse.gov.uk/toolsToHelp/pdf/freeDataProductDataset.pdf).

Companies House publishes a **free monthly full snapshot** of basic information for live companies on the public register (CSV inside zip). The snapshot is compiled up to the end of the previous month and released within five working days of month end. There is a single-file zip (`BasicCompanyDataAsOneFile-YYYY-MM-DD.zip`) and a multi-part split of the same snapshot. **There is no official delta product** for this dataset, so inserts/updates/deletes have to be derived by comparing successive monthly snapshots.

## How this project will use each source (planned)

Not built yet. Intended pattern:

1. **Initial full load** of Companies House one-file CSV and GLEIF Level 1 full CSV into a Unity Catalog volume, then into **bronze**.
2. **GLEIF ongoing:** land Golden Copy **delta** files and apply them into **silver** with Lakeflow / Delta `APPLY CHANGES` and **SCD2** history (natural CDC).
3. **Companies House ongoing:** land each new monthly full snapshot, **diff against the previous snapshot**, and apply the derived changes into silver (again with SCD2).
4. **Matching:** prefer deterministic joins on Companies House number via GLEIF registration-authority fields; fall back to blocked / scored name+address matching where the ID join is missing.
5. **Later:** GLEIF Level 2 (`rr` / `repex`) for ownership context; optional Companies House PSC snapshot.

## What this repo downloads today

Via `scripts/download_data.py`:

| File | Source | Status |
| --- | --- | --- |
| Latest `BasicCompanyDataAsOneFile-*.zip` | Companies House | Downloaded on Day 1 |
| Latest Level 1 (`lei2`) Golden Copy **full** CSV zip | GLEIF publishes API | Downloaded on Day 1 |
| GLEIF Level 1 deltas | GLEIF | Later |
| GLEIF Level 2 `rr` / `repex` | GLEIF | Later |
| Companies House PSC snapshot | Companies House | Optional later |

Optional `--sample N` writes smaller CSV extracts for local development after the full archives download.

## Key fields for matching

Column names below come from a live Companies House part CSV header (December 2026 snapshot) and a live GLEIF Level 1 CSV header. Strip whitespace from CH headers when reading (some columns arrive with a leading space after the comma). Official CH field definitions: [Free Data Product PDF](https://resources.companieshouse.gov.uk/toolsToHelp/pdf/freeDataProductDataset.pdf). GLEIF RA codes: [Registration Authorities List](https://www.gleif.org/en/lei-data/code-lists/gleif-registration-authorities-list).

| Role | Companies House | GLEIF Level 1 CSV |
| --- | --- | --- |
| Primary local ID | `CompanyNumber` | `Entity.RegistrationAuthority.RegistrationAuthorityEntityID` (when RA is Companies House) |
| Which register | (implied: Companies House bulk file) | `Entity.RegistrationAuthority.RegistrationAuthorityID` (`RA000585` / `RA000586` / `RA000587`) |
| Global ID | (none in this file) | `LEI` |
| Legal / registered name | `CompanyName` | `Entity.LegalName` |
| Prior names | `PreviousName_1.CompanyName` … `PreviousName_10.CompanyName` | `Entity.OtherEntityNames.*` (when present) |
| Status | `CompanyStatus` | `Entity.EntityStatus`, `Registration.RegistrationStatus` |
| Address | `RegAddress.AddressLine1`, `RegAddress.AddressLine2`, `RegAddress.PostTown`, `RegAddress.County`, `RegAddress.Country`, `RegAddress.PostCode` | `Entity.LegalAddress.FirstAddressLine`, `Entity.LegalAddress.AdditionalAddressLine.*`, `Entity.LegalAddress.City`, `Entity.LegalAddress.Region`, `Entity.LegalAddress.Country`, `Entity.LegalAddress.PostalCode` |
| Country / origin | `CountryOfOrigin`, `RegAddress.Country` | `Entity.LegalAddress.Country` |
| Incorporation / creation | `IncorporationDate` | `Entity.EntityCreationDate` |
| Stable web ID | `URI` | (LEI itself; plus RA link fields above) |

Fuzzy matching (when the ID join is absent) will mainly use normalised name + address + country, with blocking on country / postcode / name prefixes. That logic is not implemented in this PR.

## Licence and reuse (short)

- **Companies House public-register extracts:** Companies House [imposes no rules or requirements](https://www.gov.uk/guidance/companies-house-data-products) on how public-register information is used. Material *produced by* Companies House (guidance, website copy, and similar) is generally Crown copyright under the [Open Government Licence v3.0](https://www.nationalarchives.gov.uk/doc/open-government-licence/version/3/), which is a separate point from the register extract itself. See also [public task, copyright and Crown copyright](https://www.gov.uk/government/publications/companies-house-accreditation-to-information-fair-traders-scheme/public-task-copyright-and-crown-copyright). Reusers remain responsible for data protection and third-party rights.
- **GLEIF LEI data** via the Access Service: [CC0 1.0 Universal](https://creativecommons.org/publicdomain/zero/1.0/), per the [LEI Data Terms of Use](https://www.gleif.org/en/meta/lei-data-terms-of-use).

## Glossary

| Term | Meaning here |
| --- | --- |
| **Golden record** | The single survivor entity record chosen after matching and survivorship, with evidence of how it was built. |
| **Entity resolution** | Finding records that refer to the same real-world entity and linking or merging them. |
| **Blocking** | Cheap pre-filter (for example same country or postcode) so the matcher only compares likely pairs. |
| **Survivorship** | Rules that pick which source wins for each attribute on the golden record. |
| **SCD2** | Slowly Changing Dimension type 2: keep history with effective-from / effective-to (or equivalent) versions of a row. |
| **CDC** | Change data capture: process inserts/updates/deletes as a change stream instead of reloading everything. |
| **Bronze / silver / gold** | Medallion-style layers: raw landings (bronze), cleaned and historised entities (silver), consumer-ready golden / analytic tables (gold). |
