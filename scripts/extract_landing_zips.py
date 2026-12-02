#!/usr/bin/env python3
"""Extract Companies House / GLEIF zip archives on a Databricks volume.

Auto Loader reads CSV (and similar) files, not zip containers. Run this on a
Databricks cluster or serverless notebook that can see Unity Catalog volumes,
after the Day 1 downloads are in bronze.raw_landing.

Default layout written:

  /Volumes/<catalog>/bronze/raw_landing/extracted/companies_house/*.csv
  /Volumes/<catalog>/bronze/raw_landing/extracted/gleif_lei/*.csv

Then point the bronze pipeline configuration at those folders (see
docs/bronze-ingestion.md). Sample CSVs under raw_landing/sample/ do not need
this step.

Usage (Databricks notebook or job):

  %run ./scripts/extract_landing_zips
  # or:
  python extract_landing_zips.py --landing-dir /Volumes/uk_entity_mdm/bronze/raw_landing
"""

from __future__ import annotations

import argparse
import zipfile
from pathlib import Path


def extract_matching_zips(
    landing_dir: Path,
    pattern: str,
    dest_dir: Path,
) -> list[Path]:
    dest_dir.mkdir(parents=True, exist_ok=True)
    written: list[Path] = []
    for zip_path in sorted(landing_dir.glob(pattern)):
        if not zip_path.is_file():
            continue
        with zipfile.ZipFile(zip_path) as zf:
            members = [
                info
                for info in zf.infolist()
                if not info.is_dir() and info.filename.lower().endswith(".csv")
            ]
            if not members:
                print(f"skip (no csv): {zip_path.name}")
                continue
            for member in members:
                out_name = Path(member.filename).name
                out_path = dest_dir / out_name
                print(f"extract {zip_path.name}::{member.filename} -> {out_path}")
                with zf.open(member) as src, out_path.open("wb") as dst:
                    while True:
                        chunk = src.read(1024 * 1024)
                        if not chunk:
                            break
                        dst.write(chunk)
                written.append(out_path)
    return written


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--landing-dir",
        type=Path,
        default=Path("/Volumes/uk_entity_mdm/bronze/raw_landing"),
        help="UC volume landing directory containing source zips",
    )
    args = parser.parse_args(argv)
    landing = args.landing_dir

    ch_out = extract_matching_zips(
        landing,
        "BasicCompanyDataAsOneFile-*.zip",
        landing / "extracted" / "companies_house",
    )
    gleif_out = extract_matching_zips(
        landing,
        "*gleif*lei2*.zip",
        landing / "extracted" / "gleif_lei",
    )

    print(f"companies_house csv files: {len(ch_out)}")
    print(f"gleif_lei csv files: {len(gleif_out)}")
    if not ch_out and not gleif_out:
        print(
            "No matching zips found. Confirm downloads are in the landing dir "
            "and that this process can read the volume path."
        )
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
