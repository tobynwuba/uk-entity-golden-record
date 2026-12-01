#!/usr/bin/env python3
"""Download Companies House Basic Company Data and GLEIF LEI golden copy (Level 1 CSV).

Uses the Python standard library only (urllib). Follows HTTP redirects (required
for the GLEIF Golden Copy download API).

Official sources:
  - Companies House free company data product listing:
      https://download.companieshouse.gov.uk/en_output.html
  - GLEIF Golden Copy publishes API (latest Level 1 / lei2 CSV):
      https://goldencopy.gleif.org/api/v2/golden-copies/publishes/lei2/latest.csv
      https://goldencopy.gleif.org/api/v2/golden-copies/publishes/latest

Examples:
  python scripts/download_data.py
  python scripts/download_data.py --sample 5000
  python scripts/download_data.py --out-dir data/raw --sample 1000
"""

from __future__ import annotations

import argparse
import csv
import io
import json
import re
import sys
import zipfile
from datetime import date
from pathlib import Path
from typing import Iterable, Optional
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

CH_LISTING_URL = "https://download.companieshouse.gov.uk/en_output.html"
CH_BASE_URL = "https://download.companieshouse.gov.uk"
CH_ONE_FILE_RE = re.compile(
    r"BasicCompanyDataAsOneFile-20\d{2}-\d{2}-\d{2}\.zip", re.IGNORECASE
)

GLEIF_LATEST_CSV_URL = (
    "https://goldencopy.gleif.org/api/v2/golden-copies/publishes/lei2/latest.csv"
)
GLEIF_PUBLISHES_URL = (
    "https://goldencopy.gleif.org/api/v2/golden-copies/publishes/latest"
)

USER_AGENT = "uk-entity-golden-record/0.1 (portfolio; stdlib urllib)"


def _request(url: str, timeout: int = 120) -> bytes:
    req = Request(url, headers={"User-Agent": USER_AGENT})
    with urlopen(req, timeout=timeout) as resp:  # noqa: S310 - fixed HTTPS endpoints
        return resp.read()


def _download_to_file(url: str, dest: Path, timeout: int = 600) -> Path:
    dest.parent.mkdir(parents=True, exist_ok=True)
    tmp = dest.with_suffix(dest.suffix + ".partial")
    req = Request(url, headers={"User-Agent": USER_AGENT})
    print(f"Downloading:\n  {url}\n  -> {dest}")
    try:
        with urlopen(req, timeout=timeout) as resp, tmp.open("wb") as out:
            # Prefer final redirected URL for logging when available.
            final_url = getattr(resp, "geturl", lambda: url)()
            if final_url != url:
                print(f"  redirected to: {final_url}")
            while True:
                chunk = resp.read(1024 * 1024)
                if not chunk:
                    break
                out.write(chunk)
        tmp.replace(dest)
    except Exception:
        if tmp.exists():
            tmp.unlink(missing_ok=True)
        raise
    size_mb = dest.stat().st_size / (1024 * 1024)
    print(f"  saved ({size_mb:.1f} MiB)")
    return dest


def _candidate_ch_one_file_names(months_back: int = 18) -> Iterable[str]:
    """Yield likely BasicCompanyDataAsOneFile-YYYY-MM-01.zip names.

    Companies House publishes a monthly snapshot named on the 1st of the month
    (for example BasicCompanyDataAsOneFile-2026-12-01.zip).
    """
    today = date.today()
    year, month = today.year, today.month
    for _ in range(months_back):
        yield f"BasicCompanyDataAsOneFile-{year:04d}-{month:02d}-01.zip"
        month -= 1
        if month == 0:
            month = 12
            year -= 1


def resolve_companies_house_zip_url() -> str:
    """Resolve the latest AsOneFile zip from the official listing, with fallback."""
    try:
        html = _request(CH_LISTING_URL, timeout=60).decode("utf-8", "replace")
        matches = CH_ONE_FILE_RE.findall(html)
        if matches:
            # Listing usually has a single AsOneFile link; take the lexicographically
            # latest name which sorts correctly for YYYY-MM-DD.
            name = sorted(set(matches))[-1]
            print(f"Companies House listing resolved: {name}")
            return f"{CH_BASE_URL}/{name}"
        if "Service Unavailable" in html or len(html) < 2000:
            print(
                "Companies House listing page looks unavailable; "
                "falling back to dated filename probe."
            )
        else:
            print(
                "Companies House listing had no AsOneFile link; "
                "falling back to dated filename probe."
            )
    except (HTTPError, URLError, TimeoutError) as exc:
        print(f"Companies House listing fetch failed ({exc}); probing dated filenames.")

    for name in _candidate_ch_one_file_names():
        url = f"{CH_BASE_URL}/{name}"
        req = Request(url, method="HEAD", headers={"User-Agent": USER_AGENT})
        try:
            with urlopen(req, timeout=30) as resp:
                if 200 <= getattr(resp, "status", 200) < 300:
                    print(f"Companies House probe resolved: {name}")
                    return url
        except HTTPError as exc:
            if exc.code == 404:
                continue
            # Some endpoints reject HEAD; try a tiny ranged GET next loop via GET probe.
        except URLError:
            continue

        # HEAD may be blocked; try opening the URL briefly.
        try:
            req_get = Request(
                url,
                headers={"User-Agent": USER_AGENT, "Range": "bytes=0-0"},
            )
            with urlopen(req_get, timeout=30) as resp:
                if 200 <= getattr(resp, "status", 200) < 400:
                    print(f"Companies House probe resolved: {name}")
                    return url
        except (HTTPError, URLError):
            continue

    raise RuntimeError(
        "Could not resolve a Companies House BasicCompanyDataAsOneFile zip. "
        f"Check {CH_LISTING_URL} manually and pass --ch-url."
    )


def resolve_gleif_csv_zip_url() -> str:
    """Resolve the latest Level 1 (lei2) golden copy CSV zip URL."""
    # Preferred: convenience endpoint that 302-redirects to storage.
    # Callers download with urlopen, which follows redirects by default.
    try:
        meta = json.loads(_request(GLEIF_PUBLISHES_URL, timeout=60))
        url = (
            meta.get("data", {})
            .get("lei2", {})
            .get("full_file", {})
            .get("csv", {})
            .get("url")
        )
        if url:
            publish_date = meta.get("data", {}).get("publish_date")
            print(f"GLEIF publishes API resolved CSV zip (publish_date={publish_date})")
            return url
    except (HTTPError, URLError, TimeoutError, json.JSONDecodeError, TypeError) as exc:
        print(f"GLEIF publishes metadata fetch failed ({exc}); using latest.csv endpoint.")

    return GLEIF_LATEST_CSV_URL


def _first_csv_member(zf: zipfile.ZipFile) -> zipfile.ZipInfo:
    members = [
        info
        for info in zf.infolist()
        if not info.is_dir() and info.filename.lower().endswith(".csv")
    ]
    if not members:
        raise RuntimeError("Zip archive contains no CSV member")
    return members[0]


def write_sample_from_zip(zip_path: Path, sample_path: Path, n: int) -> Path:
    """Write header + first N data rows from the first CSV inside a zip."""
    sample_path.parent.mkdir(parents=True, exist_ok=True)
    with zipfile.ZipFile(zip_path) as zf:
        member = _first_csv_member(zf)
        print(f"Sampling {n} rows from {zip_path.name}::{member.filename}")
        with zf.open(member, "r") as raw:
            # GLEIF and CH CSVs are UTF-8 compatible for practical sampling.
            text = io.TextIOWrapper(raw, encoding="utf-8", errors="replace", newline="")
            reader = csv.reader(text)
            try:
                header = next(reader)
            except StopIteration as exc:
                raise RuntimeError(f"CSV in {zip_path} is empty") from exc
            rows = []
            for i, row in enumerate(reader):
                if i >= n:
                    break
                rows.append(row)

    with sample_path.open("w", encoding="utf-8", newline="") as out:
        writer = csv.writer(out)
        writer.writerow(header)
        writer.writerows(rows)
    print(f"  wrote {sample_path} ({len(rows)} data rows)")
    return sample_path


def parse_args(argv: Optional[list[str]] = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=(
            "Download Companies House Basic Company Data and GLEIF LEI golden copy "
            "(Level 1 CSV). Optionally write smaller sample CSVs for development."
        )
    )
    parser.add_argument(
        "--out-dir",
        type=Path,
        default=Path("data/raw"),
        help="Directory for full downloads (default: data/raw)",
    )
    parser.add_argument(
        "--sample-dir",
        type=Path,
        default=Path("data/sample"),
        help="Directory for --sample CSV extracts (default: data/sample)",
    )
    parser.add_argument(
        "--sample",
        type=int,
        metavar="N",
        default=None,
        help="After download, write CSV extracts with header + N data rows",
    )
    parser.add_argument(
        "--ch-url",
        default=None,
        help="Override Companies House zip URL (skip listing/probe)",
    )
    parser.add_argument(
        "--gleif-url",
        default=None,
        help="Override GLEIF Level 1 CSV zip URL (skip API resolve)",
    )
    parser.add_argument(
        "--skip-ch",
        action="store_true",
        help="Skip Companies House download",
    )
    parser.add_argument(
        "--skip-gleif",
        action="store_true",
        help="Skip GLEIF download",
    )
    return parser.parse_args(argv)


def main(argv: Optional[list[str]] = None) -> int:
    args = parse_args(argv)
    if args.sample is not None and args.sample < 1:
        print("--sample N must be >= 1", file=sys.stderr)
        return 2

    out_dir: Path = args.out_dir
    sample_dir: Path = args.sample_dir
    out_dir.mkdir(parents=True, exist_ok=True)

    ch_path: Optional[Path] = None
    gleif_path: Optional[Path] = None

    if not args.skip_ch:
        ch_url = args.ch_url or resolve_companies_house_zip_url()
        ch_name = ch_url.rstrip("/").split("/")[-1] or "companies_house_basic.zip"
        ch_path = _download_to_file(ch_url, out_dir / ch_name)
        if args.sample is not None:
            write_sample_from_zip(
                ch_path,
                sample_dir / f"companies_house_basic_sample_{args.sample}.csv",
                args.sample,
            )

    if not args.skip_gleif:
        gleif_url = args.gleif_url or resolve_gleif_csv_zip_url()
        # latest.csv redirects to a dated *.csv.zip; keep a stable local name plus
        # the remote basename when known.
        remote_name = gleif_url.rstrip("/").split("/")[-1]
        if not remote_name.lower().endswith(".zip"):
            remote_name = "gleif_lei2_golden_copy_latest.csv.zip"
        gleif_path = _download_to_file(gleif_url, out_dir / remote_name)
        if args.sample is not None:
            write_sample_from_zip(
                gleif_path,
                sample_dir / f"gleif_lei2_sample_{args.sample}.csv",
                args.sample,
            )

    print("\nDone.")
    print(f"  raw dir: {out_dir.resolve()}")
    if args.sample is not None:
        print(f"  sample dir: {sample_dir.resolve()}")
    print(
        "\nNext: upload files to the Unity Catalog volume, for example:\n"
        "  databricks fs cp --recursive data/raw/ "
        "/Volumes/<catalog>/bronze/raw_landing/\n"
        "Or use the workspace UI to upload into the volume path shown in "
        "sql/setup/00_unity_catalog.sql."
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
