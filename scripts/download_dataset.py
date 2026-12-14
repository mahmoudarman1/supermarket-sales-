#!/usr/bin/env python3
"""Download the UCI Online Retail II dataset and write data/online_retail_ii.csv.

Source: https://archive.ics.uci.edu/dataset/502/online+retail+ii (CC BY 4.0, Chen 2012).
The UCI zip holds one Excel file with two sheets (2009-2010 and 2010-2011). This script
joins them into the plain CSV the producer reads, in invoice-date order.

Usage:
    .venv/bin/python scripts/download_dataset.py            # skip if the CSV already exists
    .venv/bin/python scripts/download_dataset.py --force    # download and replace it
"""

import argparse  # Command-line options.
import csv  # CSV writer.
import io  # In-memory file for the downloaded zip.
import os  # Atomic file replace.
import sys  # Exit codes and messages.
import tempfile  # Temporary output file next to the target.
import urllib.request  # HTTP download (standard library, no extra package).
import zipfile  # Reads the UCI zip.
from pathlib import Path  # File paths.

# Project root = the folder above scripts/.
ROOT = Path(__file__).resolve().parent.parent
# Where the producer expects the dataset.
DEFAULT_OUTPUT = ROOT / "data" / "online_retail_ii.csv"
# Official UCI download link for dataset 502.
DATASET_URL = "https://archive.ics.uci.edu/static/public/502/online+retail+ii.zip"
# Column order of the CSV (same names as the Excel header).
COLUMNS = ["Invoice", "StockCode", "Description", "Quantity", "InvoiceDate", "Price", "Customer ID", "Country"]


def download(url: str) -> bytes:
    """Download the zip into memory, printing progress."""
    # Plain client name; no personal details are sent.
    request = urllib.request.Request(url, headers={"User-Agent": "online-retail-downloader"})
    # Open the connection (60 s timeout per read).
    with urllib.request.urlopen(request, timeout=60) as response:
        # Total size, if the server sends it.
        total = int(response.headers.get("Content-Length") or 0)
        # Collected bytes.
        buffer = bytearray()
        # Read in 1 MiB chunks.
        while chunk := response.read(1 << 20):
            # Append the chunk.
            buffer.extend(chunk)
            # Show progress on one line.
            done = f"{len(buffer) / 1e6:.1f} MB" + (f" of {total / 1e6:.1f} MB" if total else "")
            print(f"\r  downloaded {done}", end="", flush=True)
    # End the progress line.
    print()
    return bytes(buffer)


def cell_text(value) -> str:
    """Format one Excel cell the way the CSV stores it."""
    # Empty cell (e.g. a missing Customer ID) -> empty field.
    if value is None:
        return ""
    # Dates -> ISO 8601 without time zone, e.g. 2009-12-01T07:45:00.
    if hasattr(value, "isoformat"):
        return value.isoformat()
    # Whole numbers stored as floats (13085.0) -> 13085.
    if isinstance(value, float) and value.is_integer():
        return str(int(value))
    # Everything else as Python prints it (6.95, text, ...).
    return str(value)


def read_rows(xlsx_bytes: bytes):
    """Yield the data rows of both sheets, without the overlap between them."""
    # openpyxl reads .xlsx files; it is only needed by this script.
    try:
        from openpyxl import load_workbook
    except ImportError:
        sys.exit("openpyxl is missing: run .venv/bin/pip install -r producer/requirements.txt")

    # Read-only mode streams rows instead of loading the whole workbook.
    workbook = load_workbook(io.BytesIO(xlsx_bytes), read_only=True, data_only=True)
    # Latest invoice date written so far (None before the first sheet).
    last_date = None
    # Sheets in file order: 2009-2010, then 2010-2011.
    for sheet in workbook.worksheets:
        # Latest date of this sheet.
        sheet_last = last_date
        # Rows written from this sheet.
        kept = 0
        # Rows skipped because the previous sheet already has their date.
        skipped = 0
        # Iterate values only; skip the header row.
        for row in sheet.iter_rows(min_row=2, values_only=True):
            # Ignore fully empty rows at the end of a sheet.
            if row[0] is None:
                continue
            # InvoiceDate column (a datetime).
            invoice_date = row[4]
            # The two sheets overlap by a few days: drop dates the previous sheet covered.
            # (Whole-row de-duplication would also drop genuine repeated lines.)
            if last_date is not None and invoice_date <= last_date:
                skipped += 1
                continue
            # Track this sheet's latest date.
            if sheet_last is None or invoice_date > sheet_last:
                sheet_last = invoice_date
            kept += 1
            # Format every cell as text.
            fields = [cell_text(value) for value in row[: len(COLUMNS)]]
            # Trim the stray spaces the Excel file has around many descriptions (column 3 only;
            # other columns are kept exactly as UCI publishes them).
            fields[2] = fields[2].strip()
            # Hand the row on.
            yield fields
        # Report per sheet.
        print(f"  sheet '{sheet.title}': {kept:,} rows kept, {skipped:,} overlapping rows skipped")
        # The next sheet must start after this one.
        last_date = sheet_last
    # Release the file handle.
    workbook.close()


def main() -> None:
    # Command-line options.
    parser = argparse.ArgumentParser(description="Download UCI Online Retail II as a CSV.")
    parser.add_argument("--output", type=Path, default=DEFAULT_OUTPUT, help="CSV file to write")
    parser.add_argument("--url", default=DATASET_URL, help="Dataset zip URL")
    parser.add_argument("--force", action="store_true", help="Replace the CSV if it already exists")
    args = parser.parse_args()

    # Never overwrite an existing dataset unless asked to.
    if args.output.exists() and not args.force:
        print(f"{args.output} already exists; nothing to do (use --force to download again).")
        return

    print(f"Downloading {args.url}")
    # Fetch the zip.
    zip_bytes = download(args.url)
    # Find the Excel file inside it.
    with zipfile.ZipFile(io.BytesIO(zip_bytes)) as archive:
        names = [n for n in archive.namelist() if n.lower().endswith(".xlsx")]
        if not names:
            sys.exit("No .xlsx file found in the downloaded zip.")
        print(f"Reading {names[0]} (this takes a minute or two)")
        xlsx_bytes = archive.read(names[0])

    # Make sure data/ exists.
    args.output.parent.mkdir(parents=True, exist_ok=True)
    # Write to a temporary file first, so a failed run never leaves a half-written CSV.
    handle, temp_name = tempfile.mkstemp(dir=args.output.parent, suffix=".csv.part")
    try:
        with os.fdopen(handle, "w", newline="", encoding="utf-8") as out:
            # Standard CSV writer (\r\n line endings, quotes only where needed).
            writer = csv.writer(out)
            writer.writerow(COLUMNS)
            # Rows are already in date order within and across sheets.
            count = 0
            for row in read_rows(xlsx_bytes):
                writer.writerow(row)
                count += 1
        # Swap the finished file into place.
        os.replace(temp_name, args.output)
    except BaseException:
        # Clean up the partial file on any error or Ctrl+C.
        Path(temp_name).unlink(missing_ok=True)
        raise

    print(f"Wrote {count:,} rows to {args.output}")


if __name__ == "__main__":
    main()
