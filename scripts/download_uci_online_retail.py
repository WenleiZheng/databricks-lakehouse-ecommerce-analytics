"""Download the UCI Online Retail dataset and convert it to CSV.

The source file is an Excel workbook published by the UCI Machine Learning
Repository. This script keeps raw data outside git by default.
"""

from __future__ import annotations

import argparse
from pathlib import Path

import pandas as pd
import requests


DATA_URL = "https://archive.ics.uci.edu/ml/machine-learning-databases/00352/Online%20Retail.xlsx"
DEFAULT_OUTPUT = Path("data/raw/online_retail.csv")


def download_file(url: str, target: Path) -> None:
    target.parent.mkdir(parents=True, exist_ok=True)
    with requests.get(url, stream=True, timeout=60) as response:
        response.raise_for_status()
        with target.open("wb") as file:
            for chunk in response.iter_content(chunk_size=1024 * 1024):
                if chunk:
                    file.write(chunk)


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--url", default=DATA_URL)
    parser.add_argument("--output", type=Path, default=DEFAULT_OUTPUT)
    parser.add_argument("--keep-xlsx", action="store_true")
    args = parser.parse_args()

    xlsx_path = args.output.with_suffix(".xlsx")
    download_file(args.url, xlsx_path)

    df = pd.read_excel(xlsx_path, engine="openpyxl")
    df.to_csv(args.output, index=False)

    if not args.keep_xlsx:
        xlsx_path.unlink(missing_ok=True)

    print(f"Wrote {len(df):,} rows to {args.output}")
    print(f"Columns: {', '.join(df.columns)}")


if __name__ == "__main__":
    main()
