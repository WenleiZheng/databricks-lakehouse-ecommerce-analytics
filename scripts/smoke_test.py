"""Static project checks for the Databricks lakehouse demo."""

from __future__ import annotations

from pathlib import Path


REQUIRED_FILES = [
    "README.md",
    "requirements.txt",
    "notebooks/00_setup_real_data.py",
    "notebooks/01_bronze_ingestion.py",
    "notebooks/02_silver_transformations.py",
    "notebooks/03_gold_metrics.py",
    "notebooks/04_data_quality_checks.py",
    "sql/kpi_templates.sql",
    "sql/dashboard_queries.sql",
    "docs/data_dictionary.md",
]


def main() -> None:
    root = Path(__file__).resolve().parents[1]
    missing = [path for path in REQUIRED_FILES if not (root / path).exists()]
    if missing:
        raise SystemExit(f"Missing required files: {missing}")

    notebooks = list((root / "notebooks").glob("*.py"))
    for notebook in notebooks:
        text = notebook.read_text(encoding="utf-8")
        if "# Databricks notebook source" not in text:
            raise SystemExit(f"{notebook.name} is not in Databricks source format")

    readme = (root / "README.md").read_text(encoding="utf-8")
    for keyword in ["Bronze", "Silver", "Gold", "UCI", "Limitations", "conversion rate"]:
        if keyword not in readme:
            raise SystemExit(f"README is missing keyword: {keyword}")

    print("project structure ok")
    print(f"databricks notebooks {len(notebooks)}")


if __name__ == "__main__":
    main()
