"""Run notebooks 01-04 and the dashboard SQL on local Spark + Delta Lake.

The notebooks are executed as they are; only the Databricks globals (`spark`,
`dbutils`, `display`) are provided here. Headline numbers go to results/metrics.json.

Needs Java 17. Usage:
    python scripts/download_uci_online_retail.py
    python scripts/run_local.py
"""

from __future__ import annotations

import json
import os
import runpy
import sys
import tempfile
from pathlib import Path
from types import SimpleNamespace

from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

ROOT = Path(__file__).resolve().parents[1]


class Widgets:
    def __init__(self, values: dict[str, str]):
        self.values = values

    def text(self, name: str, default: str) -> None:
        self.values.setdefault(name, default)

    def get(self, name: str) -> str:
        return self.values[name]


def make_spark(warehouse: str) -> SparkSession:
    builder = (
        SparkSession.builder.master("local[*]")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        .config("spark.sql.warehouse.dir", warehouse)
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.sql.session.timeZone", "UTC")
    )
    return configure_spark_with_delta_pip(builder).getOrCreate()


def metrics(spark: SparkSession) -> dict:
    orders = spark.table("retail.silver_orders")
    total = orders.agg(
        F.sum("gross_revenue").alias("revenue"),
        F.countDistinct("invoice_no").alias("orders"),
        F.countDistinct("customer_id").alias("customers"),
    ).first()
    excluded = {
        r["exclusion_reason"]: r["count"]
        for r in spark.table("retail.silver_exceptions").groupBy("exclusion_reason").count().collect()
    }
    cancelled = (
        spark.table("retail.silver_exceptions")
        .filter("exclusion_reason = 'cancellation' AND customer_id IS NOT NULL")
        .agg(F.sum("line_amount"))
        .first()[0]
    )
    largest = orders.orderBy(F.desc("gross_revenue")).first()
    # Month-1 retention, leaving out the first cohort (it mixes in existing customers)
    # and cohorts whose following month is incomplete or outside the data.
    month_1 = (
        spark.table("retail.gold_monthly_retention")
        .filter("months_since_first_order = 1")
        .filter("cohort_month > '2010-12-01' AND cohort_month <= '2011-10-01'")
        .agg(F.sum("retained_customers"), F.sum("cohort_customers"), F.count("*"))
        .first()
    )
    return {
        "bronze_lines": spark.table("retail.bronze_online_retail").count(),
        "valid_lines": orders.count(),
        "excluded_lines": dict(sorted(excluded.items())),
        "gross_revenue_gbp": round(total["revenue"], 2),
        "cancellations_with_customer_gbp": round(cancelled, 2),
        "orders": total["orders"],
        "customers": total["customers"],
        "avg_order_value_gbp": round(total["revenue"] / total["orders"], 2),
        "largest_line_gbp": round(largest["gross_revenue"], 2),
        "month_1_retention": round(month_1[0] / month_1[1], 4),
        "month_1_retention_cohorts": month_1[2],
        "quality_checks_passed": spark.table("retail.dq_check_results").filter("passed").count(),
    }


def main() -> None:
    raw = ROOT / "data" / "raw" / "online_retail.csv"
    if not raw.exists():
        raise SystemExit("Run scripts/download_uci_online_retail.py first.")

    with tempfile.TemporaryDirectory() as warehouse:
        spark = make_spark(warehouse)
        spark.sparkContext.setLogLevel("ERROR")
        dbutils = SimpleNamespace(
            widgets=Widgets({"catalog": "", "schema": "retail", "raw_path": str(raw)})
        )
        shared = {"spark": spark, "dbutils": dbutils, "display": lambda df: None}

        os.chdir(ROOT / "notebooks")
        sys.path.insert(0, str(ROOT))
        for notebook in sorted(Path.cwd().glob("0[1-4]_*.py")):
            print(f"running {notebook.name}")
            runpy.run_path(str(notebook), init_globals=shared)

        spark.sql("USE retail")
        sql = (ROOT / "sql" / "dashboard_queries.sql").read_text()
        statements = "\n".join(
            line for line in sql.splitlines() if not line.startswith("--")
        ).split(";")
        for statement in filter(str.strip, statements):
            spark.sql(statement).collect()

        result = metrics(spark)
        spark.stop()

    out = ROOT / "results" / "metrics.json"
    out.write_text(json.dumps(result, indent=2) + "\n")
    print(out.read_text())


if __name__ == "__main__":
    main()
