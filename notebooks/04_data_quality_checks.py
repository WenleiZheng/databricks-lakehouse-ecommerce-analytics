# Databricks notebook source
# MAGIC %md
# MAGIC # 04 - Data quality checks
# MAGIC
# MAGIC Reconcile the layers. Results are appended for history; a failure stops the job.

# COMMAND ----------

import os
import sys

sys.path.append(os.path.abspath(".."))  # repository root, for the `retail` package

from pyspark.sql import functions as F

from retail import transforms as t

dbutils.widgets.text("catalog", "main")
dbutils.widgets.text("schema", "online_retail_lakehouse")

catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("schema")
# An empty catalog means a workspace (or local Spark) without Unity Catalog.
namespace = f"{catalog}.{schema}" if catalog else schema

# COMMAND ----------

checks = t.quality_checks(
    spark.table(f"{namespace}.bronze_online_retail"),
    spark.table(f"{namespace}.silver_orders"),
    spark.table(f"{namespace}.silver_exceptions"),
    spark.table(f"{namespace}.gold_daily_kpis"),
)

(
    spark.createDataFrame(
        checks, "check_name STRING, observed DOUBLE, expected DOUBLE, passed BOOLEAN"
    )
    .withColumn("check_ts", F.current_timestamp())
    .write.format("delta")
    .mode("append")
    .saveAsTable(f"{namespace}.dq_check_results")
)

display(spark.table(f"{namespace}.dq_check_results").orderBy(F.desc("check_ts")))

failed = [name for name, _, _, passed in checks if not passed]
if failed:
    raise ValueError(f"Data quality checks failed: {failed}")
