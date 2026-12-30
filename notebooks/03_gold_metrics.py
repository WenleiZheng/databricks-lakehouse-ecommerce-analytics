# Databricks notebook source
# MAGIC %md
# MAGIC # 03 - Gold
# MAGIC
# MAGIC Daily KPIs, cohort retention, country and product tables.

# COMMAND ----------

import os
import sys

sys.path.append(os.path.abspath(".."))  # repository root, for the `retail` package

from retail import transforms as t

dbutils.widgets.text("catalog", "main")
dbutils.widgets.text("schema", "online_retail_lakehouse")

catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("schema")
# An empty catalog means a workspace (or local Spark) without Unity Catalog.
namespace = f"{catalog}.{schema}" if catalog else schema

# COMMAND ----------

orders = spark.table(f"{namespace}.silver_orders")

for name, df in {
    "gold_daily_kpis": t.daily_kpis(orders),
    "gold_monthly_retention": t.monthly_retention(orders),
    "gold_country_performance": t.country_performance(orders),
    "gold_product_performance": t.product_performance(orders),
}.items():
    (
        df.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", True)
        .saveAsTable(f"{namespace}.{name}")
    )

display(spark.table(f"{namespace}.gold_daily_kpis").orderBy("invoice_date").limit(20))
