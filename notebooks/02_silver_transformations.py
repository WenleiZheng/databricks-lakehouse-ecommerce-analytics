# Databricks notebook source
# MAGIC %md
# MAGIC # 02 - Silver
# MAGIC
# MAGIC Type the lines, split valid sales from exceptions, build customer table.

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

classified = t.classify_lines(spark.table(f"{namespace}.bronze_online_retail"))
orders = t.silver_orders(classified)

for name, df in {
    "silver_orders": orders,
    "silver_exceptions": t.exceptions(classified),
    "silver_customers": t.silver_customers(orders),
}.items():
    (
        df.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", True)
        .saveAsTable(f"{namespace}.{name}")
    )

display(spark.table(f"{namespace}.silver_exceptions").groupBy("exclusion_reason").count())
