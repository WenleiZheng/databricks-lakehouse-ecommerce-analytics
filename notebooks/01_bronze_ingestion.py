# Databricks notebook source
# MAGIC %md
# MAGIC # 01 - Bronze ingestion
# MAGIC
# MAGIC Load the source CSV as text into Delta and add ingestion metadata.

# COMMAND ----------

import os
import sys

sys.path.append(os.path.abspath(".."))  # repository root, for the `retail` package

from pyspark.sql import functions as F

from retail.transforms import BRONZE_SCHEMA

dbutils.widgets.text("catalog", "main")
dbutils.widgets.text("schema", "online_retail_lakehouse")
dbutils.widgets.text("raw_path", "dbfs:/tmp/online_retail_lakehouse/raw/online_retail.csv")

catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("schema")
# An empty catalog means a workspace (or local Spark) without Unity Catalog.
namespace = f"{catalog}.{schema}" if catalog else schema

# COMMAND ----------

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {namespace}")

# Product descriptions contain quotes, which pandas writes doubled ("").
# Spark's default escape character is a backslash, so set it explicitly.
raw = (
    spark.read.option("header", True)
    .option("quote", '"')
    .option("escape", '"')
    .option("multiLine", True)
    .schema(BRONZE_SCHEMA)
    .csv(dbutils.widgets.get("raw_path"))
)

(
    raw.withColumn("_source_file", F.col("_metadata.file_path"))
    .withColumn("_ingested_at", F.current_timestamp())
    .write.format("delta")
    .mode("overwrite")
    .option("overwriteSchema", True)
    .saveAsTable(f"{namespace}.bronze_online_retail")
)

display(spark.table(f"{namespace}.bronze_online_retail").limit(10))
