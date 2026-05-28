# Databricks notebook source
# MAGIC %md
# MAGIC # 00 - Setup Real E-commerce Data
# MAGIC
# MAGIC This notebook downloads the real UCI Online Retail dataset and writes a CSV copy
# MAGIC into DBFS for the lakehouse pipeline.
# MAGIC
# MAGIC Source: UCI Machine Learning Repository, Online Retail dataset.

# COMMAND ----------

dbutils.widgets.text("catalog", "main")
dbutils.widgets.text("schema", "online_retail_lakehouse")
dbutils.widgets.text("raw_dir", "dbfs:/tmp/online_retail_lakehouse/raw")

catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("schema")
raw_dir = dbutils.widgets.get("raw_dir")

spark.sql(f"CREATE CATALOG IF NOT EXISTS {catalog}")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.{schema}")
spark.sql(f"USE CATALOG {catalog}")
spark.sql(f"USE SCHEMA {schema}")

# COMMAND ----------

# MAGIC %pip install openpyxl requests

# COMMAND ----------

import tempfile
from pathlib import Path

import pandas as pd
import requests

DATA_URL = "https://archive.ics.uci.edu/ml/machine-learning-databases/00352/Online%20Retail.xlsx"

with tempfile.TemporaryDirectory() as tmp:
    tmp_path = Path(tmp)
    xlsx_path = tmp_path / "online_retail.xlsx"
    csv_path = tmp_path / "online_retail.csv"

    response = requests.get(DATA_URL, timeout=120)
    response.raise_for_status()
    xlsx_path.write_bytes(response.content)

    pdf = pd.read_excel(xlsx_path, engine="openpyxl")
    pdf.to_csv(csv_path, index=False)

    dbutils.fs.mkdirs(raw_dir)
    dbutils.fs.cp(f"file:{csv_path}", f"{raw_dir}/online_retail.csv", True)

display(spark.read.option("header", True).csv(f"{raw_dir}/online_retail.csv").limit(10))

# COMMAND ----------

print(f"Raw CSV written to {raw_dir}/online_retail.csv")
