# Databricks notebook source
# MAGIC %md
# MAGIC # 01 - Bronze Ingestion
# MAGIC
# MAGIC Load the real Online Retail CSV into a Bronze Delta table with minimal
# MAGIC transformation. Bronze preserves source columns and adds ingestion metadata.

# COMMAND ----------

from pyspark.sql import functions as F

dbutils.widgets.text("catalog", "main")
dbutils.widgets.text("schema", "online_retail_lakehouse")
dbutils.widgets.text("raw_path", "dbfs:/tmp/online_retail_lakehouse/raw/online_retail.csv")

catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("schema")
raw_path = dbutils.widgets.get("raw_path")

spark.sql(f"CREATE CATALOG IF NOT EXISTS {catalog}")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.{schema}")
spark.sql(f"USE CATALOG {catalog}")
spark.sql(f"USE SCHEMA {schema}")

# COMMAND ----------

raw_df = (
    spark.read
    .option("header", True)
    .option("inferSchema", True)
    .csv(raw_path)
)

bronze_df = (
    raw_df
    .withColumn("_source_file", F.input_file_name())
    .withColumn("_ingested_at", F.current_timestamp())
)

(
    bronze_df.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", True)
    .saveAsTable(f"{catalog}.{schema}.bronze_online_retail")
)

# COMMAND ----------

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {catalog}.{schema}.etl_run_log (
  layer STRING,
  table_name STRING,
  row_count BIGINT,
  run_ts TIMESTAMP
) USING DELTA
""")

spark.sql(f"""
INSERT INTO {catalog}.{schema}.etl_run_log
SELECT
  'bronze' AS layer,
  'bronze_online_retail' AS table_name,
  COUNT(*) AS row_count,
  current_timestamp() AS run_ts
FROM {catalog}.{schema}.bronze_online_retail
""")

display(spark.table(f"{catalog}.{schema}.bronze_online_retail").limit(10))
