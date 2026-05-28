# Databricks notebook source
# MAGIC %md
# MAGIC # 04 - Data Quality Checks
# MAGIC
# MAGIC Validate row counts, nulls, duplicates, invalid values, and metric coverage.
# MAGIC Failed checks are stored in a Delta table for auditability.

# COMMAND ----------

from pyspark.sql import functions as F

dbutils.widgets.text("catalog", "main")
dbutils.widgets.text("schema", "online_retail_lakehouse")

catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("schema")
spark.sql(f"USE CATALOG {catalog}")
spark.sql(f"USE SCHEMA {schema}")

# COMMAND ----------

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {catalog}.{schema}.dq_check_results (
  check_name STRING,
  table_name STRING,
  status STRING,
  observed_value DOUBLE,
  threshold_value DOUBLE,
  failed_rows BIGINT,
  check_ts TIMESTAMP
) USING DELTA
""")

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {catalog}.{schema}.dq_exceptions (
  exception_type STRING,
  table_name STRING,
  invoice_no STRING,
  stock_code STRING,
  customer_id BIGINT,
  quantity INT,
  unit_price DOUBLE,
  invoice_ts TIMESTAMP,
  country STRING,
  captured_at TIMESTAMP
) USING DELTA
""")

# COMMAND ----------

bronze = spark.table(f"{catalog}.{schema}.bronze_online_retail")
silver = spark.table(f"{catalog}.{schema}.silver_orders")
gold_daily = spark.table(f"{catalog}.{schema}.gold_daily_kpis")

checks = [
    {
        "check_name": "bronze_row_count_positive",
        "table_name": "bronze_online_retail",
        "observed_value": bronze.count(),
        "threshold_value": 1,
        "passed": bronze.count() > 0,
        "failed_rows": 0,
    },
    {
        "check_name": "silver_customer_id_not_null",
        "table_name": "silver_orders",
        "observed_value": silver.filter(F.col("customer_id").isNull()).count(),
        "threshold_value": 0,
        "passed": silver.filter(F.col("customer_id").isNull()).count() == 0,
        "failed_rows": silver.filter(F.col("customer_id").isNull()).count(),
    },
    {
        "check_name": "silver_positive_quantity",
        "table_name": "silver_orders",
        "observed_value": silver.filter(F.col("quantity") <= 0).count(),
        "threshold_value": 0,
        "passed": silver.filter(F.col("quantity") <= 0).count() == 0,
        "failed_rows": silver.filter(F.col("quantity") <= 0).count(),
    },
    {
        "check_name": "silver_positive_unit_price",
        "table_name": "silver_orders",
        "observed_value": silver.filter(F.col("unit_price") <= 0).count(),
        "threshold_value": 0,
        "passed": silver.filter(F.col("unit_price") <= 0).count() == 0,
        "failed_rows": silver.filter(F.col("unit_price") <= 0).count(),
    },
    {
        "check_name": "gold_daily_kpis_available",
        "table_name": "gold_daily_kpis",
        "observed_value": gold_daily.count(),
        "threshold_value": 1,
        "passed": gold_daily.count() > 0,
        "failed_rows": 0,
    },
]

check_rows = [
    (
        item["check_name"],
        item["table_name"],
        "PASS" if item["passed"] else "FAIL",
        float(item["observed_value"]),
        float(item["threshold_value"]),
        int(item["failed_rows"]),
    )
    for item in checks
]

check_df = spark.createDataFrame(
    check_rows,
    "check_name STRING, table_name STRING, status STRING, observed_value DOUBLE, threshold_value DOUBLE, failed_rows BIGINT"
).withColumn("check_ts", F.current_timestamp())

(
    check_df.write
    .format("delta")
    .mode("append")
    .saveAsTable(f"{catalog}.{schema}.dq_check_results")
)

# COMMAND ----------

invalid_bronze = (
    bronze
    .select(
        F.lit("invalid_or_cancelled_source_record").alias("exception_type"),
        F.lit("bronze_online_retail").alias("table_name"),
        F.col("InvoiceNo").cast("string").alias("invoice_no"),
        F.col("StockCode").cast("string").alias("stock_code"),
        F.col("CustomerID").cast("long").alias("customer_id"),
        F.col("Quantity").cast("int").alias("quantity"),
        F.col("UnitPrice").cast("double").alias("unit_price"),
        F.to_timestamp("InvoiceDate").alias("invoice_ts"),
        F.col("Country").cast("string").alias("country"),
        F.current_timestamp().alias("captured_at")
    )
    .filter(
        F.col("customer_id").isNull()
        | F.col("invoice_no").startswith("C")
        | (F.col("quantity") <= 0)
        | (F.col("unit_price") <= 0)
    )
)

(
    invalid_bronze.write
    .format("delta")
    .mode("append")
    .saveAsTable(f"{catalog}.{schema}.dq_exceptions")
)

# COMMAND ----------

display(spark.table(f"{catalog}.{schema}.dq_check_results").orderBy(F.desc("check_ts")))
