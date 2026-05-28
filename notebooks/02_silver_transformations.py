# Databricks notebook source
# MAGIC %md
# MAGIC # 02 - Silver Transformations
# MAGIC
# MAGIC Build clean, typed, analysis-ready Delta tables:
# MAGIC
# MAGIC - `silver_orders`
# MAGIC - `silver_customers`
# MAGIC - `silver_products`
# MAGIC - `silver_daily_customer_activity`

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.window import Window

dbutils.widgets.text("catalog", "main")
dbutils.widgets.text("schema", "online_retail_lakehouse")

catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("schema")
spark.sql(f"USE CATALOG {catalog}")
spark.sql(f"USE SCHEMA {schema}")

bronze = spark.table(f"{catalog}.{schema}.bronze_online_retail")

# COMMAND ----------

clean = (
    bronze
    .select(
        F.col("InvoiceNo").cast("string").alias("invoice_no"),
        F.col("StockCode").cast("string").alias("stock_code"),
        F.trim(F.col("Description")).alias("description"),
        F.col("Quantity").cast("int").alias("quantity"),
        F.to_timestamp("InvoiceDate").alias("invoice_ts"),
        F.col("UnitPrice").cast("double").alias("unit_price"),
        F.col("CustomerID").cast("long").alias("customer_id"),
        F.trim(F.col("Country")).alias("country"),
        F.col("_ingested_at")
    )
    .withColumn("invoice_date", F.to_date("invoice_ts"))
    .withColumn("is_cancelled", F.col("invoice_no").startswith("C"))
    .withColumn("gross_revenue", F.col("quantity") * F.col("unit_price"))
)

valid_sales = (
    clean
    .filter(F.col("customer_id").isNotNull())
    .filter(F.col("invoice_no").isNotNull())
    .filter(F.col("stock_code").isNotNull())
    .filter(F.col("invoice_ts").isNotNull())
    .filter(F.col("quantity") > 0)
    .filter(F.col("unit_price") > 0)
    .filter(~F.col("is_cancelled"))
)

dedupe_window = Window.partitionBy(
    "invoice_no", "stock_code", "customer_id", "quantity", "invoice_ts", "unit_price"
).orderBy(F.col("_ingested_at").desc())

silver_orders = (
    valid_sales
    .withColumn("row_number", F.row_number().over(dedupe_window))
    .filter(F.col("row_number") == 1)
    .drop("row_number")
    .withColumn("order_month", F.date_trunc("month", F.col("invoice_ts")).cast("date"))
)

(
    silver_orders.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", True)
    .partitionBy("order_month")
    .saveAsTable(f"{catalog}.{schema}.silver_orders")
)

# COMMAND ----------

silver_customers = (
    silver_orders
    .groupBy("customer_id", "country")
    .agg(
        F.min("invoice_ts").alias("first_order_ts"),
        F.max("invoice_ts").alias("last_order_ts"),
        F.countDistinct("invoice_no").alias("lifetime_orders"),
        F.sum("gross_revenue").alias("lifetime_revenue")
    )
)

silver_products = (
    silver_orders
    .groupBy("stock_code", "description")
    .agg(
        F.countDistinct("invoice_no").alias("order_count"),
        F.sum("quantity").alias("units_sold"),
        F.sum("gross_revenue").alias("gross_revenue")
    )
)

silver_daily_customer_activity = (
    silver_orders
    .groupBy("invoice_date", "customer_id", "country")
    .agg(
        F.countDistinct("invoice_no").alias("orders"),
        F.sum("quantity").alias("units"),
        F.sum("gross_revenue").alias("revenue")
    )
)

for table_name, df in {
    "silver_customers": silver_customers,
    "silver_products": silver_products,
    "silver_daily_customer_activity": silver_daily_customer_activity,
}.items():
    (
        df.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", True)
        .saveAsTable(f"{catalog}.{schema}.{table_name}")
    )

# COMMAND ----------

spark.sql(f"""
INSERT INTO {catalog}.{schema}.etl_run_log
SELECT 'silver', 'silver_orders', COUNT(*), current_timestamp()
FROM {catalog}.{schema}.silver_orders
""")

display(spark.table(f"{catalog}.{schema}.silver_orders").limit(10))
