# Databricks notebook source
# MAGIC %md
# MAGIC # 03 - Gold Metrics
# MAGIC
# MAGIC Create business-facing metric tables for dashboarding:
# MAGIC
# MAGIC - DAU-like active purchasing customers
# MAGIC - monthly retention cohorts
# MAGIC - country/channel-effect proxy
# MAGIC - product performance

# COMMAND ----------

from pyspark.sql import functions as F

dbutils.widgets.text("catalog", "main")
dbutils.widgets.text("schema", "online_retail_lakehouse")

catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("schema")
spark.sql(f"USE CATALOG {catalog}")
spark.sql(f"USE SCHEMA {schema}")

orders = spark.table(f"{catalog}.{schema}.silver_orders")
customers = spark.table(f"{catalog}.{schema}.silver_customers")

# COMMAND ----------

gold_daily_kpis = (
    orders
    .groupBy("invoice_date")
    .agg(
        F.countDistinct("customer_id").alias("active_customers"),
        F.countDistinct("invoice_no").alias("orders"),
        F.sum("quantity").alias("units_sold"),
        F.sum("gross_revenue").alias("gross_revenue")
    )
    .withColumn("avg_order_value", F.col("gross_revenue") / F.col("orders"))
    .withColumn("orders_per_active_customer", F.col("orders") / F.col("active_customers"))
)

(
    gold_daily_kpis.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", True)
    .saveAsTable(f"{catalog}.{schema}.gold_daily_kpis")
)

# COMMAND ----------

first_order = customers.select(
    "customer_id",
    F.date_trunc("month", "first_order_ts").cast("date").alias("cohort_month")
)

customer_months = orders.select(
    "customer_id",
    F.date_trunc("month", "invoice_ts").cast("date").alias("activity_month")
).distinct()

gold_monthly_retention = (
    first_order
    .join(customer_months, "customer_id")
    .withColumn("months_since_first_order", F.months_between("activity_month", "cohort_month").cast("int"))
    .groupBy("cohort_month", "months_since_first_order")
    .agg(F.countDistinct("customer_id").alias("retained_customers"))
)

cohort_sizes = (
    first_order
    .groupBy("cohort_month")
    .agg(F.countDistinct("customer_id").alias("cohort_customers"))
)

gold_monthly_retention = (
    gold_monthly_retention
    .join(cohort_sizes, "cohort_month")
    .withColumn("retention_rate", F.col("retained_customers") / F.col("cohort_customers"))
)

(
    gold_monthly_retention.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", True)
    .saveAsTable(f"{catalog}.{schema}.gold_monthly_retention")
)

# COMMAND ----------

gold_country_performance = (
    orders
    .groupBy("country")
    .agg(
        F.countDistinct("customer_id").alias("customers"),
        F.countDistinct("invoice_no").alias("orders"),
        F.sum("gross_revenue").alias("gross_revenue"),
        F.sum("quantity").alias("units_sold")
    )
    .withColumn("avg_order_value", F.col("gross_revenue") / F.col("orders"))
    .withColumn("revenue_per_customer", F.col("gross_revenue") / F.col("customers"))
)

gold_product_performance = (
    orders
    .groupBy("stock_code", "description")
    .agg(
        F.countDistinct("customer_id").alias("customers"),
        F.countDistinct("invoice_no").alias("orders"),
        F.sum("quantity").alias("units_sold"),
        F.sum("gross_revenue").alias("gross_revenue")
    )
    .withColumn("avg_unit_price", F.col("gross_revenue") / F.col("units_sold"))
)

for table_name, df in {
    "gold_country_performance": gold_country_performance,
    "gold_product_performance": gold_product_performance,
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
SELECT 'gold', 'gold_daily_kpis', COUNT(*), current_timestamp()
FROM {catalog}.{schema}.gold_daily_kpis
""")

display(spark.table(f"{catalog}.{schema}.gold_daily_kpis").orderBy(F.desc("invoice_date")).limit(20))
