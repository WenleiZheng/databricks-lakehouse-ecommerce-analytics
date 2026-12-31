"""Pure DataFrame transformations used by the notebooks and the tests.

Nothing here reads or writes tables, so every rule can be tested on a few rows.
"""

from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window

SOURCE_COLUMNS = [
    "InvoiceNo",
    "StockCode",
    "Description",
    "Quantity",
    "InvoiceDate",
    "UnitPrice",
    "CustomerID",
    "Country",
]
# Bronze keeps every source value as text; typing happens in Silver.
BRONZE_SCHEMA = ", ".join(f"{c} STRING" for c in SOURCE_COLUMNS)


def classify_lines(bronze: DataFrame) -> DataFrame:
    """Type every Bronze line and label why it is excluded from valid sales.

    `exclusion_reason` is null for valid lines. Rules are applied in order, so each
    line has exactly one reason and Bronze = valid lines + exceptions.
    """
    typed = bronze.select(
        F.trim("InvoiceNo").alias("invoice_no"),
        F.trim("StockCode").alias("stock_code"),
        F.trim("Description").alias("description"),
        F.col("Quantity").cast("int").alias("quantity"),
        F.to_timestamp("InvoiceDate").alias("invoice_ts"),
        F.col("UnitPrice").cast("double").alias("unit_price"),
        F.col("CustomerID").cast("double").cast("long").alias("customer_id"),
        F.trim("Country").alias("country"),
    )
    copy_number = F.row_number().over(Window.partitionBy(*typed.columns).orderBy(F.lit(1)))
    reason = (
        F.when(
            F.col("invoice_no").isNull()
            | F.col("stock_code").isNull()
            | F.col("invoice_ts").isNull()
            | F.col("quantity").isNull()
            | F.col("unit_price").isNull(),
            "unparseable",
        )
        .when(F.col("invoice_no").startswith("C"), "cancellation")
        .when(F.col("quantity") <= 0, "non_positive_quantity")
        .when(F.col("unit_price") <= 0, "non_positive_price")
        .when(F.col("customer_id").isNull(), "missing_customer_id")
        .when(F.col("_copy") > 1, "duplicate_line")
    )
    return (
        typed.withColumn("_copy", copy_number)
        .withColumn("exclusion_reason", reason)
        .drop("_copy")
        .withColumn("line_amount", F.col("quantity") * F.col("unit_price"))
    )


def silver_orders(classified: DataFrame) -> DataFrame:
    """Valid sales lines. Grain: one row per invoice line, not per order or invoice."""
    return (
        classified.filter(F.col("exclusion_reason").isNull())
        .drop("exclusion_reason")
        .withColumnRenamed("line_amount", "gross_revenue")
        .withColumn("invoice_date", F.to_date("invoice_ts"))
        .withColumn("order_month", F.trunc("invoice_ts", "month"))
    )


def exceptions(classified: DataFrame) -> DataFrame:
    return classified.filter(F.col("exclusion_reason").isNotNull())


def silver_customers(orders: DataFrame) -> DataFrame:
    """One row per customer. A few customers order from more than one country, so
    country is not part of the grain."""
    return orders.groupBy("customer_id").agg(
        F.min("invoice_ts").alias("first_order_ts"),
        F.max("invoice_ts").alias("last_order_ts"),
        F.countDistinct("invoice_no").alias("lifetime_orders"),
        F.sum("gross_revenue").alias("lifetime_revenue"),
    )


def daily_kpis(orders: DataFrame) -> DataFrame:
    return (
        orders.groupBy("invoice_date")
        .agg(
            F.countDistinct("customer_id").alias("active_customers"),
            F.countDistinct("invoice_no").alias("orders"),
            F.sum("quantity").alias("units_sold"),
            F.sum("gross_revenue").alias("gross_revenue"),
        )
        .withColumn("avg_order_value", F.col("gross_revenue") / F.col("orders"))
        .withColumn("orders_per_active_customer", F.col("orders") / F.col("active_customers"))
    )


def monthly_retention(orders: DataFrame) -> DataFrame:
    """Share of each first-purchase-month cohort that orders again N months later."""
    active = orders.select("customer_id", F.col("order_month").alias("activity_month")).distinct()
    first = active.groupBy("customer_id").agg(F.min("activity_month").alias("cohort_month"))
    sizes = first.groupBy("cohort_month").agg(F.count("*").alias("cohort_customers"))
    return (
        active.join(first, "customer_id")
        .withColumn(
            "months_since_first_order",
            F.months_between("activity_month", "cohort_month").cast("int"),
        )
        .groupBy("cohort_month", "months_since_first_order")
        .agg(F.count("*").alias("retained_customers"))
        .join(sizes, "cohort_month")
        .withColumn("retention_rate", F.col("retained_customers") / F.col("cohort_customers"))
    )


def country_performance(orders: DataFrame) -> DataFrame:
    return (
        orders.groupBy("country")
        .agg(
            F.countDistinct("customer_id").alias("customers"),
            F.countDistinct("invoice_no").alias("orders"),
            F.sum("gross_revenue").alias("gross_revenue"),
            F.sum("quantity").alias("units_sold"),
        )
        .withColumn("avg_order_value", F.col("gross_revenue") / F.col("orders"))
        .withColumn("revenue_per_customer", F.col("gross_revenue") / F.col("customers"))
    )


def product_performance(orders: DataFrame) -> DataFrame:
    """One row per stock code. Some codes carry several descriptions; keep one."""
    return (
        orders.groupBy("stock_code")
        .agg(
            F.max("description").alias("description"),
            F.countDistinct("customer_id").alias("customers"),
            F.countDistinct("invoice_no").alias("orders"),
            F.sum("quantity").alias("units_sold"),
            F.sum("gross_revenue").alias("gross_revenue"),
        )
        .withColumn("avg_unit_price", F.col("gross_revenue") / F.col("units_sold"))
    )


def quality_checks(
    bronze: DataFrame, orders: DataFrame, excluded: DataFrame, daily: DataFrame
) -> list[tuple[str, float, float, bool]]:
    """Return (check_name, observed, expected, passed) tuples."""
    key = ["invoice_no", "stock_code", "description", "quantity",
           "invoice_ts", "unit_price", "customer_id", "country"]
    silver_rows = orders.count()
    revenue = orders.agg(F.sum("gross_revenue")).first()[0] or 0.0
    gold_revenue = daily.agg(F.sum("gross_revenue")).first()[0] or 0.0
    invalid = orders.filter(
        F.col("customer_id").isNull() | (F.col("quantity") <= 0) | (F.col("unit_price") <= 0)
    ).count()
    results = [
        ("bronze_equals_silver_plus_exceptions", silver_rows + excluded.count(), bronze.count()),
        ("silver_lines_are_unique", orders.select(key).distinct().count(), silver_rows),
        ("silver_invalid_values", invalid, 0),
        ("gold_revenue_matches_silver", round(gold_revenue, 2), round(revenue, 2)),
    ]
    checks = [(n, float(o), float(e), abs(o - e) < 0.01) for n, o, e in results]
    checks.append(("silver_not_empty", float(silver_rows), 1.0, silver_rows > 0))
    return checks
