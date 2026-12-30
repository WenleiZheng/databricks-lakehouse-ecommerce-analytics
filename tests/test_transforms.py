import pytest
from pyspark.sql import SparkSession

from retail import transforms as t


@pytest.fixture(scope="session")
def spark():
    session = (
        SparkSession.builder.master("local[1]")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    yield session
    session.stop()


def line(invoice="1", qty="2", price="5.0", customer="10.0", date="2011-01-05 10:00:00",
         country="France"):
    return (invoice, "A", 'MUG 6" BLUE', qty, date, price, customer, country)


def bronze(spark, rows):
    return spark.createDataFrame(rows, t.BRONZE_SCHEMA)


def test_each_line_gets_one_exclusion_reason(spark):
    rows = [
        line(),
        line(),
        line(invoice="C2", qty="-1"),
        line(invoice="3", qty="0"),
        line(invoice="4", price="0"),
        line(invoice="5", customer=None),
        line(invoice="6", date="not a date"),
    ]
    classified = t.classify_lines(bronze(spark, rows))
    reasons = sorted(r.exclusion_reason or "valid" for r in classified.collect())
    assert reasons == sorted([
        "valid", "duplicate_line", "cancellation", "non_positive_quantity",
        "non_positive_price", "missing_customer_id", "unparseable",
    ])
    assert t.silver_orders(classified).first().gross_revenue == 10.0


def test_customer_in_two_countries_counts_once_in_retention(spark):
    rows = [
        line(invoice="1", date="2011-01-05 10:00:00"),
        line(invoice="2", date="2011-02-07 10:00:00", country="Belgium"),
        line(invoice="3", customer="11.0", date="2011-01-09 10:00:00"),
    ]
    orders = t.silver_orders(t.classify_lines(bronze(spark, rows)))
    assert t.silver_customers(orders).count() == 2
    retention = {
        r.months_since_first_order: (r.retained_customers, r.cohort_customers)
        for r in t.monthly_retention(orders).collect()
    }
    assert retention == {0: (2, 2), 1: (1, 2)}


def test_quality_checks_catch_a_lost_row(spark):
    raw = bronze(spark, [line(), line(invoice="2")])
    classified = t.classify_lines(raw)
    orders, excluded = t.silver_orders(classified), t.exceptions(classified)
    assert all(passed for *_, passed in t.quality_checks(raw, orders, excluded, t.daily_kpis(orders)))
    lossy = orders.filter("invoice_no = '1'")
    failed = [n for n, _, _, ok in t.quality_checks(raw, lossy, excluded, t.daily_kpis(orders)) if not ok]
    assert failed == ["bronze_equals_silver_plus_exceptions", "gold_revenue_matches_silver"]
