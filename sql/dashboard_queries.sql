-- Dashboard-ready queries.

USE CATALOG main;
USE SCHEMA online_retail_lakehouse;

-- Executive scorecard
SELECT
  SUM(gross_revenue) AS total_revenue,
  SUM(orders) AS total_orders,
  SUM(units_sold) AS total_units_sold,
  AVG(avg_order_value) AS avg_daily_aov,
  AVG(active_customers) AS avg_daily_active_customers
FROM gold_daily_kpis;

-- Revenue trend
SELECT
  invoice_date,
  gross_revenue,
  orders,
  active_customers,
  avg_order_value
FROM gold_daily_kpis
ORDER BY invoice_date;

-- Retention heatmap source
SELECT
  cohort_month,
  months_since_first_order,
  retention_rate
FROM gold_monthly_retention
WHERE months_since_first_order BETWEEN 0 AND 12
ORDER BY cohort_month, months_since_first_order;

-- Geographic contribution
SELECT
  country,
  gross_revenue,
  customers,
  revenue_per_customer
FROM gold_country_performance
ORDER BY gross_revenue DESC
LIMIT 20;

-- Data quality monitoring
SELECT
  check_name,
  table_name,
  status,
  observed_value,
  threshold_value,
  failed_rows,
  check_ts
FROM dq_check_results
ORDER BY check_ts DESC, status;
