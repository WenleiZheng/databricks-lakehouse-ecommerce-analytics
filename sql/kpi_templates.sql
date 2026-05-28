-- KPI templates for the Online Retail lakehouse.
-- Replace `main.online_retail_lakehouse` if you use a different catalog/schema.

USE CATALOG main;
USE SCHEMA online_retail_lakehouse;

-- 1. Daily active purchasing customers, orders, revenue, AOV
SELECT
  invoice_date,
  active_customers,
  orders,
  units_sold,
  gross_revenue,
  avg_order_value,
  orders_per_active_customer
FROM gold_daily_kpis
ORDER BY invoice_date;

-- 2. Monthly revenue and purchasing customers
SELECT
  DATE_TRUNC('month', invoice_date) AS month,
  SUM(gross_revenue) AS gross_revenue,
  SUM(orders) AS orders,
  SUM(units_sold) AS units_sold,
  COUNT(DISTINCT invoice_date) AS active_days,
  SUM(gross_revenue) / SUM(orders) AS avg_order_value
FROM gold_daily_kpis
GROUP BY DATE_TRUNC('month', invoice_date)
ORDER BY month;

-- 3. Cohort retention
SELECT
  cohort_month,
  months_since_first_order,
  cohort_customers,
  retained_customers,
  retention_rate
FROM gold_monthly_retention
ORDER BY cohort_month, months_since_first_order;

-- 4. Country performance as a channel/geography proxy
SELECT
  country,
  customers,
  orders,
  gross_revenue,
  revenue_per_customer,
  avg_order_value
FROM gold_country_performance
ORDER BY gross_revenue DESC;

-- 5. Top products by revenue
SELECT
  stock_code,
  description,
  customers,
  orders,
  units_sold,
  gross_revenue,
  avg_unit_price
FROM gold_product_performance
ORDER BY gross_revenue DESC
LIMIT 50;

-- 6. Conversion rate template
-- The UCI Online Retail dataset contains transactions, not website sessions.
-- A true conversion rate requires an additional event/session table.
-- Example expected grain: one row per session with customer_id, session_id,
-- session_date, channel, and converted_order_id.
/*
SELECT
  session_date,
  channel,
  COUNT(DISTINCT session_id) AS sessions,
  COUNT(DISTINCT converted_order_id) AS converted_sessions,
  COUNT(DISTINCT converted_order_id) / COUNT(DISTINCT session_id) AS conversion_rate
FROM silver_web_sessions
GROUP BY session_date, channel
ORDER BY session_date, channel;
*/
