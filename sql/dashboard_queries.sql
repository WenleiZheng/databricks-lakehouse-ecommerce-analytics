-- Queries over the Gold tables. Run `USE <catalog>.<schema>;` (or `USE <schema>;`) first.

-- Scorecard. Average order value is total revenue over total orders,
-- not an average of daily averages.
SELECT
  SUM(gross_revenue) AS gross_revenue,
  SUM(orders) AS orders,
  SUM(units_sold) AS units_sold,
  SUM(gross_revenue) / SUM(orders) AS avg_order_value,
  AVG(active_customers) AS avg_daily_active_customers
FROM gold_daily_kpis;

-- Monthly trend. The data ends on 2011-12-09, so the last month is partial.
SELECT
  date_trunc('month', invoice_date) AS month,
  SUM(gross_revenue) AS gross_revenue,
  SUM(orders) AS orders,
  SUM(gross_revenue) / SUM(orders) AS avg_order_value
FROM gold_daily_kpis
GROUP BY 1
ORDER BY 1;

-- Retention heatmap
SELECT cohort_month, months_since_first_order, cohort_customers, retention_rate
FROM gold_monthly_retention
WHERE months_since_first_order BETWEEN 0 AND 12
ORDER BY cohort_month, months_since_first_order;

-- Countries
SELECT country, customers, orders, gross_revenue, revenue_per_customer
FROM gold_country_performance
ORDER BY gross_revenue DESC
LIMIT 20;

-- Products (includes non-merchandise codes such as POST and M)
SELECT stock_code, description, orders, units_sold, gross_revenue
FROM gold_product_performance
ORDER BY gross_revenue DESC
LIMIT 50;

-- Data quality history
SELECT check_name, observed, expected, passed, check_ts
FROM dq_check_results
ORDER BY check_ts DESC, check_name;
