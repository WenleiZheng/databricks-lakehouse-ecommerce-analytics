# Data Dictionary

## Source Dataset

Dataset: UCI Machine Learning Repository, Online Retail.

The dataset contains transactional records from a UK-based online retail business between 2010-12-01 and 2011-12-09. The company mainly sells gifts and many customers are wholesalers.

## Bronze Table

### `bronze_online_retail`

Raw source columns plus ingestion metadata.

| Column | Description |
|---|---|
| `InvoiceNo` | Invoice identifier. Values starting with `C` indicate cancellations. |
| `StockCode` | Product code. |
| `Description` | Product description. |
| `Quantity` | Quantity purchased. Negative values may indicate returns/cancellations. |
| `InvoiceDate` | Invoice timestamp. |
| `UnitPrice` | Product unit price. |
| `CustomerID` | Customer identifier. Missing values exist in the raw data. |
| `Country` | Customer country. |
| `_source_file` | Source file path captured at ingestion. |
| `_ingested_at` | Databricks ingestion timestamp. |

## Silver Tables

### `silver_orders`

Clean transaction-line table.

| Column | Description |
|---|---|
| `invoice_no` | Clean invoice identifier. |
| `stock_code` | Clean product code. |
| `description` | Trimmed product description. |
| `quantity` | Positive purchased quantity. |
| `invoice_ts` | Parsed invoice timestamp. |
| `invoice_date` | Invoice date. |
| `unit_price` | Positive product unit price. |
| `customer_id` | Non-null customer identifier. |
| `country` | Customer country. |
| `is_cancelled` | Cancellation flag. Cancelled rows are excluded from valid sales. |
| `gross_revenue` | `quantity x unit_price`. |
| `order_month` | Month partition key. |

### `silver_customers`

Customer-level lifetime summary.

### `silver_products`

Product-level sales summary.

### `silver_daily_customer_activity`

Customer-day grain table for activity analysis.

## Gold Tables

### `gold_daily_kpis`

Daily dashboard KPI table.

| Metric | Definition |
|---|---|
| `active_customers` | Distinct purchasing customers per day. |
| `orders` | Distinct invoices per day. |
| `units_sold` | Sum of positive quantities. |
| `gross_revenue` | Sum of `quantity x unit_price`. |
| `avg_order_value` | `gross_revenue / orders`. |
| `orders_per_active_customer` | `orders / active_customers`. |

### `gold_monthly_retention`

Monthly customer cohort retention table.

| Metric | Definition |
|---|---|
| `cohort_month` | Month of customer's first purchase. |
| `months_since_first_order` | Month offset from first purchase. |
| `cohort_customers` | Customers acquired in the cohort month. |
| `retained_customers` | Customers active in a later month. |
| `retention_rate` | `retained_customers / cohort_customers`. |

### `gold_country_performance`

Country-level performance table used as a geography/channel proxy.

### `gold_product_performance`

Product-level revenue and volume table.

## Data Quality Tables

### `dq_check_results`

Stores check status, observed values, thresholds, failed row counts, and timestamps.

### `dq_exceptions`

Stores invalid or excluded Bronze rows, including cancellations, missing customer IDs, non-positive quantities, and non-positive prices.
