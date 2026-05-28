# Databricks Lakehouse E-commerce Analytics Project

An end-to-end Databricks Lakehouse project built on a real e-commerce transaction dataset.

The project demonstrates how raw transactional data can be ingested, cleaned, modelled, quality-checked, and transformed into reusable business metrics using Databricks, Spark SQL, PySpark, and Delta Lake.

## Business Context

The use case is an online retail business that wants consistent analytics for:

- daily active purchasing customers;
- revenue and average order value;
- customer retention cohorts;
- geography/channel performance;
- product performance;
- data quality monitoring.

The project is designed as a practical data warehouse implementation, not just an analysis notebook.

## Real Dataset

This project uses the **Online Retail** dataset from the UCI Machine Learning Repository.

The dataset contains real transaction records from a UK-based online retail company between **2010-12-01 and 2011-12-09**. The business sells gifts and many customers are wholesalers.

Source:

```text
https://archive.ics.uci.edu/dataset/352/online+retail
```

Direct data file used by the downloader:

```text
https://archive.ics.uci.edu/ml/machine-learning-databases/00352/Online%20Retail.xlsx
```

Raw fields include:

- `InvoiceNo`
- `StockCode`
- `Description`
- `Quantity`
- `InvoiceDate`
- `UnitPrice`
- `CustomerID`
- `Country`

## Architecture

```text
Real UCI Online Retail XLSX
        |
        v
Raw CSV in DBFS
        |
        v
Bronze Delta table
        |
        v
Silver clean model
        |
        v
Gold KPI marts
        |
        v
Dashboard SQL + data quality monitoring
```

## Lakehouse Layers

### Bronze

Table: `bronze_online_retail`

Purpose:

- preserve raw source columns;
- add ingestion metadata;
- keep the original transaction-line grain.

### Silver

Tables:

- `silver_orders`
- `silver_customers`
- `silver_products`
- `silver_daily_customer_activity`

Purpose:

- enforce data types;
- remove invalid sales records;
- exclude cancelled invoices;
- deduplicate transaction lines;
- create clean customer, product, and activity models.

### Gold

Tables:

- `gold_daily_kpis`
- `gold_monthly_retention`
- `gold_country_performance`
- `gold_product_performance`

Purpose:

- expose business-ready metrics;
- support dashboard queries;
- standardize metric definitions for future analysis.

## Core Metrics

| Metric | Definition |
|---|---|
| Active purchasing customers | Distinct customers with at least one valid purchase on a day |
| Orders | Distinct non-cancelled invoices |
| Gross revenue | `quantity x unit_price` |
| Average order value | `gross_revenue / orders` |
| Retention rate | retained customers divided by cohort size |
| Revenue per customer | country revenue divided by distinct customers |

## Data Quality Checks

The pipeline includes explicit data quality monitoring:

- Bronze row count is positive.
- Silver customer IDs are non-null.
- Silver quantities are positive.
- Silver unit prices are positive.
- Gold daily KPI table is populated.
- Invalid Bronze rows are written to `dq_exceptions`.

This makes the project auditable and easier to operate as a repeatable data pipeline.

## Project Structure

```text
.
├── notebooks/
│   ├── 00_setup_real_data.py          # Download real UCI data into DBFS
│   ├── 01_bronze_ingestion.py         # Raw CSV to Bronze Delta
│   ├── 02_silver_transformations.py   # Clean orders, customers, products
│   ├── 03_gold_metrics.py             # KPI marts and retention cohorts
│   └── 04_data_quality_checks.py      # DQ checks and exception logging
├── sql/
│   ├── kpi_templates.sql              # Reusable metric definitions
│   └── dashboard_queries.sql          # Dashboard-ready queries
├── scripts/
│   ├── download_uci_online_retail.py  # Local downloader and CSV converter
│   └── smoke_test.py                  # Static project validation
├── docs/
│   └── data_dictionary.md             # Table and metric documentation
├── requirements.txt
├── .gitignore
└── README.md
```

## How To Run In Databricks

1. Create or open a Databricks workspace.
2. Import this repository into Databricks Repos.
3. Use a cluster with Spark and Delta support.
4. Run notebooks in order:

```text
00_setup_real_data.py
01_bronze_ingestion.py
02_silver_transformations.py
03_gold_metrics.py
04_data_quality_checks.py
```

Default widgets:

```text
catalog = main
schema = online_retail_lakehouse
raw_dir = dbfs:/tmp/online_retail_lakehouse/raw
```

If Unity Catalog is not enabled, replace the catalog/schema logic with your workspace database name.

## How To Run The Local Downloader

The Databricks setup notebook can download the dataset directly. For local preparation:

```bash
pip install -r requirements.txt
python scripts/download_uci_online_retail.py
```

This writes:

```text
data/raw/online_retail.csv
```

The raw data file is ignored by git to avoid committing a large third-party dataset.

## How To Validate The Repo Structure

```bash
python scripts/smoke_test.py
```

Expected output:

```text
project structure ok
databricks notebooks 5
```

## Why This Project Is Valuable

This project demonstrates several practical data engineering skills:

- designing a Bronze-Silver-Gold Lakehouse architecture;
- processing real transaction data rather than synthetic data;
- using Delta tables for reliable downstream analytics;
- building clean dimensional and metric-ready tables;
- standardizing business KPI definitions in SQL;
- adding data quality checks and exception logging;
- documenting assumptions and metric definitions for business users.

For a manager, the value is that the project shows both technical execution and business translation: raw order data becomes trusted metrics that analytics, product, and growth teams can reuse.

## Limitations

The project is intentionally scoped as a portfolio-ready Lakehouse prototype.

Known limitations:

- The source data is historical and covers 2010-2011 only.
- The dataset does not include web sessions, impressions, clicks, ad spend, or marketing campaign IDs.
- "DAU" is implemented as daily active purchasing customers, not app or website active users.
- Country is used as a geography/channel proxy because the dataset has no true acquisition channel field.
- Conversion rate cannot be measured directly because the dataset only contains transactions, not visits or product views.
- The pipeline uses overwrite mode for simplicity. Production pipelines should use incremental ingestion, merge logic, and orchestration.
- The data quality checks are illustrative. A production system should include stricter contracts, alerting, lineage, and SLA monitoring.

## Practical Extensions

1. Add incremental ingestion with Auto Loader or structured streaming.
2. Add a date dimension and more formal star-schema modelling.
3. Add RFM segmentation and customer lifetime value features.
4. Add dbt or Databricks Workflows for orchestration.
5. Add expectation-based data validation with Delta Live Tables or Great Expectations.
6. Build a Databricks SQL dashboard on top of the Gold tables.
7. Add mock web event data if conversion-rate modelling is required.

## Suggested Interview Narrative

> I built this as an end-to-end Databricks Lakehouse project using a real e-commerce transaction dataset. The goal was to show how raw transactional data can be transformed into trusted analytics assets through Bronze, Silver, and Gold layers. The pipeline standardizes KPI definitions such as purchasing customers, revenue, AOV, retention, and country-level performance, while also logging data quality failures and excluded records. I intentionally document the limitations, especially around conversion rate, because the source dataset contains orders but not website sessions.

