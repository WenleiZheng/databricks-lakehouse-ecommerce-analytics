# Online Retail lakehouse (Databricks-style, Delta Lake)

A Bronze / Silver / Gold pipeline over the public UCI Online Retail dataset (541,909 invoice lines,
December 2010 to December 2011), written so that every excluded line is accounted for.

![CI](https://github.com/WenleiZheng/databricks-lakehouse-ecommerce-analytics/actions/workflows/ci.yml/badge.svg)

![Number of input lines that are valid sales or excluded, by exclusion reason](docs/line_accounting.png)

## In 30 seconds

| | |
|---|---|
| **Problem** | Sales figures are hard to trust when lines are dropped without a trace. |
| **Approach** | A Bronze, Silver and Gold pipeline in PySpark and Delta Lake that gives each excluded line one reason. |
| **Finding** | 392,692 of 541,909 lines are valid sales, and a missing customer id is the largest exclusion. |
| **Limit** | It runs on local Spark and has not been verified on a Databricks workspace. |

## What the data says

From [results/metrics.json](results/metrics.json), produced by `scripts/run_local.py`:

| | |
|---|---|
| Valid sales lines | 392,692 of 541,909 (72.5%) |
| Largest exclusion | 132,220 lines with no customer id |
| Gross revenue | GBP 8.89M over 18,532 orders from 4,338 customers |
| Cancellation invoices (with a customer id) | GBP -611k |
| Month-1 retention | 19.9% (pooled over the January to October 2011 cohorts) |

Gross revenue is not net revenue. Removing cancellation invoices does not remove the sales they
cancel: the largest valid line, GBP 168,470, is an order (581483) that was cancelled 12 minutes
later (C581484). Netting needs a matching rule between cancellations and sales, which the source
does not provide.

The cancellation figure is the raw sum of those lines, not a clean value of returned goods. It includes
33 exact duplicate lines (GBP -2.7k). After removing them, GBP -137k is not merchandise: manual
adjustments (-112k), postage and carriage (-11k), CRUK commission (-8k) and discounts (-6k).

## How it works

```mermaid
flowchart LR
  A[UCI XLSX] --> B[Bronze: all text]
  B --> C[classify each line]
  C --> S[Silver: orders, customers]
  C --> E[silver_exceptions: one reason per line]
  S --> G[Gold: daily KPIs, retention, country, product]
  G --> Q[quality checks and SQL]
```

- [retail/transforms.py](retail/transforms.py): all business rules, as DataFrame functions with no I/O.
- [notebooks/](notebooks): Databricks source-format notebooks that read tables, call those functions and write Delta.
- [sql/dashboard_queries.sql](sql/dashboard_queries.sql): queries over the Gold tables.
- Quality checks: Bronze = Silver + exceptions, Silver lines unique and valid, Gold revenue = Silver revenue. A failed check raises and stops the job.

## Run locally

Needs Python 3.11 and Java 17.

```bash
pip install -r requirements.txt
ruff check .
pytest -q
python scripts/download_uci_online_retail.py   # about 23 MB, from archive.ics.uci.edu
python scripts/run_local.py                    # runs notebooks 01-04 and the SQL
```

## Run on Databricks

Add the repository as a Git folder and run notebooks `00` to `04` in order. Widgets `catalog` and
`schema` default to `main.online_retail_lakehouse`; set `catalog` to empty without Unity Catalog.
Create the catalog beforehand.

This path has **not** been verified on a Databricks workspace. The local run executes notebooks
01-04 on open-source Spark 3.5 and Delta 3.2 with stand-ins for `dbutils` and `display`; notebook 00
(download into DBFS) is not exercised, and workspaces that disable DBFS need another `raw_path`.

## Design decisions

- **Bronze is text only.** Type casting happens in Silver, so a bad value becomes an `unparseable` exception instead of a silent null at load time.
- **One exclusion reason per line**, applied in a fixed order, which is what makes the reconciliation check possible.
- **Exact duplicate lines are removed** (5,192). The source has no line id, so a real repeat of the same item on the same invoice cannot be told apart from a double load.
- **Customer grain ignores country**, because some customers order from several and would otherwise be counted in two cohorts.

## Limitations

- Full overwrite on every run; no incremental load, merge or orchestration.
- Non-merchandise stock codes (postage, manual adjustments) are kept in revenue and product tables.
- The first cohort (December 2010) includes existing customers, and December 2011 is a partial month.
- No sessions or marketing data, so no conversion or acquisition-channel metrics.

Data: Chen, D. (2015). Online Retail. UCI Machine Learning Repository, https://doi.org/10.24432/C5BW33 (CC BY 4.0). The raw file is not committed.
