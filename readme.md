# ShopFlow: End-to-End Data Engineering Pipeline

An end-to-end retail data pipeline that integrates PostgreSQL orders, customer CSV data, and product JSON data using **PySpark**, stores data in **Delta Lake** using the **Bronze–Silver–Gold** architecture, and orchestrates processing with **Apache Airflow**.

## Project Overview

ShopFlow processes retail order data from multiple sources, validates and cleans the records, and produces analytics-ready sales and customer reports. Delta Lake MERGE is used to insert new orders and update changed orders in the Silver layer.

### Objectives

- Ingest orders from PostgreSQL, customers from CSV, and products from JSON.
- Store source snapshots in Bronze Delta tables.
- Clean, validate, and deduplicate data in Silver tables.
- Generate daily sales and Customer 360 reports in Gold tables.
- Implement data-quality checks and incremental Silver upserts.
- Orchestrate the workflow through an Airflow DAG.

## Tech Stack

| Technology | Purpose |
|---|---|
| Python 3.11 | Pipeline scripts |
| PostgreSQL | Orders source database |
| PySpark 3.5.3 | Data ingestion and transformation |
| Delta Lake 3.2.1 | Delta tables and MERGE |
| Apache Airflow 3.4.0 | Workflow orchestration |
| Ubuntu WSL 2 | Local execution environment |
| VS Code | Development |
| uv | Python environment and package management |

## Architecture

```text
PostgreSQL (orders) ----+
Customers CSV ----------+--> PySpark --> Bronze Delta --> Silver Delta --> Gold Delta
Products JSON ----------+                      |               |              |
                                            Raw data     Cleaned data    Analytics
                                                          + MERGE        reports

Airflow: bronze --> incremental_silver --> quality_checks --> gold
```

## Project Structure

```text
capstone/
├── data/
│   ├── customers.csv
│   └── products.json
├── jobs/
│   ├── spark_config.py
│   ├── ingest_orders.py
│   ├── ingest_customers.py
│   ├── ingest_products.py
│   ├── build_bronze.py
│   ├── build_silver.py
│   ├── build_gold.py
│   ├── incremental_orders.py
│   ├── dq_checks.py
│   ├── verify_bronze.py
│   └── verify_silver.py
├── dags/
│   └── shopflow_dag.py
├── bronze/                  # Generated Delta tables
├── silver/                  # Generated Delta tables
├── gold/                    # Generated Delta tables
├── .env                     # Local secrets; do not commit
└── README.md
```

The `bronze/`, `silver/`, and `gold/` directories are generated during execution. The `venv/` environment is local and should not be committed.

## Data Sources

### 1. Orders: PostgreSQL

Database: `shopflow`; table: `orders`.

| Column | Description |
|---|---|
| `order_id` | Unique order identifier |
| `customer_id` | Customer reference |
| `product_id` | Product reference |
| `amount` | Order amount |
| `status` | Order status |
| `order_ts` | Order timestamp |
| `updated_at` | Last update timestamp |

### 2. Customers: CSV

`data/customers.csv` contains `customer_id`, `customer_name`, and `city`.

### 3. Products: JSON

`data/products.json` contains `product_id`, `product_name`, and `category`.

The initial sample used **5 orders, 3 customers, and 3 products**.

## Setup and Installation

### Prerequisites

- Ubuntu WSL 2 with Java 17
- Python 3.11 and `uv`
- PostgreSQL running and accessible from Ubuntu
- Network access for Spark JDBC and Delta dependencies on first use

### 1. Open the project

Run in an **Ubuntu WSL terminal**, from the project directory:

```bash
cd ~/capstone
```

### 2. Create and activate the project environment

```bash
uv venv --python 3.11 venv
source venv/bin/activate
```

### 3. Install dependencies

```bash
uv pip install pyspark==3.5.3 delta-spark==3.2.1
uv pip install pandas psycopg2-binary python-dotenv pytest
```

### 4. Configure PostgreSQL

Create `.env` in the project root:

```dotenv
DB_HOST=localhost
DB_PORT=5432
DB_NAME=shopflow
DB_USER=postgres
DB_PASSWORD=replace_with_your_password
```

**Never commit `.env` or share database credentials.** Verify connectivity:

```bash
psql -h localhost -U postgres -d shopflow -W
```

In PostgreSQL, check the source table:

```sql
SELECT COUNT(*) FROM orders;
```

### 5. Install and run Airflow separately

Airflow uses a **separate Python environment** to avoid dependency conflicts with PySpark:

```bash
uv venv --python 3.11 ~/airflow/airflow_venv
source ~/airflow/airflow_venv/bin/activate
export AIRFLOW_VERSION=3.4.0
export PYTHON_VERSION=3.11
export CONSTRAINT_URL="https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-${PYTHON_VERSION}.txt"
uv pip install "apache-airflow==${AIRFLOW_VERSION}" --constraint "${CONSTRAINT_URL}"
airflow standalone
```

Keep the standalone terminal running. Open [Airflow](http://localhost:8080) and sign in using the credentials generated during initial startup. Make the DAG discoverable in Airflow's configured DAG directory; for the default `~/airflow/dags` directory:

```bash
mkdir -p ~/airflow/dags
ln -s ~/capstone/dags/shopflow_dag.py ~/airflow/dags/shopflow_dag.py
```

Check the configured DAG directory with:

```bash
~/airflow/airflow_venv/bin/airflow config get-value core dags_folder
```

## Pipeline Implementation

### Bronze Layer

`jobs/build_bronze.py` reads the three sources and writes raw Delta tables:

- `bronze/orders`
- `bronze/customers`
- `bronze/products`

The current implementation uses **full-snapshot overwrite** in Bronze.

### Silver Layer

`jobs/build_silver.py` validates and deduplicates records. Order checks include required IDs, nonnegative amounts, supported statuses, and update timestamps. For duplicate order IDs, the latest update is retained. Customer and product records are deduplicated by ID.

`jobs/incremental_orders.py` applies Delta **MERGE** to `silver/orders`:

- Update a matching order when the incoming `updated_at` is newer.
- Insert an order when its ID is not present.
- Preserve unchanged orders.

**Important:** MERGE is incremental at the Silver layer; the current Bronze extraction is not yet a watermark-based incremental source read.

### Gold Layer

`jobs/build_gold.py` joins cleaned orders, customers, and products and generates:

- **Daily Sales:** `order_date`, `city`, `category`, `total_revenue`, `total_orders`, `total_customers`.
- **Customer 360:** `customer_id`, `customer_name`, `city`, `total_orders`, `lifetime_value`.

The demonstration excludes cancelled orders but includes placed and shipped orders in the revenue calculation. A production implementation should define revenue recognition explicitly.

### Data Quality

`jobs/dq_checks.py` validates:

- Null order IDs
- Duplicate order IDs
- Negative amounts
- Invalid order statuses
- Missing customer references
- Missing product references

The script exits with a nonzero status if checks fail.

## Running the Pipeline Manually

Activate the **ShopFlow** environment:

```bash
cd ~/capstone
source venv/bin/activate
```

Run ingestion checks:

```bash
python jobs/ingest_orders.py
python jobs/ingest_customers.py
python jobs/ingest_products.py
```

Run the initial layer build and verification:

```bash
python jobs/build_bronze.py
python jobs/verify_bronze.py
python jobs/build_silver.py
python jobs/verify_silver.py
python jobs/dq_checks.py
python jobs/build_gold.py
```

For subsequent changed-order upserts after refreshing Bronze:

```bash
python jobs/incremental_orders.py
python jobs/dq_checks.py
python jobs/build_gold.py
```

Do not rerun `build_silver.py` during incremental testing unless a full Silver reset is intended, because it overwrites Silver tables.

## Airflow Orchestration

DAG ID: **`shopflow_pipeline`**

```text
bronze
  |
  v
incremental_silver
  |
  v
quality_checks
  |
  v
gold
```

The DAG is configured with a daily schedule, `catchup=False`, one retry, and a five-minute retry delay. Each task launches the corresponding job using the ShopFlow virtual environment.

**Run from the UI:** Open [Airflow](http://localhost:8080), find `shopflow_pipeline`, select **Trigger**, and inspect the task instances and logs.

The DAG currently refreshes Bronze and MERGEs **orders** into Silver. Silver customer/product refreshes are not yet included in the scheduled workflow.

## Execution Results

A manual Airflow run on **8 December 2026** completed with all four tasks in **Success** state:

| Task | Status | Duration |
|---|---|---:|
| `bronze` | Success | 27.9 s |
| `incremental_silver` | Success | 25.9 s |
| `quality_checks` | Success | 19.8 s |
| `gold` | Success | 24.5 s |

Initial ingestion and verification used 5 orders, 3 customers, and 3 products. The initial Silver MERGE test retained **5 orders** without duplication. A proposed six-order insert/update scenario was not confirmed in the available execution evidence.

## Troubleshooting Notes

| Issue | Resolution |
|---|---|
| Windows PySpark Hadoop utility errors | Run Spark in Ubuntu WSL. |
| Incompatible Python environment | Use Python 3.11 in a dedicated Linux virtual environment. |
| PostgreSQL authentication failure | Verify server, username, and password in `.env`. |
| Products unexpectedly counted as 16 | Correct the Ubuntu script to read multiline `products.json`, not the old CSV path. |
| `products.json` not found | Ensure the file is in `~/capstone/data/`, not only the Windows project copy. |
| `python: command not found` | Activate `~/capstone/venv` before running Python commands. |
| DAG file permission denied | Edit the Python file rather than executing it directly. |
| Airflow DAG symlink failed | Create the Airflow DAG directory before linking the file. |

## Known Limitations and Future Improvements

- Implement `updated_at` watermark-based ingestion from PostgreSQL instead of Bronze snapshot overwrite.
- Refresh Silver customers and products within the Airflow DAG.
- Add invalid-record quarantine tables and automated reconciliation of Gold totals.
- Test inserts, updates, reruns, retries, and backfills with automated tests.
- Define recognized-revenue rules and add monitoring/alerts.
- Replace local Airflow standalone with a production-appropriate deployment if required.

## Security and GitHub

Recommended `.gitignore`:

```gitignore
.env
venv/
__pycache__/
.pytest_cache/
bronze/
silver/
gold/
*.log
```

Do not commit credentials, local environments, or generated Delta datasets unless explicitly required and reviewed.

## Conclusion

ShopFlow demonstrates an end-to-end local retail data engineering pipeline with heterogeneous source ingestion, Delta Lake medallion processing, data-quality checks, incremental Silver upserts, and Apache Airflow orchestration. A manual Airflow run successfully completed all four workflow tasks. Further work focuses on production-grade incremental extraction, complete dimension refreshes, and stronger automated validation.
