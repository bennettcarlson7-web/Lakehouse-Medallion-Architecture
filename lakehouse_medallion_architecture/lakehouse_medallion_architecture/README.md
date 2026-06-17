# Lakehouse Medallion Architecture

A portfolio-ready PySpark project that designs Bronze, Silver, and Gold lakehouse layers using Parquet by default and optional Delta Lake storage.

## Architecture

```text
API / CSV Data Source
        ↓
Bronze raw layer
        ↓
Silver cleaned layer
        ↓
Gold analytics layer
        ↓
BI / reporting tables
```

## Project structure

```text
lakehouse_medallion_architecture/
├── src/
│   ├── __init__.py
│   └── medallion_pipeline.py
├── data/
│   └── input/
│       ├── orders.csv
│       └── orders_bad.csv
├── docs/
│   └── architecture.md
├── tests/
│   ├── test_static_medallion_project.py
│   └── test_pyspark_medallion_pipeline.py
├── output/
│   ├── bronze/
│   ├── silver/
│   └── gold/
├── requirements.txt
├── pyproject.toml
└── run_pipeline.sh
```

## Step 1: Create Bronze raw layer

The Bronze layer reads raw CSV orders and adds ingestion metadata:

- `source_file`
- `ingested_at`
- `bronze_load_date`

Output:

```text
output/bronze/orders_raw/
```

## Step 2: Build cleaned Silver layer

The Silver layer validates and cleans the raw records:

- Casts IDs and numeric fields
- Parses dates and timestamps
- Standardizes strings
- Filters invalid rows
- Deduplicates by `order_id`
- Creates `total_amount`

Output:

```text
output/silver/orders_clean/
```

## Step 3: Create analytics-ready Gold layer

Gold tables include:

```text
daily_sales
sales_by_category
customer_lifetime_value
product_performance
```

Output:

```text
output/gold/
```

## Step 4: Save as Parquet or Delta

Default run with Parquet:

```bash
python -m src.medallion_pipeline --input data/input/orders.csv --output output --format parquet
```

Optional Delta run:

```bash
python -m src.medallion_pipeline --input data/input/orders.csv --output output --format delta
```

Delta requires `delta-spark` and Delta-enabled Spark configuration.

## Step 5: Run the project

Create and activate a virtual environment:

```bash
python -m venv .venv
source .venv/bin/activate
python -m pip install --upgrade pip
pip install -r requirements.txt
```

On Windows PowerShell:

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install --upgrade pip
pip install -r requirements.txt
```

Run the pipeline:

```bash
python -m src.medallion_pipeline --input data/input/orders.csv --output output
```

Or use the helper script:

```bash
chmod +x run_pipeline.sh
./run_pipeline.sh
```

## Expected output folders

```text
output/
├── bronze/
│   └── orders_raw/
├── silver/
│   └── orders_clean/
├── gold/
│   ├── daily_sales/
│   ├── sales_by_category/
│   ├── customer_lifetime_value/
│   └── product_performance/
└── run_summary.json
```

## Expected metrics

```text
Bronze rows: 10
Silver rows: 10
Gold tables: 4
Completed-order revenue: 2565.43
```

## Run tests

```bash
pytest -q
```

If PySpark is not installed, the Spark integration test is skipped and static validation tests still run.

## Documentation

See:

```text
docs/architecture.md
```
