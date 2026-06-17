# Lakehouse Medallion Architecture

This project demonstrates a small lakehouse pipeline with Bronze, Silver, and Gold layers using Parquet by default and optional Delta Lake support.

## Business goal

The pipeline processes ecommerce order data and creates analytics-ready tables for common reporting questions:

- Daily revenue
- Revenue by category
- Customer lifetime value
- Product performance

## Data flow

```text
CSV source data
      ↓
Bronze raw layer
      ↓
Silver cleaned layer
      ↓
Gold analytics layer
      ↓
BI / analytics queries
```

## Bronze layer

Path:

```text
output/bronze/orders_raw/
```

Purpose:

- Preserve raw source records
- Store all fields as close to source as possible
- Add ingestion metadata

Added metadata fields:

- `source_file`
- `ingested_at`
- `bronze_load_date`

Bronze is useful for replay, audit, and debugging.

## Silver layer

Path:

```text
output/silver/orders_clean/
```

Purpose:

- Cast fields to correct types
- Remove invalid rows
- Deduplicate by `order_id`
- Standardize strings
- Add derived fields

Cleaning rules:

- `order_id` must not be null
- `order_date` must parse as a date
- `customer_id` and `product_id` must not be null
- `quantity` must be greater than 0
- `unit_price` must be greater than or equal to 0
- `status` must be one of `completed`, `pending`, or `cancelled`

Derived fields:

- `total_amount`
- `order_year`
- `order_month`
- `order_day`

## Gold layer

Path:

```text
output/gold/
```

Gold tables:

| Table | Purpose |
|---|---|
| `daily_sales` | Daily order count, units sold, revenue, and average order value |
| `sales_by_category` | Revenue and volume by product category |
| `customer_lifetime_value` | Customer-level order count, lifetime revenue, and average order value |
| `product_performance` | Product-level units sold and revenue |

Gold tables only include completed orders because cancelled and pending orders should not count as realized revenue.

## Storage format

The default output format is Parquet:

```bash
python -m src.medallion_pipeline --format parquet
```

Delta Lake can be used when `delta-spark` is installed and Spark is configured for Delta:

```bash
python -m src.medallion_pipeline --format delta
```

## Why this architecture matters

Bronze, Silver, and Gold layers separate raw ingestion, data cleaning, and business-ready analytics. This makes pipelines easier to test, debug, replay, and scale.
