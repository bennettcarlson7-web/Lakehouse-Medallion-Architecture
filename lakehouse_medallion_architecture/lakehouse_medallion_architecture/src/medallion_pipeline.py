"""Lakehouse Medallion Architecture demo pipeline.

Bronze: raw ingested orders with metadata.
Silver: cleaned, typed, deduplicated orders.
Gold: analytics-ready tables for reporting.

Default storage format is Parquet so the project runs with standard PySpark.
Pass --format delta when delta-spark is installed and your Spark session is configured for Delta Lake.
"""
from __future__ import annotations

import argparse
import json
from dataclasses import dataclass
from pathlib import Path
from typing import Dict

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T


ALLOWED_STATUSES = ["completed", "pending", "cancelled"]


@dataclass(frozen=True)
class PipelineConfig:
    input_path: str
    output_path: str
    storage_format: str = "parquet"
    app_name: str = "LakehouseMedallionArchitecture"


def create_spark_session(app_name: str = "LakehouseMedallionArchitecture") -> SparkSession:
    """Create a local Spark session for the lakehouse demo."""
    return (
        SparkSession.builder.appName(app_name)
        .master("local[*]")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )


def _orders_schema() -> T.StructType:
    # Read Bronze as strings first to preserve raw source fidelity.
    return T.StructType(
        [
            T.StructField("order_id", T.StringType(), True),
            T.StructField("order_date", T.StringType(), True),
            T.StructField("customer_id", T.StringType(), True),
            T.StructField("customer_name", T.StringType(), True),
            T.StructField("email", T.StringType(), True),
            T.StructField("country", T.StringType(), True),
            T.StructField("city", T.StringType(), True),
            T.StructField("region", T.StringType(), True),
            T.StructField("product_id", T.StringType(), True),
            T.StructField("product_name", T.StringType(), True),
            T.StructField("category", T.StringType(), True),
            T.StructField("brand", T.StringType(), True),
            T.StructField("quantity", T.StringType(), True),
            T.StructField("unit_price", T.StringType(), True),
            T.StructField("status", T.StringType(), True),
            T.StructField("created_at", T.StringType(), True),
        ]
    )


def build_bronze_layer(spark: SparkSession, input_path: str) -> DataFrame:
    """Load raw CSV rows and add ingestion metadata."""
    return (
        spark.read.option("header", True)
        .schema(_orders_schema())
        .csv(input_path)
        .withColumn("source_file", F.input_file_name())
        .withColumn("ingested_at", F.current_timestamp())
        .withColumn("bronze_load_date", F.current_date())
    )


def build_silver_layer(bronze_df: DataFrame) -> DataFrame:
    """Clean, cast, deduplicate, and validate order records."""
    typed = bronze_df.select(
        F.col("order_id").cast("long").alias("order_id"),
        F.to_date("order_date").alias("order_date"),
        F.col("customer_id").cast("long").alias("customer_id"),
        F.trim("customer_name").alias("customer_name"),
        F.lower(F.trim("email")).alias("email"),
        F.trim("country").alias("country"),
        F.trim("city").alias("city"),
        F.trim("region").alias("region"),
        F.col("product_id").cast("long").alias("product_id"),
        F.trim("product_name").alias("product_name"),
        F.trim("category").alias("category"),
        F.trim("brand").alias("brand"),
        F.col("quantity").cast("int").alias("quantity"),
        F.col("unit_price").cast("double").alias("unit_price"),
        F.lower(F.trim("status")).alias("status"),
        F.to_timestamp("created_at").alias("created_at"),
        "source_file",
        "ingested_at",
    )

    valid = typed.where(
        (F.col("order_id").isNotNull())
        & (F.col("order_date").isNotNull())
        & (F.col("customer_id").isNotNull())
        & (F.col("product_id").isNotNull())
        & (F.col("quantity") > 0)
        & (F.col("unit_price") >= 0)
        & (F.col("status").isin(ALLOWED_STATUSES))
    )

    return (
        valid.dropDuplicates(["order_id"])
        .withColumn("total_amount", F.round(F.col("quantity") * F.col("unit_price"), 2))
        .withColumn("order_year", F.year("order_date"))
        .withColumn("order_month", F.month("order_date"))
        .withColumn("order_day", F.dayofmonth("order_date"))
    )


def build_gold_layer(silver_df: DataFrame) -> Dict[str, DataFrame]:
    """Create analytics-ready Gold layer tables."""
    completed = silver_df.where(F.col("status") == "completed")

    daily_sales = completed.groupBy("order_date").agg(
        F.countDistinct("order_id").alias("order_count"),
        F.sum("quantity").alias("units_sold"),
        F.round(F.sum("total_amount"), 2).alias("revenue"),
        F.round(F.avg("total_amount"), 2).alias("avg_order_value"),
    ).orderBy("order_date")

    sales_by_category = completed.groupBy("category").agg(
        F.countDistinct("order_id").alias("order_count"),
        F.sum("quantity").alias("units_sold"),
        F.round(F.sum("total_amount"), 2).alias("revenue"),
    ).orderBy(F.desc("revenue"))

    customer_lifetime_value = completed.groupBy(
        "customer_id", "customer_name", "email", "country", "city", "region"
    ).agg(
        F.countDistinct("order_id").alias("orders"),
        F.round(F.sum("total_amount"), 2).alias("lifetime_value"),
        F.round(F.avg("total_amount"), 2).alias("avg_order_value"),
    ).orderBy(F.desc("lifetime_value"))

    product_performance = completed.groupBy("product_id", "product_name", "category", "brand").agg(
        F.countDistinct("order_id").alias("order_count"),
        F.sum("quantity").alias("units_sold"),
        F.round(F.sum("total_amount"), 2).alias("revenue"),
    ).orderBy(F.desc("revenue"))

    return {
        "daily_sales": daily_sales,
        "sales_by_category": sales_by_category,
        "customer_lifetime_value": customer_lifetime_value,
        "product_performance": product_performance,
    }


def write_table(df: DataFrame, path: str, storage_format: str = "parquet", mode: str = "overwrite") -> None:
    """Write a DataFrame to Parquet or Delta."""
    if storage_format not in {"parquet", "delta"}:
        raise ValueError("storage_format must be 'parquet' or 'delta'")
    df.write.mode(mode).format(storage_format).save(path)


def run_pipeline(config: PipelineConfig) -> Dict[str, int]:
    spark = create_spark_session(config.app_name)
    spark.sparkContext.setLogLevel("WARN")

    output_root = Path(config.output_path)
    bronze_path = str(output_root / "bronze" / "orders_raw")
    silver_path = str(output_root / "silver" / "orders_clean")
    gold_root = output_root / "gold"

    bronze = build_bronze_layer(spark, config.input_path)
    silver = build_silver_layer(bronze)
    gold_tables = build_gold_layer(silver)

    write_table(bronze, bronze_path, config.storage_format)
    write_table(silver, silver_path, config.storage_format)
    for table_name, table_df in gold_tables.items():
        write_table(table_df, str(gold_root / table_name), config.storage_format)

    metrics = {
        "bronze_rows": bronze.count(),
        "silver_rows": silver.count(),
        "gold_tables": len(gold_tables),
    }
    for table_name, table_df in gold_tables.items():
        metrics[f"gold_{table_name}_rows"] = table_df.count()

    output_root.mkdir(parents=True, exist_ok=True)
    with open(output_root / "run_summary.json", "w", encoding="utf-8") as f:
        json.dump(metrics, f, indent=2, sort_keys=True)

    print(json.dumps(metrics, indent=2, sort_keys=True))
    spark.stop()
    return metrics


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Run Lakehouse Medallion Architecture demo pipeline")
    parser.add_argument("--input", default="data/input/orders.csv", help="Input CSV path")
    parser.add_argument("--output", default="output", help="Lakehouse output root")
    parser.add_argument("--format", default="parquet", choices=["parquet", "delta"], help="Storage format")
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    run_pipeline(PipelineConfig(input_path=args.input, output_path=args.output, storage_format=args.format))


if __name__ == "__main__":
    main()
