import importlib.util
from pathlib import Path

import pytest

pyspark_available = importlib.util.find_spec("pyspark") is not None
pytestmark = pytest.mark.skipif(not pyspark_available, reason="PySpark is not installed")

if pyspark_available:
    from src.medallion_pipeline import create_spark_session, build_bronze_layer, build_silver_layer, build_gold_layer

ROOT = Path(__file__).resolve().parents[1]


def test_medallion_pipeline_counts():
    spark = create_spark_session("MedallionPipelineTest")
    spark.sparkContext.setLogLevel("ERROR")
    bronze = build_bronze_layer(spark, str(ROOT / "data/input/orders.csv"))
    silver = build_silver_layer(bronze)
    gold = build_gold_layer(silver)

    assert bronze.count() == 10
    assert silver.count() == 10
    assert gold["daily_sales"].count() == 5
    assert gold["sales_by_category"].count() == 3

    spark.stop()
