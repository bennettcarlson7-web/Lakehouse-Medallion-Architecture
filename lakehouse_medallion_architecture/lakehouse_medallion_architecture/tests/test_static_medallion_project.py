from pathlib import Path
import csv

ROOT = Path(__file__).resolve().parents[1]


def test_required_files_exist():
    required = [
        "src/medallion_pipeline.py",
        "data/input/orders.csv",
        "docs/architecture.md",
        "requirements.txt",
        "run_pipeline.sh",
    ]
    for rel_path in required:
        assert (ROOT / rel_path).exists(), f"Missing {rel_path}"


def test_sample_orders_have_expected_columns():
    with open(ROOT / "data/input/orders.csv", newline="", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        assert reader.fieldnames == [
            "order_id", "order_date", "customer_id", "customer_name", "email",
            "country", "city", "region", "product_id", "product_name",
            "category", "brand", "quantity", "unit_price", "status", "created_at",
        ]


def test_sample_revenue_calculation():
    with open(ROOT / "data/input/orders.csv", newline="", encoding="utf-8") as f:
        rows = list(csv.DictReader(f))
    completed_revenue = sum(
        int(row["quantity"]) * float(row["unit_price"])
        for row in rows
        if row["status"] == "completed"
    )
    assert round(completed_revenue, 2) == 2565.43


def test_pipeline_mentions_medallion_layers():
    content = (ROOT / "src/medallion_pipeline.py").read_text(encoding="utf-8")
    assert "build_bronze_layer" in content
    assert "build_silver_layer" in content
    assert "build_gold_layer" in content
    assert "parquet" in content
    assert "delta" in content
