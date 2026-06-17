#!/usr/bin/env bash
set -euo pipefail
python -m src.medallion_pipeline --input data/input/orders.csv --output output --format parquet
