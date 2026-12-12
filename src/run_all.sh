#!/usr/bin/env bash
# Rejoue tout le pipeline. Idempotent : chaque table est recreee (createOrReplace).
set -euo pipefail
cd "$(dirname "$0")/.."
source src/00_env.sh
bash src/01_ingest.sh
python src/02_bronze.py
python src/03_silver.py
python src/04_gold.py
bash src/05_verify_trino.sh
bash src/06_verify_duckdb.sh
bash src/07_storage.sh
