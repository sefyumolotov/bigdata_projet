#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
source src/00_env.sh
banner "06 VERIFICATION DUCKDB : top 10 recalcule depuis le CSV brut (S3)"
mkdir -p out
START=$(date +%s.%N)
duckdb -init /dev/null < src/06_verify_duckdb.sql
echo "[temps] DuckDB (lecture S3 + nettoyage + agregat) : $(echo "$(date +%s.%N) - $START" | bc) s"
echo "--- comparaison numerique top10 Trino (tables Iceberg) vs DuckDB (CSV brut) ---"
python3 - <<'PY'
import csv
def load(p):
    return [(r["gare_depart"], r["gare_arrivee"], int(r["trains_circules"]),
             int(r["trains_retard_arrivee"]), round(float(r["taux_retard_arrivee_pct"]), 2))
            for r in csv.DictReader(open(p))]
a, b = load("out/top10_trino.csv"), load("out/top10_duckdb.csv")
print("lignes :", len(a), len(b))
print("RESULTAT :", "IDENTIQUE - verification OK" if a == b else "DIFFERENT")
for x, y in zip(a, b):
    if x != y:
        print("  trino :", x, "\n  duckdb:", y)
PY
