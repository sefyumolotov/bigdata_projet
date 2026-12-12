#!/usr/bin/env bash
# Etape 5 - verification independante n.1 : Trino relit les tables Iceberg ecrites par Spark
# et recalcule le classement a partir de silver ; l'ecart avec gold doit etre de 0 ligne.
set -euo pipefail
cd "$(dirname "$0")"
source ./00_env.sh
banner "05 VERIFICATION TRINO (catalogue Iceberg 'lake')"
Q="$(cat gold_liaisons.sql)"
trino_sql() { kubectl exec deploy/trino -- trino --catalog lake --output-format "${2:-ALIGNED}" --execute "$1" 2>&1 | grep -v -E "^WARNING|jline" ; }

trino_sql "SELECT node_version, coordinator, state FROM system.runtime.nodes"
trino_sql "SHOW SCHEMAS FROM lake"
trino_sql "SELECT 'bronze' AS couche, count(*) AS lignes FROM lake.bronze.tgv_regularite
           UNION ALL SELECT 'silver', count(*) FROM lake.silver.tgv_liaisons
           UNION ALL SELECT 'gold', count(*) FROM lake.gold.ponctualite_liaisons ORDER BY 1"

echo "--- ecart entre gold (Spark) et le recalcul Trino depuis silver (attendu : 0 et 0) ---"
COLS="service, gare_depart, gare_arrivee, nb_mois, trains_circules, trains_retard_arrivee, taux_retard_arrivee_pct"
START=$(date +%s.%N)
trino_sql "WITH recalcul AS ($Q)
  SELECT (SELECT count(*) FROM (SELECT $COLS FROM recalcul EXCEPT SELECT $COLS FROM lake.gold.ponctualite_liaisons)) AS trino_absent_de_gold,
         (SELECT count(*) FROM (SELECT $COLS FROM lake.gold.ponctualite_liaisons EXCEPT SELECT $COLS FROM recalcul)) AS gold_absent_de_trino"
echo "[temps] recalcul + comparaison Trino : $(echo "$(date +%s.%N) - $START" | bc) s"

echo "--- TOP 10 recalcule par Trino ---"
mkdir -p ../out
trino_sql "SELECT gare_depart, gare_arrivee, trains_circules, trains_retard_arrivee, taux_retard_arrivee_pct
           FROM ($Q) ORDER BY taux_retard_arrivee_pct DESC, trains_circules DESC LIMIT 10" CSV_HEADER_UNQUOTED | tee ../out/top10_trino.csv
