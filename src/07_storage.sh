#!/usr/bin/env bash
# Etape 7 - preuve du contenu du bucket (raw + tables) et mesure du volume par couche.
set -euo pipefail
source "$(dirname "$0")/00_env.sh"
banner "07 CONTENU S3 : s3://$BUCKET/$PREFIX/"
mc ls "s3/$BUCKET/$PREFIX/raw/"
echo "--- volume par zone ---"
for z in raw warehouse/bronze warehouse/silver warehouse/gold; do
  echo "$(mc du "s3/$BUCKET/$PREFIX/$z" | awk '{print $1, $2, $3}')  $z"
done
echo "--- fichiers de donnees Parquet (silver, gold) ---"
mc ls --recursive "s3/$BUCKET/$PREFIX/warehouse/" | grep -E '(silver|gold).*\.parquet$' | awk '{print $1, $2, $4, $5, $NF}'
echo "--- nombre d'objets par couche ---"
for z in bronze silver gold; do
  echo "$z : $(mc ls --recursive "s3/$BUCKET/$PREFIX/warehouse/$z/" | wc -l) objets"
done
