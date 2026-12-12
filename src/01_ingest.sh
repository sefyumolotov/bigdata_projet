#!/usr/bin/env bash
# Etape 1 - telechargement du CSV public et depot tel quel dans la zone raw du S3.
set -euo pipefail
source "$(dirname "$0")/00_env.sh"
banner "01 INGEST : source SNCF -> s3://$BUCKET/$RAW_KEY"

mkdir -p data
if [ ! -f data/tgv.csv ]; then
  curl -sL -o data/tgv.csv "$DATA_URL"
fi
SIZE=$(stat -c %s data/tgv.csv)
echo "taille brute : $SIZE octets ($(echo "scale=2; $SIZE/1000000" | bc) Mo) - lignes physiques : $(wc -l < data/tgv.csv)"
if [ "$SIZE" -lt 1000000 ] || [ "$SIZE" -gt 5000000 ]; then
  echo "ERREUR : taille hors de la fourchette 1-5 Mo" >&2; exit 1
fi
sha256sum data/tgv.csv

mc mb --ignore-existing "s3/$BUCKET"
mc cp data/tgv.csv "s3/$BUCKET/$RAW_KEY"
echo "--- contenu de la zone raw ---"
mc ls "s3/$BUCKET/$PREFIX/raw/"
