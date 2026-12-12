#!/usr/bin/env bash
# Variables communes. A sourcer : `source src/00_env.sh`
# Les identifiants S3 (STS, 12 h) ne sont jamais dans le depot : ils viennent de ~/.s3env
# (voir README, section Prerequis).
[ -f "$HOME/.s3env" ] && source "$HOME/.s3env"
export BUCKET="${BUCKET:-user-${KUBERNETES_NAMESPACE#user-}}"
export PREFIX="bigdata_project"
export RAW_KEY="$PREFIX/raw/regularite-mensuelle-tgv-aqst.csv"
export WAREHOUSE="s3a://$BUCKET/$PREFIX/warehouse"
export DATA_URL="https://ressources.data.sncf.com/api/explore/v2.1/catalog/datasets/regularite-mensuelle-tgv-aqst/exports/csv?delimiter=%3B&use_labels=true"
export PG_PASSWORD="$(kubectl get secret iceberg-pg -o jsonpath='{.data.password}' 2>/dev/null | base64 -d)"

banner() {  # en-tete de preuve : date, namespace, pod
  echo "=================================================================="
  echo "== $1"
  echo "== $(date '+%Y-%m-%d %H:%M:%S %Z') | namespace=$KUBERNETES_NAMESPACE | pod=$HOSTNAME"
  echo "=================================================================="
}

# bc est absent de l'image vscode-pyspark : equivalent minimal en Python
command -v bc >/dev/null || bc() { python3 -c "import sys; print(round(eval(sys.stdin.read().split(chr(59))[-1]),2))"; }
