#!/usr/bin/env bash
# Deploie Postgres (catalogue Iceberg) et Trino dans le namespace courant.
set -euo pipefail
cd "$(dirname "$0")/.."
source src/00_env.sh
banner "DEPLOIEMENT K8S : iceberg-pg + trino"
kubectl get secret iceberg-pg >/dev/null 2>&1 || \
  kubectl create secret generic iceberg-pg --from-literal=password="$(openssl rand -hex 16)"
kubectl create configmap lake-env --from-literal=WAREHOUSE="$WAREHOUSE" --dry-run=client -o yaml | kubectl apply -f -
# secret s3-credentials : identifiants STS temporaires (12 h) issus de ~/.s3env, jamais dans le depot
kubectl create secret generic s3-credentials \
  --from-literal=AWS_ACCESS_KEY_ID="$AWS_ACCESS_KEY_ID" \
  --from-literal=AWS_SECRET_ACCESS_KEY="$AWS_SECRET_ACCESS_KEY" \
  --from-literal=AWS_SESSION_TOKEN="$AWS_SESSION_TOKEN" \
  --from-literal=S3_ENDPOINT_URL="https://${AWS_S3_ENDPOINT#https://}" \
  --dry-run=client -o yaml | kubectl apply -f -
kubectl apply -f k8s/postgres.yaml
kubectl rollout status statefulset/iceberg-pg --timeout=180s
kubectl apply -f k8s/trino.yaml
kubectl rollout restart deployment/trino
kubectl rollout status deployment/trino --timeout=300s
echo "attente de la fin d'initialisation de Trino..."
for i in $(seq 1 30); do
  kubectl exec deploy/trino -- trino --execute 'SELECT 1' >/dev/null 2>&1 && break; sleep 5
done
kubectl get pods
kubectl describe quota | tail -9
