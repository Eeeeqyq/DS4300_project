#!/bin/sh
# Creates the S3 buckets and Glue databases (idempotent). Runs in spark-iceberg before the pipeline.
set -eu

ENDPOINT="${AWS_ENDPOINT_URL:-http://localhost:4566}"

ensure_bucket() {
  if aws --endpoint-url "$ENDPOINT" s3api head-bucket --bucket "$1" >/dev/null 2>&1; then
    echo "[bootstrap] s3://$1 exists"
  else
    echo "[bootstrap] creating s3://$1"
    aws --endpoint-url "$ENDPOINT" s3 mb "s3://$1"
  fi
}

ensure_database() {
  # Floci's Glue needs a LocationUri to allow CREATE TABLE.
  if aws --endpoint-url "$ENDPOINT" glue get-database --name "$1" >/dev/null 2>&1; then
    echo "[bootstrap] Glue database '$1' exists"
  else
    echo "[bootstrap] creating Glue database '$1'"
    aws --endpoint-url "$ENDPOINT" glue create-database \
      --database-input "{\"Name\":\"$1\",\"Description\":\"$2\",\"LocationUri\":\"s3://warehouse/$1\"}"
  fi
}

ensure_bucket bluebikes-lake     # bronze: raw/<dataset>/<date_loaded>/
ensure_bucket warehouse          # Iceberg data and metadata for silver and gold
ensure_bucket athena-results     # Athena query output

ensure_database silver "Cleaned, typed Bluebikes, GBFS and weather tables (Iceberg)"
ensure_database gold   "Curated tables that answer the business questions (Iceberg)"

echo "[bootstrap] done"
