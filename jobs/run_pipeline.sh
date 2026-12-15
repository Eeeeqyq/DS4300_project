#!/bin/sh
# Steps 3-7. Runs on `docker compose up`; rerun with:
#   docker exec spark-iceberg sh /home/iceberg/jobs/run_pipeline.sh
set -eu
export TZ=UTC PYTHONDONTWRITEBYTECODE=1
JOBS=/home/iceberg/jobs
OUT=/home/iceberg/output
mkdir -p "$OUT" /tmp/pipeline && cd /tmp/pipeline

finish() {
  rc=$?
  if [ "$rc" -eq 0 ]; then msg="ALL STEPS SUCCEEDED"; else msg="FAILED (exit $rc) - see the log above"; fi
  echo "[pipeline] $msg"
  echo "$(date -u +%Y-%m-%dT%H:%M:%SZ) $msg" > "$OUT/pipeline_status.txt"
}
trap finish EXIT

step() {
  name="$1"; shift
  echo "[pipeline] ===== $name"
  t0=$(date +%s)
  "$@"
  echo "[pipeline] ===== $name: done in $(( $(date +%s) - t0 ))s"
}

step "Step 3: extract sources to S3 raw (bronze)" python3 "$JOBS/extract_to_raw.py"
step "Step 4: clean raw into silver Iceberg tables" spark-submit "$JOBS/clean_to_silver.py"
step "Step 5: join into gold Iceberg tables"         spark-submit "$JOBS/build_gold.py"
step "Step 6: validate counts and keys"              spark-submit "$JOBS/validate.py"
step "Step 7: Glue catalog + Athena saved queries"   python3 "$JOBS/athena_queries.py"
step "Step 6: trace three records"                   spark-submit "$JOBS/trace_records.py"
