"""Shared settings and helpers for the pipeline jobs."""

import json
import os
from datetime import datetime, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

RAW_BUCKET = "bluebikes-lake"
RAW_PREFIX = "raw"
OUTPUT = Path(os.environ.get("PIPELINE_OUTPUT", "/home/iceberg/output"))

# Source systems (created by sources/bootstrap_sources.py)
DB_INSTANCE, DB_NAME = "bluebikes-db", "bluebikes"
ETL_USER, ETL_PASSWORD = "etluser", "etlpassword"
MONGO_URI = os.environ.get("MONGO_URI", "mongodb://mongo:27017")


def load_date():
    """Date used in raw/<dataset>/<date_loaded>/ (Boston time, or $LOAD_DATE)."""
    return os.environ.get("LOAD_DATE") or datetime.now(ZoneInfo("America/New_York")).strftime("%Y-%m-%d")


def now_iso():
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def log(job, msg):
    print(f"[{job}] {msg}", flush=True)


def write_json(name, obj):
    path = OUTPUT / name
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(obj, indent=2, default=str))
    return path


def read_json(name):
    return json.loads((OUTPUT / name).read_text())


def pg_connect():
    """Read-only connection to the RDS Postgres source."""
    import boto3
    import psycopg
    ep = boto3.client("rds").describe_db_instances(DBInstanceIdentifier=DB_INSTANCE)["DBInstances"][0]["Endpoint"]
    return psycopg.connect(host=ep["Address"], port=ep["Port"], dbname=DB_NAME, user=ETL_USER, password=ETL_PASSWORD)


# ---------------------------------------------------------------------------- S3

def s3():
    import boto3
    return boto3.client("s3")


def raw_key(dataset, date, file_name):
    return f"{RAW_PREFIX}/{dataset}/{date}/{file_name}"


def latest_raw_date(dataset):
    """Newest raw/<dataset>/<date>/ folder that has a manifest (a finished extract)."""
    resp = s3().list_objects_v2(Bucket=RAW_BUCKET, Prefix=f"{RAW_PREFIX}/{dataset}/", Delimiter="/")
    dates = sorted(p["Prefix"].rstrip("/").split("/")[-1] for p in resp.get("CommonPrefixes", []))
    dates = [d for d in dates if _has_manifest(dataset, d)]
    if not dates:
        raise RuntimeError(f"no finished extract under raw/{dataset}/")
    return dates[-1]


def _has_manifest(dataset, date):
    try:
        s3().head_object(Bucket=RAW_BUCKET, Key=raw_key(dataset, date, "_manifest.json"))
        return True
    except Exception:
        return False


def raw_manifest(dataset, date):
    body = s3().get_object(Bucket=RAW_BUCKET, Key=raw_key(dataset, date, "_manifest.json"))["Body"].read()
    return json.loads(body)


def raw_path(dataset, date, file_name):
    """s3a:// path Spark reads a raw file from."""
    return f"s3a://{RAW_BUCKET}/{raw_key(dataset, date, file_name)}"


# ---------------------------------------------------------------------------- Spark

def spark_session(app):
    from pyspark.sql import SparkSession
    spark = SparkSession.builder.appName(app).getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def ensure_namespaces(spark):
    for ns in ("silver", "gold"):
        spark.sql(f"CREATE DATABASE IF NOT EXISTS {ns} LOCATION 's3://warehouse/{ns}'")


def write_table(df, table, partition_col=None, partition_transform="days", comment=None):
    """Full refresh of an Iceberg table. Reruns replace rows (old data stays as a snapshot)."""
    from pyspark.sql.functions import col, days, lit
    spark = df.sparkSession

    if spark.catalog.tableExists(table):
        try:
            df.writeTo(table).overwrite(lit(True))
            return spark.table(table).count()
        except Exception as e:  # schema changed: rebuild the table
            print(f"[write_table] {table}: overwrite failed ({str(e).splitlines()[0][:160]}); recreating", flush=True)
            spark.sql(f"DROP TABLE IF EXISTS {table}")

    w = df.writeTo(table).using("iceberg").tableProperty("format-version", "2")
    if comment:
        w = w.tableProperty("comment", comment)
    if partition_col:
        w = w.partitionedBy(days(col(partition_col)) if partition_transform == "days" else col(partition_col))
    w.create()
    return spark.table(table).count()
