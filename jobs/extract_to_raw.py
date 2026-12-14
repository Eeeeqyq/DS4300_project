"""Step 3: copy each source dataset, unchanged, to s3://bluebikes-lake/raw/<dataset>/<date>/."""

import csv
import gzip
import json
import time
from functools import partial
from pathlib import Path

import boto3
import psycopg
from pymongo import MongoClient

from common import MONGO_URI, RAW_BUCKET, RAW_PREFIX, load_date, log, now_iso, pg_connect, read_json, write_json

JOB = "extract"
TMP = Path("/tmp/extract")


def extract_trips():
    path = TMP / "trips.csv.gz"
    with pg_connect() as conn:
        # Same snapshot for the count and the COPY.
        conn.isolation_level = psycopg.IsolationLevel.REPEATABLE_READ
        with conn.cursor() as cur:
            cur.execute("SELECT count(*) FROM trips")
            source_count = cur.fetchone()[0]
            with gzip.open(path, "wb", compresslevel=6) as out, \
                    cur.copy("COPY (SELECT * FROM trips) TO STDOUT WITH (FORMAT csv, HEADER true)") as cp:
                for chunk in cp:
                    out.write(chunk)
    # Recount the file independently before uploading it.
    with gzip.open(path, "rt", encoding="utf-8", newline="") as f:
        file_rows = sum(1 for _ in csv.reader(f)) - 1
    return {"source_system": "Amazon RDS for PostgreSQL (Floci) bluebikes-db",
            "source_object": "bluebikes.public.trips", "format": "csv.gz (header row, Postgres COPY output)",
            "files": [(path, file_rows)], "source_count": source_count}


def extract_collection(db, collection, file_name):
    coll = MongoClient(MONGO_URI)[db][collection]
    source_count = coll.count_documents({})
    path = TMP / file_name
    rows = 0
    with open(path, "w", encoding="utf-8") as out:
        for doc in coll.find({}).sort("_id", 1):
            out.write(json.dumps(doc, default=str, ensure_ascii=False) + "\n")
            rows += 1
    return {"source_system": "MongoDB 7 (container mongo)", "source_object": f"{db}.{collection}",
            "format": "jsonl (one source document per line)", "files": [(path, rows)], "source_count": source_count}


def upload(dataset, date, result, baseline_count, started):
    client = boto3.client("s3")
    prefix = f"{RAW_PREFIX}/{dataset}/{date}/"

    # Idempotent: a same-day rerun clears the folder first.
    old = client.list_objects_v2(Bucket=RAW_BUCKET, Prefix=prefix).get("Contents", [])
    for obj in old:
        client.delete_object(Bucket=RAW_BUCKET, Key=obj["Key"])
    if old:
        log(JOB, f"{dataset}: replaced {len(old)} object(s) from an earlier run today")

    files = []
    for path, rows in result["files"]:
        key = prefix + path.name
        client.upload_file(str(path), RAW_BUCKET, key)
        size = client.head_object(Bucket=RAW_BUCKET, Key=key)["ContentLength"]
        if size != path.stat().st_size:
            raise RuntimeError(f"{key}: uploaded {size} bytes, expected {path.stat().st_size}")
        files.append({"key": f"s3://{RAW_BUCKET}/{key}", "file_name": path.name, "bytes": size, "rows": rows})

    row_count = sum(f["rows"] for f in files)
    manifest = {
        "dataset": dataset,
        "source_system": result["source_system"],
        "source_object": result["source_object"],
        "load_date": date,
        "extract_started_at": started,
        "extract_finished_at": now_iso(),
        "format": result["format"],
        "files": files,
        "row_count": row_count,
        "source_count_at_extract": result["source_count"],
        "baseline_count_step2": baseline_count,
        "counts_match": row_count == result["source_count"] == baseline_count,
    }
    client.put_object(Bucket=RAW_BUCKET, Key=prefix + "_manifest.json",
                      Body=json.dumps(manifest, indent=2).encode(), ContentType="application/json")
    manifest["objects_in_prefix"] = [o["Key"] for o in
                                     client.list_objects_v2(Bucket=RAW_BUCKET, Prefix=prefix).get("Contents", [])]
    return manifest


def main():
    TMP.mkdir(parents=True, exist_ok=True)
    date = load_date()
    baseline = read_json("baseline_counts.json")
    plans = [
        ("trips", extract_trips, baseline["trips"]["rows"]),
        ("stations", partial(extract_collection, "bluebikes", "stations", "stations.jsonl"),
         baseline["stations"]["documents"]),
        ("weather", partial(extract_collection, "weather", "open_meteo_boston", "weather.jsonl"),
         baseline["weather"]["documents"]),
    ]
    summary = {}
    for dataset, extract, baseline_count in plans:
        started, t0 = now_iso(), time.monotonic()
        manifest = upload(dataset, date, extract(), baseline_count, started)
        write_json(f"manifests/{dataset}_manifest.json", manifest)
        summary[dataset] = {k: manifest[k] for k in ("row_count", "source_count_at_extract",
                                                     "baseline_count_step2", "counts_match")}
        log(JOB, f"{dataset}: {manifest['row_count']:,} rows -> s3://{RAW_BUCKET}/{RAW_PREFIX}/{dataset}/{date}/ "
                 f"(source {manifest['source_count_at_extract']:,}, baseline {baseline_count:,}, "
                 f"match={manifest['counts_match']}, {time.monotonic() - t0:.0f}s)")
        if not manifest["counts_match"]:
            raise RuntimeError(f"{dataset}: extracted count does not match the source / Step 2 baseline")
    write_json("extract_summary.json", {"load_date": date, "datasets": summary})
    log(JOB, "done")


if __name__ == "__main__":
    main()
