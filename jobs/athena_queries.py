"""Step 7: check the Glue catalog, save each sql/athena/*.sql as an Athena named query, run it,
and write the results to output/athena/ and output/athena_results.md."""

import csv
import time
from pathlib import Path

import boto3

from common import OUTPUT, log, write_json

JOB = "athena"
SQL_DIR = Path("/home/iceberg/sql/athena")
DATABASE = "gold"
RESULTS = "s3://athena-results/project2/"
EXPECTED = {"silver": {"trips", "trip_duplicates", "stations", "station_rental_methods", "weather_daily",
                       "weather_hourly"},
            "gold": {"trips_enriched", "daily_ridership_weather", "station_daily_flow", "join_audit"}}

athena = boto3.client("athena")
glue = boto3.client("glue")


def glue_catalog():
    catalog = {}
    for db, expected in EXPECTED.items():
        tables = glue.get_tables(DatabaseName=db)["TableList"]
        catalog[db] = [{"name": t["Name"], "table_type": t.get("Parameters", {}).get("table_type"),
                        "location": t.get("StorageDescriptor", {}).get("Location"),
                        "metadata_location": t.get("Parameters", {}).get("metadata_location")} for t in tables]
        missing = expected - {t["name"] for t in catalog[db]}
        if missing:
            raise RuntimeError(f"Glue database {db} is missing tables: {sorted(missing)}")
        log(JOB, f"Glue {db}: {', '.join(sorted(t['name'] for t in catalog[db]))}")
    write_json("glue_catalog.json", catalog)


def sql_parts(path):
    text = path.read_text()
    comments = [ln[2:].strip() for ln in text.splitlines() if ln.startswith("--")]
    body = "\n".join(ln for ln in text.splitlines() if not ln.strip().startswith("--")).strip().rstrip(";")
    return " ".join(comments)[:1024], body


def save_named_query(name, description, sql):
    """Create the named query, replacing an older one with the same name."""
    ids, token = [], None
    while True:
        kw = {"NextToken": token} if token else {}
        resp = athena.list_named_queries(**kw)
        ids += resp.get("NamedQueryIds", [])
        token = resp.get("NextToken")
        if not token:
            break
    for i in range(0, len(ids), 50):
        for q in athena.batch_get_named_query(NamedQueryIds=ids[i:i + 50]).get("NamedQueries", []):
            if q["Name"] == name:
                athena.delete_named_query(NamedQueryId=q["NamedQueryId"])
    return athena.create_named_query(Name=name, Description=description, Database=DATABASE,
                                     QueryString=sql)["NamedQueryId"]


def run(sql):
    qid = athena.start_query_execution(QueryString=sql, QueryExecutionContext={"Database": DATABASE},
                                       ResultConfiguration={"OutputLocation": RESULTS})["QueryExecutionId"]
    deadline = time.monotonic() + 300
    while True:
        status = athena.get_query_execution(QueryExecutionId=qid)["QueryExecution"]["Status"]
        if status["State"] not in ("QUEUED", "RUNNING"):
            break
        if time.monotonic() > deadline:
            raise RuntimeError(f"query {qid} still {status['State']} after 5 minutes")
        time.sleep(0.5)
    if status["State"] != "SUCCEEDED":
        raise RuntimeError(f"{status['State']}: {status.get('StateChangeReason')}")
    rows, token = [], None
    while True:
        kw = {"NextToken": token} if token else {}
        resp = athena.get_query_results(QueryExecutionId=qid, **kw)
        rows += [[c.get("VarCharValue") for c in r["Data"]] for r in resp["ResultSet"]["Rows"]]
        token = resp.get("NextToken")
        if not token:
            break
    return qid, rows


def markdown(rows, limit=40):
    if not rows:
        return "_no rows_"
    header, body = rows[0], rows[1:limit + 1]
    out = ["| " + " | ".join(header) + " |", "|" + "---|" * len(header)]
    out += ["| " + " | ".join("" if v is None else v for v in r) + " |" for r in body]
    return "\n".join(out)


def main():
    glue_catalog()
    (OUTPUT / "athena").mkdir(parents=True, exist_ok=True)
    report, md = [], ["# Athena saved queries and results", ""]
    for path in sorted(SQL_DIR.glob("*.sql")):
        name = path.stem
        description, sql = sql_parts(path)
        named_id = save_named_query(name, description, sql)
        qid, rows = run(sql)
        with open(OUTPUT / "athena" / f"{name}.csv", "w", newline="") as f:
            csv.writer(f).writerows(rows)
        report.append({"name": name, "named_query_id": named_id, "query_execution_id": qid,
                       "rows_returned": max(len(rows) - 1, 0), "description": description})
        md += [f"## {name}", "", f"_{description}_", "", "```sql", sql, "```", "", markdown(rows), ""]
        log(JOB, f"{name}: saved ({named_id}), {max(len(rows) - 1, 0)} rows")
    saved = athena.list_named_queries().get("NamedQueryIds", [])
    write_json("athena_queries.json", {"database": DATABASE, "saved_query_count": len(saved), "queries": report})
    (OUTPUT / "athena_results.md").write_text("\n".join(md))
    log(JOB, "done")


if __name__ == "__main__":
    main()
