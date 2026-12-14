"""Step 2: load trips into RDS Postgres, GBFS stations and weather into MongoDB, record baseline counts."""

import csv
import io
import json
import os
import time
import urllib.parse
import urllib.request
import zipfile
from datetime import datetime, timezone
from pathlib import Path

import boto3
import psycopg
from botocore.exceptions import ClientError
from pymongo import MongoClient

# April-June 2026: spring into summer, a wide range of weather.
TRIP_MONTHS = os.environ.get("TRIP_MONTHS", "202604,202605,202606").split(",")
TRIP_URL = "https://s3.amazonaws.com/hubway-data/{month}-bluebikes-tripdata.zip"

GBFS_DISCOVERY_URL = "https://gbfs.bluebikes.com/gbfs/gbfs.json"
GBFS_FALLBACK_URL = "https://gbfs.lyft.com/gbfs/1.1/bos/en/station_information.json"

# Boston City Hall; one Open-Meteo request per month.
WEATHER_LAT, WEATHER_LON = 42.3601, -71.0589
WEATHER_DAILY = ("temperature_2m_max,temperature_2m_min,temperature_2m_mean,precipitation_sum,"
                 "rain_sum,snowfall_sum,precipitation_hours,wind_speed_10m_max,weather_code")
WEATHER_HOURLY = "temperature_2m,relative_humidity_2m,precipitation,rain,wind_speed_10m,weather_code"


DATA = Path("/data/downloads")
OUTPUT = Path("/output")
DB_INSTANCE, DB_NAME = "bluebikes-db", "bluebikes"
MASTER_USER, MASTER_PASSWORD = "postgresuser", "postgrespw"
MONGO_URI = os.environ.get("MONGO_URI", "mongodb://mongo:27017")

UA = {"User-Agent": "DS4300-project2-bluebikes-elt (student project; cached, one request per file)"}


def log(msg):
    print(f"[sources] {msg}", flush=True)


def now_iso():
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def download(url, dest: Path):
    """Download url to dest unless cached."""
    if dest.exists() and dest.stat().st_size > 0:
        log(f"cached  {dest.relative_to(DATA.parent)}")
        return dest
    dest.parent.mkdir(parents=True, exist_ok=True)
    log(f"GET     {url}")
    tmp = dest.with_suffix(dest.suffix + ".part")
    for attempt in range(3):
        try:
            with urllib.request.urlopen(urllib.request.Request(url, headers=UA), timeout=120) as r, open(tmp, "wb") as f:
                while chunk := r.read(1 << 20):
                    f.write(chunk)
            tmp.rename(dest)
            return dest
        except Exception as e:  # retry with backoff
            log(f"  attempt {attempt + 1} failed: {e}")
            time.sleep(5 * (attempt + 1))
    raise RuntimeError(f"could not download {url}")


def ensure_rds_instance():
    rds = boto3.client("rds")
    try:
        rds.create_db_instance(
            DBInstanceIdentifier=DB_INSTANCE, Engine="postgres", DBInstanceClass="db.t3.micro",
            AllocatedStorage=20, DBName=DB_NAME, MasterUsername=MASTER_USER, MasterUserPassword=MASTER_PASSWORD,
        )
        log(f"creating RDS instance {DB_INSTANCE}")
    except ClientError as e:
        if e.response["Error"]["Code"] not in ("DBInstanceAlreadyExists", "DBInstanceAlreadyExistsFault"):
            raise
        log(f"RDS instance {DB_INSTANCE} exists")
    while True:
        db = rds.describe_db_instances(DBInstanceIdentifier=DB_INSTANCE)["DBInstances"][0]
        if db["DBInstanceStatus"] == "available":
            ep = db["Endpoint"]
            log(f"RDS available at {ep['Address']}:{ep['Port']}")
            return ep
        time.sleep(2)


def pg_connect(ep):
    deadline = time.monotonic() + 180
    while True:
        try:
            return psycopg.connect(host=ep["Address"], port=ep["Port"], dbname=DB_NAME,
                                   user=MASTER_USER, password=MASTER_PASSWORD)
        except psycopg.OperationalError:
            if time.monotonic() > deadline:
                raise
            time.sleep(2)


def csv_member(zf: zipfile.ZipFile):
    """The trip CSV inside a monthly zip (ignoring __MACOSX/ entries)."""
    names = [n for n in zf.namelist() if n.endswith(".csv") and not n.startswith("__MACOSX/")]
    if len(names) != 1:
        raise RuntimeError(f"expected one CSV in zip, found {names}")
    return names[0]


def load_trips(conn):
    per_file = {}
    with conn.cursor() as cur:
        cur.execute(Path(__file__).with_name("schema.sql").read_text())
        conn.commit()
        for month in TRIP_MONTHS:
            zpath = download(TRIP_URL.format(month=month), DATA / "trips" / f"{month}-bluebikes-tripdata.zip")
            with zipfile.ZipFile(zpath) as zf:
                member = csv_member(zf)
                cur.execute("SELECT row_count FROM load_log WHERE file_name = %s", (member,))
                done = cur.fetchone()
                if done:
                    log(f"{member}: already loaded ({done[0]:,} rows), skipping")
                    per_file[member] = done[0]
                    continue
                # Independent row count to verify COPY.
                with zf.open(member) as f:
                    csv_rows = sum(1 for _ in csv.reader(io.TextIOWrapper(f, encoding="utf-8", newline=""))) - 1
                # COPY + load_log commit together.
                with zf.open(member) as f, cur.copy("COPY trips FROM STDIN WITH (FORMAT csv, HEADER true)") as cp:
                    while chunk := f.read(1 << 20):
                        cp.write(chunk)
                copied = cur.rowcount
                if copied != csv_rows:
                    conn.rollback()
                    raise RuntimeError(f"{member}: CSV has {csv_rows} rows but COPY loaded {copied}")
                cur.execute("INSERT INTO load_log (file_name, row_count) VALUES (%s, %s)", (member, copied))
                conn.commit()
                per_file[member] = copied
                log(f"{member}: loaded {copied:,} rows (matches the CSV)")
        cur.execute("CREATE INDEX IF NOT EXISTS trips_ride_id_idx ON trips (ride_id)")
        cur.execute("ANALYZE trips")
        conn.commit()
        cur.execute("SELECT count(*) FROM trips")
        total = cur.fetchone()[0]
    return {"source_system": f"Amazon RDS for PostgreSQL (Floci) instance {DB_INSTANCE}, table {DB_NAME}.public.trips",
            "rows": total, "per_file": per_file}


def gbfs_station_url():
    try:
        with urllib.request.urlopen(urllib.request.Request(GBFS_DISCOVERY_URL, headers=UA), timeout=60) as r:
            feeds = json.load(r)["data"]["en"]["feeds"]
        return next(f["url"] for f in feeds if f["name"] == "station_information")
    except Exception as e:
        log(f"GBFS discovery failed ({e}); using {GBFS_FALLBACK_URL}")
        return GBFS_FALLBACK_URL


def load_stations(mongo):
    path = DATA / "gbfs" / "station_information.json"
    # Live feed: reuse the first cached snapshot so reruns are reproducible.
    url = GBFS_FALLBACK_URL if path.exists() else gbfs_station_url()
    download(url, path)
    feed = json.loads(path.read_text())
    meta = {"last_updated": feed.get("last_updated"), "ttl": feed.get("ttl"), "version": feed.get("version"),
            "source_url": url, "snapshot_file": path.name,
            "fetched_at": datetime.fromtimestamp(path.stat().st_mtime, timezone.utc).isoformat(timespec="seconds")}
    coll = mongo["bluebikes"]["stations"]
    stations = feed["data"]["stations"]
    for s in stations:
        # one document per station, as published, plus feed metadata
        coll.replace_one({"_id": s["station_id"]}, {"_id": s["station_id"], **s, "_feed": meta}, upsert=True)
    log(f"MongoDB bluebikes.stations: upserted {len(stations):,} station documents")
    return {"source_system": "MongoDB, database bluebikes, collection stations",
            "documents": coll.count_documents({}), "stations_in_feed": len(stations),
            "feed_last_updated": meta["last_updated"]}


def month_bounds(yyyymm):
    y, m = int(yyyymm[:4]), int(yyyymm[4:])
    start = datetime(y, m, 1)
    end = datetime(y + (m == 12), m % 12 + 1, 1)
    last = (end - start).days
    return f"{y:04d}-{m:02d}-01", f"{y:04d}-{m:02d}-{last:02d}"


def load_weather(mongo):
    coll = mongo["weather"]["open_meteo_boston"]
    daily = hourly = 0
    for month in TRIP_MONTHS:
        start, end = month_bounds(month)
        params = {"latitude": WEATHER_LAT, "longitude": WEATHER_LON, "start_date": start, "end_date": end,
                  "daily": WEATHER_DAILY, "hourly": WEATHER_HOURLY, "timezone": "America/New_York",
                  "temperature_unit": "fahrenheit", "wind_speed_unit": "mph", "precipitation_unit": "inch"}
        url = "https://archive-api.open-meteo.com/v1/archive?" + urllib.parse.urlencode(params)
        path = download(url, DATA / "weather" / f"open_meteo_boston_{month}.json")
        doc = json.loads(path.read_text())
        doc_id = f"boston_{month}"
        # one document per API response, as returned, plus request info
        coll.replace_one({"_id": doc_id}, {"_id": doc_id, **doc,
                                           "_request": {"month": month, "url": url, "file": path.name}}, upsert=True)
        daily += len(doc["daily"]["time"])
        hourly += len(doc["hourly"]["time"])
    log(f"MongoDB weather.open_meteo_boston: {coll.count_documents({})} documents, {daily} days, {hourly} hours")
    return {"source_system": "MongoDB, database weather, collection open_meteo_boston",
            "documents": coll.count_documents({}), "daily_entries": daily, "hourly_entries": hourly}


def main():
    ep = ensure_rds_instance()
    with pg_connect(ep) as conn:
        trips = load_trips(conn)
    mongo = MongoClient(MONGO_URI)
    stations = load_stations(mongo)
    weather = load_weather(mongo)
    baseline = {"generated_at": now_iso(), "trips": trips, "stations": stations, "weather": weather}
    OUTPUT.mkdir(parents=True, exist_ok=True)
    (OUTPUT / "baseline_counts.json").write_text(json.dumps(baseline, indent=2))
    log("baseline counts: trips %s rows | stations %s docs | weather %s docs (%s days)" % (
        f"{trips['rows']:,}", stations["documents"], weather["documents"], weather["daily_entries"]))
    log("done")


if __name__ == "__main__":
    main()
