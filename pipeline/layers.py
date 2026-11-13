"""Bronze, silver and gold, each written so that it only touches what changed.

Bronze appends a file's rows as delivered, matching columns by name, so a file with a new
column (cbd_congestion_fee from January 2025) or a renamed one (Airport_fee vs airport_fee)
loads without code changes; what each file had is recorded in meta.schema_log.

Silver validates each new bronze row. The first rule a row fails sends it to quarantine with
that reason; everything else is typed, renamed and given an id from its contents, so an exact
duplicate (in the same file or an earlier one) is caught.

Gold is recomputed for every pickup date the new silver rows touch. A trip from 31 December
in the January file therefore updates 31 December, and loading months one at a time gives
exactly what loading them all at once gives.
"""

import hashlib
from pathlib import Path

import duckdb

BRONZE_COLUMNS = [
    "vendor_id", "tpep_pickup_datetime", "tpep_dropoff_datetime", "passenger_count", "trip_distance",
    "ratecode_id", "store_and_fwd_flag", "pu_location_id", "do_location_id", "payment_type", "fare_amount",
    "extra", "mta_tax", "tip_amount", "tolls_amount", "improvement_surcharge", "total_amount",
    "congestion_surcharge", "airport_fee", "cbd_congestion_fee",
]
# source column name, lowercased -> bronze column
ALIASES = {"vendorid": "vendor_id", "ratecodeid": "ratecode_id", "pulocationid": "pu_location_id",
           "dolocationid": "do_location_id"}
REQUIRED = ["tpep_pickup_datetime", "tpep_dropoff_datetime", "pu_location_id", "do_location_id",
            "fare_amount", "total_amount", "trip_distance"]

# Validation, in order. Each is a SQL condition that is TRUE when the row is bad.
RULES = [
    ("missing_key_field", "tpep_pickup_datetime IS NULL OR tpep_dropoff_datetime IS NULL "
                          "OR pu_location_id IS NULL OR fare_amount IS NULL"),
    ("out_of_period", "tpep_pickup_datetime < $period_start OR tpep_pickup_datetime >= $period_end"),
    ("negative_duration", "tpep_dropoff_datetime < tpep_pickup_datetime"),
    ("over_six_hours", "tpep_dropoff_datetime > tpep_pickup_datetime + INTERVAL 6 HOUR"),
    ("negative_amount", "fare_amount < 0 OR total_amount < 0"),
    ("bad_distance", "trip_distance < 0 OR trip_distance > 200"),
    ("impossible_speed", "date_diff('second', tpep_pickup_datetime, tpep_dropoff_datetime) >= 60 AND "
                         "trip_distance / (date_diff('second', tpep_pickup_datetime, tpep_dropoff_datetime) / 3600.0) > 90"),
    # gold is by pickup zone, so the pickup must be a known zone (1 to 263). A dropoff may be
    # 264 (unknown) or 265 (outside New York City): a trip to New Jersey is still a trip.
    ("unknown_pickup_zone", "pu_location_id NOT BETWEEN 1 AND 263 OR do_location_id NOT BETWEEN 1 AND 265"),
]


def sha256(path: Path) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for block in iter(lambda: f.read(1 << 20), b""):
            h.update(block)
    return h.hexdigest()


def source_columns(con: duckdb.DuckDBPyConnection, path: Path) -> list[tuple[str, str]]:
    return [(r[0], r[1]) for r in con.execute(f"DESCRIBE SELECT * FROM read_parquet('{path}')").fetchall()]


def bronze(con, path: Path, run_id: int) -> dict:
    cols = source_columns(con, path)
    present = {ALIASES.get(c.lower(), c.lower()): c for c, _ in cols}
    missing = [c for c in REQUIRED if c not in present]
    if missing:
        raise ValueError(f"{path.name} lacks required columns {missing}")
    select = ", ".join(f'"{present[c]}"' if c in present else "NULL" for c in BRONZE_COLUMNS)
    con.execute(f"""INSERT INTO bronze.trips
        SELECT {select}, '{path.name}', row_number() OVER ()
        FROM read_parquet('{path}')""")
    con.executemany("INSERT INTO meta.schema_log VALUES (?, ?, ?)", [(path.name, c, t) for c, t in cols])
    n = con.execute("SELECT count(*) FROM bronze.trips WHERE source_file = ?", [path.name]).fetchone()[0]
    unknown = [c for c, _ in cols if ALIASES.get(c.lower(), c.lower()) not in BRONZE_COLUMNS]
    return {"rows": n, "columns": len(cols), "unknown_columns": unknown}


def silver(con, file: str, period: tuple[str, str]) -> dict:
    """Validate one file's bronze rows into silver and quarantine. Returns counts by reason."""
    case = "CASE " + " ".join(f"WHEN {cond} THEN '{name}'" for name, cond in RULES) + " END"
    case = case.replace("$period_start", f"TIMESTAMP '{period[0]}'").replace("$period_end", f"TIMESTAMP '{period[1]}'")
    con.execute(f"""CREATE OR REPLACE TEMP TABLE staged AS
        SELECT *, {case} AS reason,
               md5(concat_ws('|', vendor_id, tpep_pickup_datetime, tpep_dropoff_datetime, passenger_count,
                   trip_distance, pu_location_id, do_location_id, payment_type, fare_amount, tip_amount,
                   tolls_amount, total_amount)) AS trip_id
        FROM bronze.trips WHERE source_file = ?""", [file])
    # an exact duplicate of a row already in silver, or earlier in this file, is not a new trip
    con.execute("""UPDATE staged SET reason = 'duplicate'
        WHERE reason IS NULL AND (trip_id IN (SELECT trip_id FROM silver.trips)
           OR source_row NOT IN (SELECT min(source_row) FROM staged WHERE reason IS NULL GROUP BY trip_id))""")
    con.execute("""INSERT INTO silver.quarantine
        SELECT source_file, source_row, reason, tpep_pickup_datetime, fare_amount, total_amount, trip_distance,
               pu_location_id FROM staged WHERE reason IS NOT NULL""")
    con.execute("""INSERT INTO silver.trips
        SELECT trip_id, tpep_pickup_datetime, tpep_dropoff_datetime, CAST(tpep_pickup_datetime AS DATE),
               vendor_id, CAST(passenger_count AS INTEGER), trip_distance,
               date_diff('second', tpep_pickup_datetime, tpep_dropoff_datetime) / 60.0,
               CAST(pu_location_id AS INTEGER), CAST(do_location_id AS INTEGER), CAST(payment_type AS INTEGER),
               fare_amount, tip_amount, tolls_amount, total_amount, congestion_surcharge, airport_fee,
               cbd_congestion_fee, source_file
        FROM staged WHERE reason IS NULL""")
    counts = dict(con.execute("SELECT coalesce(reason, 'valid'), count(*) FROM staged GROUP BY 1").fetchall())
    counts["dates"] = [r[0] for r in con.execute(
        "SELECT DISTINCT CAST(tpep_pickup_datetime AS DATE) FROM staged WHERE reason IS NULL").fetchall()]
    return counts


def gold(con, dates: list) -> int:
    """Recompute gold for these pickup dates from silver."""
    if not dates:
        return 0
    con.execute("CREATE OR REPLACE TEMP TABLE touched AS SELECT unnest(?::DATE[]) AS d", [list(dates)])
    con.execute("DELETE FROM gold.daily_zone WHERE pickup_date IN (SELECT d FROM touched)")
    con.execute("DELETE FROM gold.daily WHERE pickup_date IN (SELECT d FROM touched)")
    con.execute("""INSERT INTO gold.daily_zone
        SELECT pickup_date, pu_zone, count(*), sum(total), avg(fare),
               sum(tip) FILTER (WHERE payment_type = 1) / nullif(sum(fare) FILTER (WHERE payment_type = 1), 0),
               avg(minutes), avg(distance_mi), count(*) FILTER (WHERE cbd_fee > 0)
        FROM silver.trips WHERE pickup_date IN (SELECT d FROM touched) GROUP BY 1, 2""")
    con.execute("""INSERT INTO gold.daily
        SELECT t.pickup_date, count(*), sum(t.total), avg(t.fare),
               count(*) FILTER (WHERE z.borough = 'Manhattan'), count(*) FILTER (WHERE t.cbd_fee > 0),
               coalesce(sum(t.cbd_fee), 0), count(*) FILTER (WHERE t.passengers IS NULL)
        FROM silver.trips t LEFT JOIN gold.zones z ON z.zone = t.pu_zone
        WHERE t.pickup_date IN (SELECT d FROM touched) GROUP BY 1""")
    return len(dates)


def remove_file(con, file: str) -> list:
    """Take a file's rows out of every layer (a corrected file replaces the old one). Returns
    the pickup dates whose gold figures must be recomputed."""
    dates = [r[0] for r in con.execute("SELECT DISTINCT pickup_date FROM silver.trips WHERE source_file = ?",
                                       [file]).fetchall()]
    for table in ("silver.trips", "silver.quarantine", "bronze.trips"):
        con.execute(f"DELETE FROM {table} WHERE source_file = ?", [file])
    con.execute("DELETE FROM meta.schema_log WHERE file = ?", [file])
    con.execute("DELETE FROM meta.files WHERE file = ?", [file])
    return dates
