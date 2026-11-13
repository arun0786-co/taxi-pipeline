"""The DuckDB warehouse: schemas and the tables every layer writes to.

meta    files ingested (with their hash), the columns each file had, runs, data quality results
bronze  trips exactly as delivered, all columns from every file, plus where each row came from
silver  trips that pass validation, typed and named consistently; the rest in a quarantine
gold    daily figures by pickup zone, and by day for the whole city
"""

from pathlib import Path

import duckdb

ROOT = Path(__file__).resolve().parent.parent
LANDING = ROOT / "data" / "landing"
DB = ROOT / "data" / "warehouse.duckdb"

DDL = """
CREATE SCHEMA IF NOT EXISTS meta;
CREATE SCHEMA IF NOT EXISTS bronze;
CREATE SCHEMA IF NOT EXISTS silver;
CREATE SCHEMA IF NOT EXISTS gold;

CREATE TABLE IF NOT EXISTS meta.files (
    file VARCHAR PRIMARY KEY, sha256 VARCHAR, month DATE, rows BIGINT, run_id INTEGER, ingested_at TIMESTAMP);
CREATE TABLE IF NOT EXISTS meta.schema_log (file VARCHAR, column_name VARCHAR, column_type VARCHAR);
CREATE TABLE IF NOT EXISTS meta.runs (
    run_id INTEGER PRIMARY KEY, started TIMESTAMP, finished TIMESTAMP, files VARCHAR, status VARCHAR);
CREATE TABLE IF NOT EXISTS meta.dq (
    run_id INTEGER, file VARCHAR, layer VARCHAR, check_name VARCHAR, severity VARCHAR,
    failed BIGINT, total BIGINT, status VARCHAR, detail VARCHAR);

CREATE TABLE IF NOT EXISTS bronze.trips (
    vendor_id BIGINT, tpep_pickup_datetime TIMESTAMP, tpep_dropoff_datetime TIMESTAMP,
    passenger_count DOUBLE, trip_distance DOUBLE, ratecode_id DOUBLE, store_and_fwd_flag VARCHAR,
    pu_location_id BIGINT, do_location_id BIGINT, payment_type BIGINT, fare_amount DOUBLE, extra DOUBLE,
    mta_tax DOUBLE, tip_amount DOUBLE, tolls_amount DOUBLE, improvement_surcharge DOUBLE,
    total_amount DOUBLE, congestion_surcharge DOUBLE, airport_fee DOUBLE, cbd_congestion_fee DOUBLE,
    source_file VARCHAR, source_row BIGINT);

CREATE TABLE IF NOT EXISTS silver.trips (
    trip_id VARCHAR, pickup_at TIMESTAMP, dropoff_at TIMESTAMP, pickup_date DATE, vendor_id BIGINT,
    passengers INTEGER, distance_mi DOUBLE, minutes DOUBLE, pu_zone INTEGER, do_zone INTEGER,
    payment_type INTEGER, fare DOUBLE, tip DOUBLE, tolls DOUBLE, total DOUBLE,
    congestion_surcharge DOUBLE, airport_fee DOUBLE, cbd_fee DOUBLE, source_file VARCHAR);
CREATE TABLE IF NOT EXISTS silver.quarantine (
    source_file VARCHAR, source_row BIGINT, reason VARCHAR, pickup_at TIMESTAMP, fare DOUBLE, total DOUBLE,
    distance_mi DOUBLE, pu_zone BIGINT);

CREATE TABLE IF NOT EXISTS gold.zones (zone INTEGER PRIMARY KEY, borough VARCHAR, name VARCHAR, service_zone VARCHAR);
CREATE TABLE IF NOT EXISTS gold.daily_zone (
    pickup_date DATE, pu_zone INTEGER, trips BIGINT, revenue DOUBLE, fare DOUBLE, card_tip_rate DOUBLE,
    avg_minutes DOUBLE, avg_miles DOUBLE, cbd_fee_trips BIGINT);
CREATE TABLE IF NOT EXISTS gold.daily (
    pickup_date DATE, trips BIGINT, revenue DOUBLE, avg_fare DOUBLE, manhattan_pickups BIGINT,
    cbd_fee_trips BIGINT, cbd_fee_total DOUBLE, missing_passengers BIGINT);
"""


def connect(path: str | Path = DB) -> duckdb.DuckDBPyConnection:
    Path(path).parent.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect(str(path))
    con.execute(DDL)
    return con
