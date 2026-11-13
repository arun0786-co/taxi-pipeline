import shutil
from pathlib import Path

import duckdb
import pytest

from pipeline import run as runner
from pipeline import warehouse

ZONES = "LocationID,Borough,Zone,service_zone\n" + "\n".join(
    f"{i},{'Manhattan' if i < 100 else 'Queens'},Zone {i},Yellow Zone" for i in range(1, 264))


def trip(pickup, minutes=15, miles=3.0, fare=15.0, total=20.0, pu=10, do=20, pax=1, tip=3.0, cbd=None):
    return dict(pickup=pickup, minutes=minutes, miles=miles, fare=fare, total=total, pu=pu, do=do,
                pax=pax, tip=tip, cbd=cbd)


def write(path: Path, rows: list[dict], cbd_column=False, uppercase_airport=True, drop=None):
    """A parquet file shaped like a TLC monthly file."""
    con = duckdb.connect()
    values = ", ".join(
        f"(1, TIMESTAMP '{r['pickup']}', TIMESTAMP '{r['pickup']}' + INTERVAL ({r['minutes']}) MINUTE, "
        f"{'NULL' if r['pax'] is None else r['pax']}, {r['miles']}, 1, 'N', {r['pu']}, {r['do']}, 1, {r['fare']}, "
        f"0, 0.5, {r['tip']}, 0, 1, {r['total']}, 2.5, 0{', ' + str(r['cbd'] or 0) if cbd_column else ''})"
        for r in rows)
    cols = ["VendorID", "tpep_pickup_datetime", "tpep_dropoff_datetime", "passenger_count", "trip_distance",
            "RatecodeID", "store_and_fwd_flag", "PULocationID", "DOLocationID", "payment_type", "fare_amount",
            "extra", "mta_tax", "tip_amount", "tolls_amount", "improvement_surcharge", "total_amount",
            "congestion_surcharge", "Airport_fee" if uppercase_airport else "airport_fee"]
    if cbd_column:
        cols.append("cbd_congestion_fee")
    select = f"SELECT * FROM (VALUES {values}) t({', '.join(cols)})"
    if drop:
        select = f"SELECT * EXCLUDE ({drop}) FROM ({select})"
    con.execute(f"COPY ({select}) TO '{path}' (FORMAT parquet)")


@pytest.fixture
def land(tmp_path):
    d = tmp_path / "landing"
    d.mkdir()
    (d / "taxi_zone_lookup.csv").write_text(ZONES)
    return d


def month_rows(month: str, n=40, extra=()):
    return [trip(f"{month}-{1 + i % 28:02d} {i % 24:02d}:10:00", pu=1 + i % 150, fare=10 + i) for i in range(n)] + list(extra)


def snapshot(con):
    return {t: con.execute(f"SELECT * FROM {t} ORDER BY ALL").fetchall()
            for t in ("gold.daily", "gold.daily_zone", "silver.trips", "silver.quarantine")}


def connect(tmp_path, name="w.duckdb"):
    return warehouse.connect(tmp_path / name)


def test_running_twice_changes_nothing(tmp_path, land):
    write(land / "yellow_tripdata_2025-01.parquet", month_rows("2025-01"))
    con = connect(tmp_path)
    assert runner.run(con, land, log=lambda m: None)["loaded"] == ["yellow_tripdata_2025-01.parquet"]
    before = snapshot(con)
    assert runner.run(con, land, log=lambda m: None)["loaded"] == []
    assert snapshot(con) == before


def test_month_by_month_equals_everything_at_once(tmp_path, land):
    # the February file carries a late trip from 31 January
    files = {"2024-12": month_rows("2024-12"),
             "2025-01": month_rows("2025-01", extra=[trip("2024-12-31 23:50:00", fare=99)]),
             "2025-02": month_rows("2025-02", extra=[trip("2025-01-31 23:55:00", fare=77)])}
    for m, rows in files.items():
        write(land / f"yellow_tripdata_{m}.parquet", rows, cbd_column=m >= "2025-01")
    full = connect(tmp_path, "full.duckdb")
    runner.run(full, land, log=lambda m: None)
    inc_land = tmp_path / "inc"
    inc_land.mkdir()
    shutil.copy(land / "taxi_zone_lookup.csv", inc_land)
    inc = connect(tmp_path, "inc.duckdb")
    for m in files:  # files arrive one at a time
        shutil.copy(land / f"yellow_tripdata_{m}.parquet", inc_land)
        runner.run(inc, inc_land, log=lambda m: None)
    assert snapshot(inc) == snapshot(full)


def test_late_trip_updates_the_earlier_day(tmp_path, land):
    con = connect(tmp_path)
    write(land / "yellow_tripdata_2024-12.parquet", month_rows("2024-12"))
    runner.run(con, land, log=lambda m: None)
    day = "SELECT coalesce(sum(trips), 0) FROM gold.daily WHERE pickup_date = DATE '2024-12-31'"
    before = con.execute(day).fetchone()[0]
    write(land / "yellow_tripdata_2025-01.parquet", month_rows("2025-01", extra=[trip("2024-12-31 23:50:00")]))
    runner.run(con, land, log=lambda m: None)
    assert con.execute(day).fetchone()[0] == before + 1


def test_new_and_renamed_columns_load_and_are_logged(tmp_path, land):
    write(land / "yellow_tripdata_2024-12.parquet", month_rows("2024-12"), uppercase_airport=True)
    write(land / "yellow_tripdata_2025-01.parquet", month_rows("2025-01", extra=[trip("2025-01-15 10:00:00", cbd=0.75)]),
          cbd_column=True, uppercase_airport=False)
    con = connect(tmp_path)
    assert runner.run(con, land, log=lambda m: None)["status"] == "ok"
    cols = dict(con.execute("SELECT file, list(column_name) FROM meta.schema_log GROUP BY 1").fetchall())
    assert "cbd_congestion_fee" in cols["yellow_tripdata_2025-01.parquet"]
    assert "cbd_congestion_fee" not in cols["yellow_tripdata_2024-12.parquet"]
    assert con.execute("SELECT sum(cbd_fee_trips) FROM gold.daily").fetchone()[0] == 1
    # the fee column is NULL, not zero, for the file that never had it
    assert con.execute("SELECT count(*) FROM bronze.trips WHERE source_file LIKE '%2024-12%' AND cbd_congestion_fee IS NOT NULL").fetchone()[0] == 0


def test_missing_required_column_fails_and_rolls_back(tmp_path, land):
    write(land / "yellow_tripdata_2025-01.parquet", month_rows("2025-01"), drop="fare_amount")
    con = connect(tmp_path)
    r = runner.run(con, land, log=lambda m: None)
    assert r["status"] == "failed"
    for t in ("bronze.trips", "silver.trips", "gold.daily", "meta.files"):
        assert con.execute(f"SELECT count(*) FROM {t}").fetchone()[0] == 0, t


def test_corrected_file_replaces_the_old_one(tmp_path, land):
    f = land / "yellow_tripdata_2025-01.parquet"
    write(f, month_rows("2025-01") + [trip("2025-01-30 12:00:00", fare=500, total=600)])
    con = connect(tmp_path)
    runner.run(con, land, log=lambda m: None)
    write(f, month_rows("2025-01"))  # republished without the 30 January outlier
    runner.run(con, land, log=lambda m: None)
    assert con.execute("SELECT max(fare) FROM silver.trips").fetchone()[0] < 500
    assert con.execute("SELECT count(*) FROM bronze.trips").fetchone()[0] == 40
    fresh = connect(tmp_path, "fresh.duckdb")
    runner.run(fresh, land, log=lambda m: None)
    assert snapshot(con) == snapshot(fresh)


def test_every_rule_quarantines_with_its_reason(tmp_path, land):
    bad = [trip("2019-05-01 10:00:00"),                       # out_of_period
           trip("2025-01-10 10:00:00", minutes=-5),            # negative_duration
           trip("2025-01-10 10:00:00", minutes=400),           # over_six_hours
           trip("2025-01-10 10:00:00", fare=-12, total=-15),   # negative_amount
           trip("2025-01-10 10:00:00", miles=500),             # bad_distance
           trip("2025-01-10 10:00:00", minutes=2, miles=10),   # impossible_speed (300 mph)
           trip("2025-01-10 10:00:00", pu=264),                # unknown_pickup_zone
           trip("2025-01-11 09:00:00"), trip("2025-01-11 09:00:00")]  # an exact duplicate
    write(land / "yellow_tripdata_2025-01.parquet", month_rows("2025-01") + bad)
    con = connect(tmp_path)
    runner.run(con, land, log=lambda m: None)
    reasons = dict(con.execute("SELECT reason, count(*) FROM silver.quarantine GROUP BY 1").fetchall())
    assert reasons == {"out_of_period": 1, "negative_duration": 1, "over_six_hours": 1, "negative_amount": 1,
                       "bad_distance": 1, "impossible_speed": 1, "unknown_pickup_zone": 1, "duplicate": 1}
    assert con.execute("SELECT count(*) FROM silver.trips").fetchone()[0] == 41


def test_duplicate_of_an_earlier_file_is_caught(tmp_path, land):
    same = trip("2025-01-31 23:59:00")
    write(land / "yellow_tripdata_2025-01.parquet", month_rows("2025-01") + [same])
    write(land / "yellow_tripdata_2025-02.parquet", month_rows("2025-02") + [same])
    con = connect(tmp_path)
    runner.run(con, land, log=lambda m: None)
    q = con.execute("SELECT source_file, reason FROM silver.quarantine").fetchall()
    assert q == [("yellow_tripdata_2025-02.parquet", "duplicate")]


def test_error_level_check_rolls_the_file_back(tmp_path, land):
    write(land / "yellow_tripdata_2025-01.parquet", month_rows("2025-01"))
    # more than 20% of the second file is negative fares: an error, so nothing of it is published
    bad = month_rows("2025-02", n=10) + [trip(f"2025-02-{d:02d} 10:00:00", fare=-5, total=-5) for d in range(1, 20)]
    write(land / "yellow_tripdata_2025-02.parquet", bad)
    con = connect(tmp_path)
    r = runner.run(con, land, log=lambda m: None)
    assert r["loaded"] == ["yellow_tripdata_2025-01.parquet"] and r["failed"] == ["yellow_tripdata_2025-02.parquet"]
    assert con.execute("SELECT count(*) FROM bronze.trips WHERE source_file LIKE '%02.parquet'").fetchone()[0] == 0
    assert con.execute("SELECT count(*) FROM gold.daily WHERE pickup_date >= DATE '2025-02-02'").fetchone()[0] == 0


def test_period_allows_a_day_either_side():
    from datetime import date
    assert runner.period(date(2025, 1, 1)) == ("2024-12-31", "2025-02-02")
    assert runner.period(date(2024, 2, 1)) == ("2024-01-31", "2024-03-02")


def test_trips_ending_outside_the_city_are_kept(tmp_path, land):
    rows = month_rows("2025-01") + [trip("2025-01-12 08:00:00", do=265), trip("2025-01-12 09:00:00", do=264)]
    write(land / "yellow_tripdata_2025-01.parquet", rows)
    con = connect(tmp_path)
    runner.run(con, land, log=lambda m: None)
    assert con.execute("SELECT count(*) FROM silver.trips WHERE do_zone IN (264, 265)").fetchone()[0] == 2


def test_comparisons_use_complete_days_only(tmp_path, land):
    from pipeline import report
    write(land / "yellow_tripdata_2025-01.parquet", month_rows("2025-01", extra=[trip("2024-12-31 23:50:00")]))
    con = connect(tmp_path)
    runner.run(con, land, log=lambda m: None)
    report.complete_days(con)
    days = {r[0].isoformat() for r in con.execute("SELECT d FROM complete").fetchall()}
    assert "2024-12-31" not in days and "2025-01-15" in days
