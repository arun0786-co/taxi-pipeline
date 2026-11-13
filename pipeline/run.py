"""Run the pipeline over whatever has landed.

    python -m pipeline.run              # load new or changed files only
    python -m pipeline.run --rebuild    # drop the warehouse and load everything again

A file already loaded with the same SHA-256 is skipped, so running twice changes nothing. A
file whose contents changed (a corrected re-publication) has its old rows removed from every
layer and is loaded again. Each file is one transaction: if a check with severity "error"
fails, the file's changes are rolled back and the run is marked failed.
"""

import argparse
import re
import time
from datetime import date, timedelta
from pathlib import Path

from . import layers, quality, warehouse


def month_of(name: str) -> date:
    m = re.search(r"(\d{4})-(\d{2})", name)
    return date(int(m[1]), int(m[2]), 1)


def period(month: date) -> tuple[str, str]:
    """Pickups accepted from a month's file: the month, plus a day either side for trips that
    cross midnight at the month's edges."""
    nxt = (month.replace(day=28) + timedelta(days=4)).replace(day=1)
    return str(month - timedelta(days=1)), str(nxt + timedelta(days=1))


def load_zones(con, landing: Path) -> None:
    if con.execute("SELECT count(*) FROM gold.zones").fetchone()[0] == 0:
        con.execute(f"""INSERT INTO gold.zones SELECT LocationID, Borough, Zone, service_zone
                        FROM read_csv_auto('{landing / 'taxi_zone_lookup.csv'}')""")


def run(con, landing: Path = warehouse.LANDING, log=print) -> dict:
    load_zones(con, landing)
    run_id = con.execute("SELECT coalesce(max(run_id), 0) + 1 FROM meta.runs").fetchone()[0]
    con.execute("INSERT INTO meta.runs VALUES (?, now(), NULL, '', 'running')", [run_id])
    done, failed = [], []
    for path in sorted(landing.glob("yellow_tripdata_*.parquet")):
        digest = layers.sha256(path)
        known = con.execute("SELECT sha256 FROM meta.files WHERE file = ?", [path.name]).fetchone()
        if known and known[0] == digest:
            continue
        t0 = time.perf_counter()
        con.begin()
        try:
            stale = layers.remove_file(con, path.name) if known else []
            month = month_of(path.name)
            b = layers.bronze(con, path, run_id)
            con.execute("INSERT INTO meta.files VALUES (?, ?, ?, ?, ?, now())",
                        [path.name, digest, month, b["rows"], run_id])
            counts = layers.silver(con, path.name, period(month))
            dates = sorted(set(counts["dates"]) | set(stale))
            layers.gold(con, dates)
            results = quality.check(con, run_id, path.name, str(month), counts, dates)
            errors = [r for r in results if r["status"] == "error"]
            if errors:
                raise RuntimeError("; ".join(f"{r['check_name']} ({r['detail']})" for r in errors))
            con.commit()
            warns = [r["check_name"] for r in results if r["status"] == "warn"]
            done.append(path.name)
            log(f"{path.name}: {b['rows']:,} rows, {counts.get('valid', 0):,} valid, "
                f"{len(dates)} dates rebuilt, {time.perf_counter() - t0:.1f}s"
                + (f", warnings: {', '.join(warns)}" if warns else "")
                + (f", new columns: {b['unknown_columns']}" if b["unknown_columns"] else ""))
        except Exception as e:  # noqa: BLE001 - any failure leaves the warehouse as it was
            con.rollback()
            failed.append(path.name)
            log(f"{path.name}: FAILED, rolled back: {e}")
    status = "failed" if failed else "ok"
    con.execute("UPDATE meta.runs SET finished = now(), files = ?, status = ? WHERE run_id = ?",
                [",".join(done + failed), status, run_id])
    return {"run_id": run_id, "loaded": done, "failed": failed, "status": status}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--rebuild", action="store_true")
    a = ap.parse_args()
    if a.rebuild and warehouse.DB.exists():
        warehouse.DB.unlink()
    con = warehouse.connect()
    r = run(con)
    print(f"run {r['run_id']}: {r['status']}, loaded {len(r['loaded'])}, failed {len(r['failed'])}")


if __name__ == "__main__":
    main()
