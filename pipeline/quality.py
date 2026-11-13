"""Data quality checks after each file. "error" stops the file from being published (its whole
transaction is rolled back); "warn" is recorded and the load goes on."""

QUARANTINE_WARN, QUARANTINE_ERROR = 0.02, 0.20
MISSING_PASSENGERS_WARN = 0.10


def check(con, run_id: int, file: str, month: str, counts: dict, dates: list) -> list[dict]:
    results = []

    def add(layer, name, severity, failed, total, ok, detail=""):
        results.append({"run_id": run_id, "file": file, "layer": layer, "check_name": name,
                        "severity": severity, "failed": int(failed), "total": int(total),
                        "status": "pass" if ok else severity, "detail": detail})

    total = sum(v for k, v in counts.items() if k != "dates")
    # bronze: is this file about as big as the others?
    sizes = [r[0] for r in con.execute("SELECT rows FROM meta.files WHERE file <> ?", [file]).fetchall()]
    if sizes:
        med = sorted(sizes)[len(sizes) // 2]
        add("bronze", "row_count_vs_median", "warn", 0, total, 0.5 * med <= total <= 1.5 * med,
            f"{total:,} rows against a median of {med:,}")
    in_month = con.execute("""SELECT count(*) FILTER (WHERE date_trunc('month', tpep_pickup_datetime) = ?::DATE), count(*)
                              FROM bronze.trips WHERE source_file = ?""", [month, file]).fetchone()
    add("bronze", "pickups_in_file_month", "warn", in_month[1] - in_month[0], in_month[1],
        in_month[0] >= 0.99 * in_month[1])
    # silver: how much was rejected, and why
    for reason, n in counts.items():
        if reason in ("valid", "dates"):
            continue
        share = n / total
        sev = "error" if share > QUARANTINE_ERROR else "warn"
        add("silver", f"quarantined:{reason}", sev, n, total, share <= QUARANTINE_WARN, f"{share:.2%}")
    missing = con.execute("SELECT count(*) FILTER (WHERE passengers IS NULL), count(*) FROM silver.trips WHERE source_file = ?",
                          [file]).fetchone()
    add("silver", "missing_passenger_count", "warn", missing[0], missing[1],
        missing[1] == 0 or missing[0] / missing[1] <= MISSING_PASSENGERS_WARN, "kept, counted as unknown")
    dupes = con.execute("SELECT count(*) - count(DISTINCT trip_id) FROM silver.trips").fetchone()[0]
    add("silver", "trip_id_unique", "error", dupes, 0, dupes == 0)
    # gold: does it add up to silver for every date it was rebuilt for?
    if dates:
        g = con.execute("""SELECT count(*) FROM (
                SELECT s.pickup_date, s.n, d.trips, z.trips AS zone_trips
                FROM (SELECT pickup_date, count(*) n FROM silver.trips WHERE pickup_date IN (SELECT unnest(?::DATE[])) GROUP BY 1) s
                LEFT JOIN gold.daily d USING (pickup_date)
                LEFT JOIN (SELECT pickup_date, sum(trips) trips FROM gold.daily_zone GROUP BY 1) z USING (pickup_date)
                WHERE s.n IS DISTINCT FROM d.trips OR s.n IS DISTINCT FROM z.trips)""", [list(dates)]).fetchone()[0]
        add("gold", "reconciles_with_silver", "error", g, len(dates), g == 0)
    con.executemany("INSERT INTO meta.dq VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                    [tuple(r.values()) for r in results])
    return results
