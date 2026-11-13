"""Write results/pipeline.md (what the pipeline did) and results/congestion.md (what the data says
about the first weeks of congestion pricing), from the warehouse.

    python -m pipeline.report
"""

from pathlib import Path

import matplotlib
import matplotlib.dates

matplotlib.use("Agg")
import matplotlib.pyplot as plt

from . import warehouse

ROOT = Path(__file__).resolve().parent.parent
RESULTS = ROOT / "results"
POLICY_START = "2025-01-05"
ACCENT, DARK, GREY = "#b3261e", "#222222", "#8a8a8a"


def table(rows, header):
    return ["| " + " | ".join(header) + " |", "|" + "---|" * len(header)] + \
           ["| " + " | ".join(str(c) for c in r) + " |" for r in rows]


def pipeline_report(con) -> list[str]:
    files = con.execute("SELECT file, rows FROM meta.files ORDER BY file").fetchall()
    reasons = [r[0] for r in con.execute("SELECT DISTINCT reason FROM silver.quarantine ORDER BY 1").fetchall()]
    q = {(f, r): n for f, r, n in con.execute("SELECT source_file, reason, count(*) FROM silver.quarantine GROUP BY 1, 2").fetchall()}
    valid = dict(con.execute("SELECT source_file, count(*) FROM silver.trips GROUP BY 1").fetchall())
    missing = dict(con.execute("SELECT source_file, avg((passengers IS NULL)::INT) FROM silver.trips GROUP BY 1").fetchall())
    rows = []
    for f, n in files:
        rows.append([f.replace("yellow_tripdata_", "").replace(".parquet", ""), f"{n:,}", f"{valid.get(f, 0):,}",
                     *[f"{q.get((f, r), 0):,}" for r in reasons], f"{missing.get(f, 0):.1%}"])
    total = sum(n for _, n in files)
    out = ["# What the pipeline did", "",
           f"{len(files)} monthly files, {total:,} trips. Quarantined rows by the first rule they fail:", "",
           *table(rows, ["month", "rows", "valid", *reasons, "valid rows missing passenger count"]), ""]
    cols = con.execute("""SELECT file, string_agg(column_name, ', ' ORDER BY column_name) FROM meta.schema_log
                          WHERE lower(column_name) IN ('airport_fee', 'cbd_congestion_fee') GROUP BY 1 ORDER BY 1""").fetchall()
    out += ["Columns that differ between files, matched by name in bronze:", "",
            *table([(f.replace("yellow_tripdata_", "").replace(".parquet", ""), c) for f, c in cols], ["month", "columns"]), ""]
    dq = con.execute("""SELECT check_name, count(*) FILTER (WHERE status = 'warn'), count(*) FILTER (WHERE status = 'error'),
                        string_agg(DISTINCT detail, '; ') FILTER (WHERE status <> 'pass')
                        FROM meta.dq GROUP BY 1 HAVING count(*) FILTER (WHERE status <> 'pass') > 0 ORDER BY 1""").fetchall()
    out += ["Quality checks that did not pass (files affected):", "",
            *table([(c, w, e, d or "") for c, w, e, d in dq], ["check", "warnings", "errors", "detail"]), ""]
    late = con.execute("""SELECT count(*) FROM silver.trips
                          WHERE date_trunc('month', pickup_at) <> CAST(regexp_extract(source_file, '(\\d{4}-\\d{2})', 1) || '-01' AS DATE)""").fetchone()[0]
    out += [f"{late:,} valid trips sit in a different month's file than their pickup (trips across midnight at "
            "a month's edge); they count towards their own day.", ""]
    return out


def complete_days(con) -> None:
    """Days inside a loaded month. The day either side of each file only holds trips that crossed
    midnight at the month's edge (1 March 2024 has 2), so they are left out of comparisons."""
    con.execute("""CREATE OR REPLACE TEMP TABLE complete AS SELECT pickup_date d FROM gold.daily
                   WHERE date_trunc('month', pickup_date) IN (SELECT month FROM meta.files)""")


def congestion(con) -> list[str]:
    complete_days(con)
    # pickup zones where nearly every 2025 trip paid the new charge: the charging zone as the data sees it
    con.execute(f"""CREATE OR REPLACE TEMP TABLE cbd AS
        SELECT pu_zone FROM silver.trips WHERE pickup_date >= DATE '{POLICY_START}'
        GROUP BY 1 HAVING count(*) >= 500 AND avg((cbd_fee > 0)::INT) >= 0.9""")
    zones = con.execute("SELECT count(*) FROM cbd").fetchone()[0]
    names = [r[0] for r in con.execute("SELECT name FROM gold.zones WHERE zone IN (SELECT pu_zone FROM cbd) ORDER BY name").fetchall()]
    # 2025 days from the policy start, matched to the same weekday 52 weeks earlier
    rows = con.execute(f"""
        WITH days AS (SELECT d FROM complete WHERE d BETWEEN DATE '{POLICY_START}' AND DATE '2025-02-28'
                      AND d - INTERVAL 364 DAY IN (SELECT d FROM complete)),
        per AS (
          SELECT g.pickup_date, (g.pu_zone IN (SELECT pu_zone FROM cbd)) AS in_cbd, sum(g.trips) trips, sum(g.fare * g.trips) fare_sum
          FROM gold.daily_zone g GROUP BY 1, 2)
        SELECT p.in_cbd,
               sum(p.trips) FILTER (WHERE p.pickup_date IN (SELECT d FROM days)),
               sum(p.trips) FILTER (WHERE p.pickup_date IN (SELECT d - INTERVAL 364 DAY FROM days)),
               sum(p.fare_sum) FILTER (WHERE p.pickup_date IN (SELECT d FROM days)) / sum(p.trips) FILTER (WHERE p.pickup_date IN (SELECT d FROM days)),
               sum(p.fare_sum) FILTER (WHERE p.pickup_date IN (SELECT d - INTERVAL 364 DAY FROM days)) / sum(p.trips) FILTER (WHERE p.pickup_date IN (SELECT d - INTERVAL 364 DAY FROM days))
        FROM per p GROUP BY 1 ORDER BY 1 DESC""").fetchall()
    ndays = con.execute(f"""SELECT count(*) FROM complete WHERE d BETWEEN DATE '{POLICY_START}' AND DATE '2025-02-28'
                            AND d - INTERVAL 364 DAY IN (SELECT d FROM complete)""").fetchone()[0]
    last = con.execute(f"""SELECT max(d) FROM complete WHERE d <= DATE '2025-02-28'
                           AND d - INTERVAL 364 DAY IN (SELECT d FROM complete)""").fetchone()[0]
    fee = con.execute(f"""SELECT avg((cbd_fee > 0)::INT), avg(cbd_fee) FILTER (WHERE cbd_fee > 0)
                          FROM silver.trips WHERE pickup_date >= DATE '{POLICY_START}'""").fetchone()
    t = [("charging zone pickups" if c else "all other pickups", f"{a / ndays:,.0f}", f"{b / ndays:,.0f}",
          f"{a / b - 1:+.1%}", f"${fa:.2f}", f"${fb:.2f}") for c, a, b, fa, fb in rows]
    out = ["# The first eight weeks of congestion pricing, as yellow taxi data shows them", "",
           f"Manhattan's congestion charge began on {POLICY_START}; yellow taxi trips into or within the zone "
           f"pay a per-trip fee. From then to 28 February, {fee[0]:.1%} of valid trips carried it, at an average "
           f"of ${fee[1]:.2f}.", "",
           f"The charging zone below is defined from the data: the {zones} pickup zones where at least 90% of "
           f"2025 trips paid the fee (each with at least 500 trips): {', '.join(names)}.", "",
           f"Average trips per day, {POLICY_START} to {last} ({ndays} days), against the same weekdays "
           "52 weeks earlier (complete days only):", "",
           *table(t, ["pickups", "per day, 2025", "per day, 2024", "change", "average fare 2025", "average fare 2024"]), "",
           "This is a before-and-after comparison, not an estimate of the policy's effect: anything else that "
           "changed between the two winters (weather, ride-hail prices, the city's economy) is in these numbers "
           "too. Comparing the zone with the rest of the city removes changes that hit both alike.", ""]
    chart(con)
    return out


def chart(con):
    d = con.execute(f"""SELECT pickup_date, sum(trips) FILTER (WHERE pu_zone IN (SELECT pu_zone FROM cbd)) AS cbd,
                               sum(trips) FILTER (WHERE pu_zone NOT IN (SELECT pu_zone FROM cbd)) AS other
                        FROM gold.daily_zone WHERE pickup_date >= DATE '2024-11-01'
                        AND pickup_date IN (SELECT d FROM complete) GROUP BY 1 ORDER BY 1""").df()
    d = d.set_index("pickup_date").rolling(7).mean()
    fig, ax = plt.subplots(figsize=(8, 2.8))
    ax.plot(d.index, d["cbd"], color=ACCENT, lw=1.3, label="pickups in the charging zone")
    ax.plot(d.index, d["other"], color=DARK, lw=1.0, label="all other pickups")
    ax.axvline(matplotlib.dates.datestr2num(POLICY_START), color=GREY, ls="--", lw=0.8)
    ax.text(matplotlib.dates.datestr2num(POLICY_START), ax.get_ylim()[1] * 0.98, " charge begins", fontsize=8, color=GREY, va="top")
    ax.set_ylabel("trips per day, 7-day mean")
    ax.xaxis.set_major_locator(matplotlib.dates.MonthLocator())
    ax.xaxis.set_major_formatter(matplotlib.dates.DateFormatter("%b %Y"))
    ax.legend(frameon=False, fontsize=8, loc="lower left")
    ax.set_title("Yellow taxi pickups, November 2024 to February 2025", loc="left", fontsize=10)
    fig.savefig(RESULTS / "pickups.png", bbox_inches="tight", dpi=150)
    plt.close(fig)


def main():
    con = warehouse.connect()
    RESULTS.mkdir(exist_ok=True)
    (RESULTS / "pipeline.md").write_text("\n".join(pipeline_report(con)) + "\n")
    (RESULTS / "congestion.md").write_text("\n".join(congestion(con)) + "\n")
    print((RESULTS / "pipeline.md").read_text())
    print((RESULTS / "congestion.md").read_text())


if __name__ == "__main__":
    main()
