# A medallion pipeline on NYC taxi data

Twenty million yellow taxi trips go through a bronze, silver and gold pipeline in DuckDB. The
data is six monthly files from the NYC Taxi and Limousine Commission: January and February
2024, and November 2024 to February 2025. The pipeline is built for the properties a
production data pipeline needs, and each one has a test:

- **Idempotent.** A file already loaded with the same hash is skipped, so running twice
  changes nothing.
- **Incremental equals full.** Loading files one month at a time gives exactly the same
  silver and gold tables, row for row, as loading everything at once.
- **Late records land on their own day.** A trip from 31 December in the January file
  updates 31 December.
- **Schema drift is absorbed and recorded.** Columns are matched by name, so the
  `cbd_congestion_fee` column added in January 2025 loads without a code change.
- **Corrected files replace old ones.** A republished file has its old rows removed from
  every layer before it is loaded again.
- **Bad rows are quarantined, not dropped.** Each one keeps the reason it failed.
- **A failed check publishes nothing.** Each file is one transaction; an error-level check
  rolls the whole file back.

```
uv venv && uv pip install -e ".[dev]"
python -m pipeline.fetch           # 6 files, about 340 MB, checked against their SHA-256
python -m pipeline.run             # new or changed files only; --rebuild for everything
python -m pipeline.report          # results/pipeline.md and results/congestion.md
pytest                             # 12 tests on small synthetic files
```

## Layers

| layer | table | what is in it |
|---|---|---|
| meta | `files`, `schema_log`, `runs`, `dq` | each file's hash and columns, each run, every check result |
| bronze | `trips` | every row as delivered, plus its source file and row number |
| silver | `trips` | valid trips, typed and renamed, with an id built from their contents |
| silver | `quarantine` | rejected rows and the first rule each failed |
| gold | `daily_zone`, `daily`, `zones` | trips, revenue, fares, card tip rate and fee counts by day and pickup zone |

**Silver rules**, applied in order:

1. Required fields missing.
2. Pickup outside the file's month, give or take a day.
3. Dropoff before pickup.
4. Longer than six hours.
5. Negative fare or total.
6. Distance below 0 or above 200 miles.
7. Over 90 mph.
8. Pickup zone unknown (zone 264, or outside 1 to 263).
9. An exact duplicate of a trip already loaded, in the same file or an earlier one.

A missing passenger count is kept and counted, not rejected.

**Gold** is rebuilt only for the pickup dates a file touches. It is then reconciled against
silver: trips per day in `daily`, in `daily_zone` and in silver must agree, or the file is
rolled back.

## What the run found

All six files load in 23 seconds on an M4 Pro when nothing else is running (3 to 5 seconds
a month; up to 8 while the machine was training a model), and a second run loads nothing.

| month | rows | valid | negative amount | unknown pickup zone | over six hours | valid rows missing passenger count |
|---|---|---|---|---|---|---|
| 2024-01 | 2,964,624 | 2,913,334 | 37,561 | 11,776 | 1,772 | 4.7% |
| 2024-02 | 3,007,526 | 2,954,026 | 40,729 | 10,916 | 1,736 | 6.1% |
| 2024-11 | 3,646,369 | 3,560,434 | 71,745 | 10,973 | 1,851 | 10.2% |
| 2024-12 | 3,668,371 | 3,575,639 | 79,014 | 11,450 | 1,902 | 8.8% |
| 2025-01 | 3,475,226 | 3,319,889 | 144,425 | 9,325 | 1,203 | 13.7% |
| 2025-02 | 3,577,543 | 3,384,586 | 183,036 | 8,408 | 1,133 | 20.0% |

Full breakdown by rule: `results/pipeline.md`.

- **Negative amounts are refunds and voids.** They quadrupled from early 2024 to early 2025,
  reaching 5.1% of rows, and tripped the quarantine warning three times. A finance pipeline
  would route them to an adjustments table rather than quarantine.
- **Missing passenger counts climbed from 4.7% to 20.0%.** It looks like a change in how
  trips are reported, not in the trips themselves.
- **Only 149 valid trips sat in another month's file.** All were trips across midnight at
  the month's edge.

## Congestion pricing

Manhattan's congestion charge began on 5 January 2025. I defined the charging zone from the
data rather than from a map: the pickup zones where at least 90% of 2025 trips paid the new
fee. That gives 38 zones, all in Manhattan below 60th Street, the boundary the policy uses.
After 5 January, 73.6% of valid trips paid the fee, at $0.75 a trip.

Average trips per day over 54 complete days from 5 January 2025, against the same weekdays a
year earlier:

| pickups | 2025 | 2024 | change | average fare 2025 | 2024 |
|---|---|---|---|---|---|
| in the charging zone | 67,473 | 57,996 | +16.3% | $15.45 | $15.86 |
| everywhere else | 47,662 | 40,809 | +16.8% | $21.90 | $22.11 |

![pickups](results/pickups.png)

Yellow taxi pickups grew by about the same amount inside and outside the zone, so the $0.75
charge left no visible dent in taxi demand in the first eight weeks. This is a before-and-
after comparison, not a causal estimate. Comparing the zone with the rest of the city
removes changes that hit both, such as weather or the economy, but not changes specific to
Manhattan.

## Mistakes caught on the way

- **The first zone rule quarantined trips that ended outside New York City.** Zone 265 is
  "Outside of NYC", and 69,768 trips went there, to places like New Jersey. Those are real
  trips, so only the pickup zone (which gold is keyed on) must now be known. That recovered
  114,787 trips.
- **The first year-on-year comparison included partial days.** It matched 28 February 2025
  with 1 March 2024, a day that held 2 trips (spill-over across midnight). That pulled the
  2024 average down and inflated both growth figures by about 2.6 points. Comparisons now
  use complete days only.

## Tests

12 tests on small parquet files written by the tests, so CI downloads nothing:

- idempotency;
- incremental equals full, with late trips in both directions;
- a late trip updating its own day;
- new and renamed columns, plus a NULL (not zero) fee for files without that column;
- a missing required column failing and leaving every table empty;
- a corrected file replacing the old one, identical to a fresh load;
- every silver rule;
- duplicates across files;
- an error-level check rolling back one file while the other loads;
- trips ending outside the city being kept;
- the period window;
- the complete-days filter.

I planted seven bugs in the pipeline one at a time, and the tests catch all of them.

## Limits

- **Single machine.** One DuckDB file. The same design maps onto partitioned parquet on
  object storage with an orchestrator, but I did not build that.
- **Duplicates depend on processing order.** The first copy of a duplicate is kept, so order
  matters. The runner always processes files in name order, which is month order.
- **No adjustments table.** Refunds (negative amounts) are quarantined rather than modelled.

## Data

NYC Taxi and Limousine Commission, TLC Trip Record Data,
<https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page>. Files are fetched from the
TLC's CloudFront distribution and checked against the hashes in `pipeline/fetch.py`.
