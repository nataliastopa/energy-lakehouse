# 0025. Late corrections of the IMGW archive

## Status

Accepted (amended 2026-12-30)

## Date

2026-12-29

## Context

IMGW replaces archive files under the same name (ADR 0006, F2). The archive ingest requests every
month of the year of the previous month (ADR 0007, decision 5), and bronze loads every stored
version. Scheduled silver weather covered only the previous and the current UTC month (ADR 0013,
E3). A correction of an older month reached bronze and stayed there. From 1 February the ingest no
longer requests the closed year.

### Facts

- F1. Dev raw held 12 archive files in 15 versions on 2026-12-29. Two months had been replaced since
  collection started in November 2026: `2026_10_s` twice and `2026_11_s` once. In the columns silver
  uses, no value changed. The last October version added 2 rows, station `400` on 2026-10-30 at 22
  and 23 UTC. No row was removed.
- F2. That October version was stored only on 2026-12-28, after a break. The scheduled silver runs
  of 2026-12-28 and 2026-12-29 started at 2026-11-01 and could not load it; it reached silver by
  hand. A query on dev on 2026-12-29 showed every silver row on the newest version.
- F3. The IMGW change log lists 76 publications of monthly files between 2025-01-01 and 2026-12-29.
  8 of them came two or more calendar months after the month of the data, outside the old silver
  range. 7 of the 8 are inside the new one. The eighth, `2025_01_s` on 2026-02-05, came after the
  ingest had moved on to 2026.
- F4. The log has no monthly December file for 2017, 2018, 2022 and 2024. For 2024 the station-year
  files are logged from 2025-01-09. The station-year files of 2025 are dated 2026-02-17.
- F5. Of the 28 runs of `silver-dev` from 2026-11-07 to 2026-12-29, the longest successful one took
  1.4 minutes. They include all weather from 2025-01-01 to 2026-11-11, 429661 rows (ADR 0021, dev
  runs), read from 12 archive versions.
- F6. The Airflow task `synop_archive`, which loads all archive versions into bronze, took 88
  seconds on 2026-12-29 with 15 versions, start-up included.

## Decision

- Scheduled silver weather starts on the first day of the first month that the archive ingest
  requests for the same run time, taken from the same function (`list_scheduled_months`). It still
  ends on the UTC date of the run. This replaces the start in ADR 0013, E3. PSE and bronze ranges do
  not change.
- Once a year, in February, the closed year is loaded by hand for the last time and checked with a
  query: [docs/imgw-year-end.md](../imgw-year-end.md).
- Station-year files are fetched only when December has no monthly file. This replaces the backfill
  DAG that ADR 0007, decision 5, expected for them.

### Rejected

- **A dbt test that fails when silver has an older version than bronze.** During the year the next
  daily run loads a missed version anyway, and closing the year has a manual step in any case. The
  test would need an exception to the rule that gold reads only from silver
  ([standards](../standards.md)), and each failure would repeat the `gold` task up to 3 times.
- **Full automation:** silver finds new versions in bronze, and the ingest fetches the station-year
  files. That is much code for data that feeds one chart (ADR 0022), and bronze would read 59 more
  versions every day.

## Consequences

- Silver reads every stored version in the range, so runs get longer during the year and start again
  short in February. Estimate, not a measurement: about 3 versions a month (F3) give about 40 in a
  full year; if the whole 1.4 minutes of F5 grew in proportion, that is about 5 minutes, against the
  15-minute wait (ADR 0013). Look at this again if a run takes more than 10 minutes.
- Known limitation: an hour that IMGW removes from a newer version stays in silver. Silver picks the
  newest version per station and hour (ADR 0021, decision 4), and MERGE deletes nothing. Not seen so
  far (F1). The query in the year-end instructions shows such rows.
- Versions are ordered by `last-modified` (ADR 0006, I2). If IMGW restored a file with an older
  time, silver would keep the other one, and the query would not show it.
- Station-year files are loaded only when December has no monthly file (F4). Otherwise corrections
  that IMGW makes only in them do not reach silver. Whether they differ from the last monthly files
  has not been checked; a one-time local comparison is planned for February 2027.
- A missing December raises no alert: a 404 for a closed year is tolerated (ADR 0007, decision 5).
  Only the yearly check finds it.
- Bronze reads every stored version on every run, so unlike silver it never starts short again. If
  the 88 seconds of F6 grew in proportion, a cautious estimate, 59 station-year files would bring it
  to about 7 minutes, and about 150 versions to the 15-minute wait. Before that, bronze should skip
  versions it already holds.
- Prod has no schedule. Its bronze holds the 2026 files fetched on 2026-11-11, but its silver was
  loaded only from 2026-10-01 (ADR 0023, C5). The next release fills the gap by itself only when
  both `make prod-ingest` and `make prod-transform` get a `RUN_TIME` up to 2027-01-31. With a later
  one, the three commands of step 1 of the year-end instructions are needed for prod too, on the
  host with the `PROD_ENV` variables of the `Makefile` as in ADR 0013, G6. The ingest comes first:
  without it prod has no files published after 2026-11-11.
- The range is computed in the Airflow image, so the image needs a rebuild. No bundle deploy.

## Sources

Checked 2026-12-29.

- https://danepubliczne.imgw.pl/data/dane_pomiarowo_obserwacyjne/dane_meteorologiczne/lista_zmian.txt
  (F3, F4) and the directory listing `.../terminowe/synop/2025/` (F4)
- Dev raw files and Airflow task logs (F1, F2), a query on dev bronze and silver (F2)
- Databricks job run history (F5), Airflow task duration of `synop_archive` on 2026-12-29 (F6)

## Amendments

### 2026-12-29: bronze keeps reading every archive version

- B1. Measured in the job history on dev, 12 runs of `bronze-dev` for `synop_archive` from 2026-11-07
  to 2026-12-29: 67 to 78 s, median 75 s. Execution without setup took 66 to 71 s with 11 versions
  and 73 s with 15, so the time grows more slowly than the estimate in Consequences assumes. 8 of
  the 12 runs added no rows.
- B2. Decision: no change now. Skipping stored versions would save an estimated 35 s a day at most (75 s
  minus about 40 s, the median of `his-wlk-cal`, which has one MERGE), and a mistake in it would be silent: a new version left out and stale weather. Reaching the wait
  limit fails visibly.
- B3. Revisit when a run takes more than 10 minutes, the threshold Consequences sets for silver, or
  before loading the station-year files. The fix is to skip run directories whose `raw_partition`
  and `run_id` bronze already holds. That is safe because one run directory is one MERGE.
- B4. The row counts before and after the MERGE serve only the log line. `merge()` in PySpark 4.2.0
  returns nothing, so they cannot simply come from its result. Their cost was not measured.

### 2026-12-30: 2026 is not closed

- C1. The load and check planned for February 2027, and the comparison with the station-year files
  (Consequences), will not be done, because the dev secret is not renewed
  ([ADR 0007](0007-airflow-runtime.md#amendments)). Corrections that IMGW publishes after the last
  dev run do not reach silver.
