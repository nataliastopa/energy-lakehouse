# 0009. PSE backfill with Airflow backfill runs

## Status

Accepted (amended 2026-11-09)

## Date

2026-11-06

## Context

Issue #48: fill the raw partitions of `rce-pln` and `his-wlk-cal` from June 2024 up to the
`ingest_pse` go-live. `ingest_pse` runs daily at 16:00 Europe/Warsaw with `catchup=True` from
2026-11-09 (ADR 0007, decision 5). A run with Warsaw date `W` fetches `rce-pln` for `W + 1` and
`his-wlk-cal` for `W - 1`.

### Facts

PSE API, checked on 2026-11-06 with the query `build_report_url` builds, through `decode_json`,
`validate_rows` and `check_completeness`; nothing was stored:

- F1. Both reports, business dates 2024-06-14, 2025-06-01, 2025-09-30 and 2025-10-01: HTTP 200,
  96 rows, one page, `dtime_utc` in regular 15-minute steps. The ADR 0002 contract accepts all
  eight responses.
- F2. Both reports, 2024-06-01: HTTP 200 with `{"value":[]}`. `rce-pln` 2024-06-13: the same.
  `his-wlk-cal` 2024-06-13: one row, the period ending at `dtime_utc` 2024-06-13 22:00. The
  completeness check rejects all four.
- F3. The earliest complete business date is therefore 2024-06-14 for both reports. 2024-06-12
  was not requested; it is expected to be empty like 2024-06-01.
- F4. One business date is one request per report: 92 to 100 rows fit the default page of 100
  (ADR 0002).

Airflow 3.3.2, read from the image source and `airflow backfill create --help`:

- F5. The runs of a backfill come from `--from-date` and `--to-date` with `catchup=True` forced;
  the DAG `start_date` and `catchup` are not consulted, so runs before 2026-11-09 can be created.
  Only runs whose data interval ended before now are created.
- F6. The dates are parsed with the default timezone, UTC, so a bare date is 00:00 UTC. The dry
  run for 2026-10-01 to 2026-10-03 lists the runs at 2026-10-01 14:00 and 2026-10-02 14:00 UTC
  only: a bare `--to-date` excludes the run on that day.
- F7. `--max-active-runs` limits the backfill's own runs. The DAG `max_active_runs=1` counts only
  non-backfill runs, so a scheduled run can run next to a backfill run. One DAG can have only one
  active backfill.
- F8. `--reprocess-behavior failed` clears an existing failed run and queues it again, clearing
  all its tasks; a successful run is skipped, and a queued or running run is skipped as in flight.
- F9. Backfill runs have `run_type=backfill`. With `CronTriggerTimetable`, `data_interval_end` is
  the trigger time in UTC, so tasks get the same input as scheduled runs and
  `compute_business_date` maps it the same way.

## Decision

- Backfill with `airflow backfill create` for `ingest_pse`, through
  `make airflow-backfill-pse FROM=... TO=...`, with `--max-active-runs 1` and
  `--reprocess-behavior failed`. `make airflow-backfill-pse-dry-run` lists the runs first. No new
  package code: each run is a normal `ingest_pse` run (F9).
- Not a CLI loop over business dates: it would add code outside Airflow and leave no run history,
  so failed dates and resumption would need their own bookkeeping. Ingestion stays in Airflow
  (invariant 5).
- `TO` is the day after the last run date `W` (F6). Three backfills, in this order, each started
  after the previous one is complete (F7):

  | step | `W` | `FROM` | `TO` | `rce-pln` | `his-wlk-cal` |
  |---|---|---|---|---|---|
  | main | 2024-06-15 to 2026-11-05 | 2024-06-15 | 2026-11-06 | 2024-06-16 to 2026-11-06 | 2024-06-14 to 2026-11-04 |
  | edge | 2024-06-13 to 2024-06-14 | 2024-06-13 | 2024-06-15 | 2024-06-14 to 2024-06-15 | 2024-06-12 to 2024-06-13, both fail |
  | tail | 2026-11-06 to 2026-11-08 | 2026-11-06 | 2026-11-09 | 2026-11-07 to 2026-11-09 | 2026-11-05 to 2026-11-07 |

- The edge step is the only way to get `rce-pln` for 2024-06-14 and 2024-06-15, because every run
  fetches both reports. Its two `his-wlk-cal` tasks are expected to fail (F2, F3), so both edge
  runs end failed.
- The tail step starts after 2026-11-08 16:00 Europe/Warsaw, when the run for `W` 2026-11-08 has
  a past data interval (F5). The first scheduled run, 2026-11-09, fetches `rce-pln` 2026-11-10 and
  `his-wlk-cal` 2026-11-08, so the three steps and the schedule leave no gap.
- Resuming: rerun the same command once the backfill is complete. Successful runs are skipped and
  failed runs run again (F8). Runs still queued when Airflow stops stay in the metadata database,
  which `airflow-down` keeps, and continue when it starts again.
- No batching for the Free Edition quota: ingestion runs in the local Airflow and only uploads
  files, so it uses no Databricks compute. The batches the quota requires apply to bronze and
  later layers (`docs/standards.md`, Environment constraints).

## Consequences

- About 880 backfill runs and 1,760 PSE requests. `HttpClient` spaces requests within one task
  only; with `--max-active-runs 1` at most the two tasks of one run and a scheduled run call PSE
  at the same time.
- A rerun of a failed run clears both tasks, so the report that had succeeded is stored again
  under a new `run_id`. PSE partitions are always stored again, so downstream layers already
  accept more than one complete run per business date.
- Rerunning the edge step reruns both failed runs and stores `rce-pln` 2024-06-14 and 2024-06-15
  again. It is run once; its failures are expected, not a reason to resume.
- Each failing edge task uses its Airflow retries before it fails (`default_args`), so the edge
  step takes at least as long as the retry delays.
- The facts rest on samples from five business dates per report; a date in between that breaks
  the contract fails its run, which the resume procedure covers once PSE or the contract changes.

## Amendments

### 2026-11-09: tail step and dates before `start_date` (#66)

- A1. `airflow backfill create --dag-id ingest_pse` for 2026-11-06 to 2026-11-09, the tail step,
  whose dates are all before the DAG `start_date` 2026-11-09. With `--reprocess-behavior failed`:
  0 runs to attempt, because the scheduled runs for 2026-11-07 and 2026-11-08 had already
  "succeeded" in milliseconds without task instances, and F8 skips successful runs.
- A2. With `--reprocess-behavior completed`: 3 runs created, none with task instances, and the
  scheduler marked the backfill complete at once. F5 holds for creating runs, but runs before
  `start_date` get no tasks, so nothing was fetched.
- A3. Workaround used: the package CLI `scheduled <report> <run_time>` in the `airflow-scheduler`
  container, for run times 2026-11-06T15:00:00Z, 2026-11-07T15:00:00Z and 2026-11-08T15:00:00Z.
  It stored `rce-pln` 2026-11-07 to 2026-11-09 and `his-wlk-cal` 2026-11-05 to 2026-11-07, the
  tail step of the Decision table.
- A4. Rule: `airflow backfill create` only for dates on or after `start_date`. Earlier dates go
  through `make airflow-ingest-pse RUN_TIME=...`, one run time at a time, which runs the same
  command as the `ingest_pse` tasks with the same interpreter. This supersedes the "not a CLI
  loop" point of the Decision for those dates only: such runs leave no Airflow run history.
