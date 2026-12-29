# 0013. Triggering bronze from Airflow

## Status

Accepted (amended 2026-12-29). "Gains no data access" in decision 2 is too strong, see the last
amendment. ADR 0024 removes the bronze `synop` task from `transform`.
ADR 0025 replaces the start of the silver weather range (E3).

Identifiers redacted before publication (2026-11-11).

## Date

2026-11-07

## Context

Issue #61. The bronze job `bronze-{target}` (ADR 0011, ADR 0012) is deployed but nothing runs it
on a schedule. ADR 0011 planned a `transform` DAG that triggers the jobs through the package CLI
and left the wiring to a separate decision. Airflow already holds one Databricks identity, the
ingest service principal `energy-lakehouse-{env}-ingest`, mounted only into `airflow-scheduler`
(ADR 0007, decision 4).

### Facts

`databricks-sdk` 0.161.0, the version in `uv.lock`, read in the installed source
(`databricks/sdk/service/jobs.py`, `mixins/jobs.py`, `service/_internal.py`, `errors/sdk.py`):

- F1. `JobsExt.list(*, expand_tasks=None, limit=None, name=None, offset=None, page_token=None)
  -> Iterator[BaseJob]`; `name` is "A filter on the list based on the exact (case insensitive) job
  name."
- F2. `JobsAPI.run_now(job_id: int, *, job_parameters: Optional[Dict[str, str]] = None, ...)
  -> Wait[Run]` posts to `/api/2.2/jobs/run-now`; the returned `Wait` binds `run_id` from the
  response.
- F3. `Wait.result(timeout=timedelta(minutes=20), callback=None)` calls
  `wait_get_run_job_terminated_or_skipped`, which returns the `Run` once `life_cycle_state` is
  `TERMINATED` or `SKIPPED`, whatever its `result_state`; raises `OperationFailed` on
  `INTERNAL_ERROR`; and raises the built-in `TimeoutError` when the deadline passes.
  `OperationTimeout` subclasses `TimeoutError`.
- F4. `JobsAPI.cancel_run(run_id: int) -> Wait[Run]`: "The run is canceled asynchronously".
- F5. `RunResultState` includes `SUCCESS`, `FAILED`, `CANCELED`, `SUCCESS_WITH_FAILURES`,
  `MAXIMUM_CONCURRENT_RUNS_REACHED`, `TIMEDOUT` and others.
- F6. `execution_timeout` in `airflow/dags/ingestion_defaults.py` is 20 minutes.
- F7. `databricks bundle validate -t dev -o json` (CLI v1.23.0, 2026-11-07) with a job-level
  `permissions` entry gives the `bronze-dev` job: `CAN_MANAGE_RUN` for the ingest principal,
  `IS_OWNER` for the deploying user and `CAN_VIEW` for the transform principal. The job-level
  entry is merged with the target-level `permissions`, not replacing them.

## Decision

### 1. A package CLI triggers the job and waits

`python -m energy_lakehouse.transform` runs in the package venv like the ingestion CLI (ADR 0007,
decision 2):

- `scheduled <source> <report> <run_time>`: Airflow passes `data_interval_end` and nothing else.
  The package derives the range: for PSE, the business date of the ingest run of the same Warsaw
  day (`ingestion/pse/schedule.py`) as the end; for `imgw/synop`, the UTC date of the run time;
  the start is 7 days before the end, both included (ADR 0012, amendment "lookback").
  `imgw/synop_archive` gets no dates.
- `manual <source> <report> [--from-date --to-date]`: explicit dates, for testing and wide ranges.

The CLI finds the job by exact name `bronze-{environment}` (F1) and fails unless exactly one job
matches, starts it with `run_now` and its four job parameters (F2), and waits.

- Success only when `result_state` is `SUCCESS`: the waiter returns normally for failed and
  skipped runs too (F3).
- The wait timeout is 15 minutes. `execution_timeout` is 20 minutes (F6); the remaining 5 leave
  time for `cancel_run` (F4) before Airflow kills the task, so a retry never races an orphaned
  run. The CLI then exits non-zero.
- `OperationFailed` (F3) exits non-zero without a cancel: the run has already ended.
- Each outcome is logged with `run_id`, `source`, `report` and `partition` (the date range).
- Errors from the Databricks API itself (permission, not found) propagate unchanged, so the exact
  message reaches the task log.

### 2. Identity and permission

The CLI uses the ingest service principal's profile already mounted into the scheduler. The bundle
grants it `CAN_MANAGE_RUN` on the bronze job (`resources/bronze.yml`, `permissions`). This is an
exception to "grants only in Terraform" (ADR 0011): the job exists only in the bundle, so its ACL
belongs next to it. Unity Catalog grants and service principals stay in Terraform. The ingest
principal gains no data access: the run still executes as the transform principal (`run_as`).

### 3. DAG

`airflow/dags/transform.py`: TaskFlow, `CronTriggerTimetable("30 16 * * *",
timezone="Europe/Warsaw")` (ADR 0007, decision 5), 30 minutes after `ingest_pse` and
`ingest_imgw_archive`; `catchup=False`; `max_active_runs=1`; the shared `DEFAULT_ARGS`; four
sequential tasks `rce_pln`, `his_wlk_cal`, `synop`, `synop_archive`, each one CLI command.
`is_paused_upon_creation=True`, because `dags/` is mounted live into the running stack and the
image needs a rebuild before the venv has the new module.

### Alternatives rejected

- `apache-airflow-providers-databricks` (`DatabricksRunNowOperator`): a new dependency in the
  image (ADR 0007, F5: not installed), and credentials in an Airflow connection, which ADR 0007
  decision 4 rejects. The SDK is already a dependency.
- A schedule on the job in Databricks: the job would run whether or not ingestion ran, could not
  derive the range from Airflow's data interval, and its runs would be invisible to Airflow.
- The job ACL in Terraform (`databricks_permissions`): the job is created by the bundle, so
  Terraform would need its ID from another tool's state, and two tools would manage the same
  job's permissions.

## Consequences

- The ingest service principal can start, cancel and view runs of `bronze-{env}`, nothing more on
  the job; it still has only `workspace-consume` (ADR 0007). `workspace-consume` plus
  `CAN_MANAGE_RUN` is enough for `run_now` and `get_run` (amendment 2026-11-07, A1).
- A bronze run longer than 15 minutes is cancelled and retried by Airflow; the insert-only MERGE
  (ADR 0012) makes the retry safe.
- A new task in `transform` needs a rebuild of the Airflow image (`make airflow-build`) before the
  DAG is unpaused.

## Amendments

### 2026-11-07: dev results

- A1. Manual trigger in `airflow-scheduler` (`manual imgw synop`, 2026-11-06..2026-11-07):
  `bronze-dev` run <id> ended `SUCCESS`, exit code 0, as
  `energy-lakehouse-dev-ingest`. `workspace-consume` plus `CAN_MANAGE_RUN` is enough for
  `run_now` and `get_run`.
- A2. Scheduled run `scheduled__2026-11-07T15:30:00+00:00`: success, 4 tasks, started 15:33:07
  UTC, ended 15:36:58 UTC, about 4 minutes, well under the 15-minute wait.
- A3. `make airflow-test`: 19 tests OK in the running Airflow 3.3.2. `airflow dags
  list-import-errors`: "no data found".

### 2026-11-09: silver energy price (#68)

- B1. `transform` gets a fifth task, `silver_energy_price`, directly after `rce_pln`:
  `rce_pln >> silver_energy_price >> his_wlk_cal >> synop >> synop_archive`, sequential because
  of the Free Edition quota. It triggers `silver-{env}` (ADR 0014, decision 5).
- B2. The CLI keeps one form: `scheduled <source> <report> <run_time>` and `manual ...` take
  `--layer {bronze,silver}`, default `bronze`, so existing commands are unchanged. The task runs
  `scheduled pse rce-pln <run_time> --layer silver`: the range is the one `build_scheduled_request`
  gives the bronze `rce-pln` task for that run time, 8 business dates, with no second
  calculation. `--layer silver` is accepted only for `pse/rce-pln` (exit code 2 otherwise).
- B3. Silver is found by exact name `silver-{environment}` and started with only `from_date` and
  `to_date`. The wait, the cancel on timeout and "success only on `SUCCESS`" are the same code
  path as bronze (decision 1). Superseded in part by ADR 0018 (decision 4) and D3 below:
  `report` is now passed as well.
- B4. `resources/silver.yml` grants the ingest principal `CAN_MANAGE_RUN`, as decision 2 does for
  bronze.
- B5. Duration: on dev, `silver-dev` over 3 business dates took about 1.5 minutes (2026-11-07
  16:48:14 to 16:49:36 Europe/Warsaw), and over all 876 dates a few minutes. 8 dates fit in the
  15-minute wait.
- B6. As in Consequences, the Airflow image needs a rebuild before the new task can run.

### 2026-11-09: gold (#74)

- C1. `transform` gets a sixth task, `gold`, directly after `silver_energy_price`:
  `rce_pln >> silver_energy_price >> gold >> his_wlk_cal >> synop >> synop_archive`. The gold
  marts read silver `energy_price` (ADR 0015), so gold runs once that table is refreshed.
- C2. `--layer gold` follows B2: accepted only for `pse/rce-pln` (exit code 2 otherwise). The
  task runs `scheduled pse rce-pln <run_time> --layer gold`; the range appears only in the log
  line, the job gets none.
- C3. Gold is found by exact name `gold-{environment}` and started without job parameters:
  `resources/gold.yml` declares none. The wait, the cancel on timeout and "success only on
  `SUCCESS`" are the same code path as bronze and silver (decision 1). The request type is
  renamed `BronzeRequest` to `JobRequest`, since it now serves three layers.
- C4. `resources/gold.yml` grants the ingest principal `CAN_MANAGE_RUN`, as decision 2 does for
  bronze.
- C5. Duration: on dev, a `gold-dev` run took about 1-2 minutes, which fits the 15-minute wait.
- C6. As in Consequences, the Airflow image needs a rebuild before the new task can run.

### 2026-11-09: silver grid generation (#82)

- D1. `transform` gets a seventh task, `silver_grid_generation`, directly after `his_wlk_cal`, and
  `gold` moves after it:
  `rce_pln >> silver_energy_price >> his_wlk_cal >> silver_grid_generation >> gold >> synop >>
  synop_archive`. Gold runs once both silver tables (`energy_price`, `grid_generation`) are
  refreshed, so the gold models that will read grid data see the same run's silver. The chain stays
  sequential because of the Free Edition quota.
- D2. `--layer silver` is accepted for `pse/rce-pln` and `pse/his-wlk-cal`; `--layer gold` stays
  `pse/rce-pln` only; other reports still exit with code 2. The task runs
  `scheduled pse his-wlk-cal <run_time> --layer silver`: the range is the one
  `build_scheduled_request` gives the bronze `his-wlk-cal` task for that run time, 8 business
  dates, with no second calculation (as B2).
- D3. `silver-{env}` is now started with `report`, `from_date` and `to_date`. `report` comes from
  the request (`rce-pln` or `his-wlk-cal`), not from a constant; the job parameter declared in
  `resources/silver.yml` (ADR 0018, decision 4) selects the table. B3 is superseded on this point;
  the wait, cancel and success rule are unchanged.
- D4. No new permission: the ingest principal already has `CAN_MANAGE_RUN` on `silver-{env}` (B4).
- D5. As in Consequences, the Airflow image needs a rebuild before the new task can run.

### 2026-11-11: silver weather (#99)

- E1. `transform` gets an eighth task, `silver_weather`, after both bronze IMGW tasks, and `gold`
  moves to the end:
  `rce_pln >> silver_energy_price >> his_wlk_cal >> silver_grid_generation >> synop >>
  synop_archive >> silver_weather >> gold`. `weather_hourly` merges current hours and archive
  files (ADR 0021, decision 4), so it runs once both bronze tables are loaded. Gold runs last
  because the weather mart (ADR 0022) reads silver `weather_hourly`; D1's reason, gold after every
  silver table it reads, now covers three tables. The chain stays sequential because of the Free
  Edition quota.
- E2. `--layer silver` is accepted for `pse/rce-pln`, `pse/his-wlk-cal` and `imgw/synop`;
  `imgw/synop_archive` and other reports still exit with code 2, and `--layer gold` stays
  `pse/rce-pln` only. The task runs `scheduled imgw synop <run_time> --layer silver`.
- E3. Unlike B2 and D2, the silver synop range is not the bronze one. It runs from the first day
  of the month before the UTC month of the run time to the UTC date of the run time, both
  included (IMGW hours are UTC, ADR 0005). The monthly archive file of the previous month is
  published around the 5th working day after the month ends and replaced during the following
  weeks (ADR 0006, F2: `2026_09_s.zip` logged on 2026-10-06, 10-16, 10-23 and 10-30; ADR 0007,
  F20). Silver filters archive versions by the month their file covers (ADR 0021, decision 5), so
  a 7-day range would miss a newly published or replaced previous-month file, and its rows would
  never replace the current rows of the same hours. Covering the whole previous month picks up
  every version published during the current month; the current month is covered for the
  current-hour runs. In January the range starts on 1 December of the previous year. Bronze
  ranges (decision 1) are unchanged.
- E4. `silver-{env}` is started with `report=synop` and that range, through the same code path as
  D3. No new permission (B4).
- E5. Duration: a manual trigger in `airflow-scheduler` from this branch,
  `scheduled imgw synop 2026-11-11T15:30:00Z --layer silver`, started `silver-dev` run
  <id>, which ended `SUCCESS` over partition 2026-10-01..2026-11-11 (42 days) in about
  1.5 minutes end to end. A 62-day range is expected to stay well under the 15-minute wait.
  `make airflow-test`: 23 tests OK.
- E6. As in Consequences, the Airflow image needs a rebuild before the new task can run.

### 2026-12-28: gaps after a long break

Airflow was off from 2026-11-14 to 2026-12-28. The catchup of `ingest_pse` stored the 45 missed
runs in raw, but `transform` has no catchup and its range held only the last 8 business dates, so
the older ones would never have reached silver and gold, and no test would have failed.

- G1. Scheduled PSE bronze and silver ranges start on the first day of the month before the Warsaw
  date of the run time. This supersedes the PSE range in decision 1, B2 and D2. The start does not
  follow the end of the range: on the last day of a month `rce-pln` ends in the next month, and the
  range would lose a whole month. A break of up to about 4 weeks is always covered; a longer one
  may need `manual` with a wide range. Bronze `imgw/synop` keeps the 7-day lookback (ADR 0012).
- G2. `transform` starts with `check_ingest`: `python -m energy_lakehouse.ingestion check-pse
  <run_time>` exits with code 1 unless raw has a complete run for both PSE business dates of the
  run time. The task retries like the others (`DEFAULT_ARGS`) and uses no Databricks compute. It
  does not check the IMGW archive: an unchanged file stores nothing, and a late one is loaded by
  the next run. After a long break the retries can run out before the catchup reaches the newest
  date; clear `check_ingest` once the catchup is done.
- G3. `dbt/tests/assert_no_business_date_gaps.sql` fails when a mart skips a business date. It
  does not use the current date; a missing newest date is what G2 catches. Neither notices that
  Airflow is off.
- G4. A date PSE never publishes stops `transform` for one run per report, then keeps the gap test
  failing until an exception with its source is added. Until then the `gold` task retries, which is
  up to 4 full `dbt build` runs and 4 emails a day.
- G5. Not `catchup=True` on `transform`: 45 full runs of 8 jobs would risk the Free Edition quota.
- G6. Prod gets the same ranges and the gap test with the next release. Its dates missed since the
  first load must be ingested (`make prod-ingest` per run time) before the next `make
  prod-transform`, or the gap test fails. Dates before the start of the scheduled range also need
  `python -m energy_lakehouse.transform manual` for bronze and silver of both PSE reports, with the
  `PROD_ENV` variables of the `Makefile`, before gold.
- G7. The Airflow image needs a rebuild and the bundle a deploy before the DAG can run. Runs up to
  2026-12-31 cover the whole break; from 2027-01-01 the range starts on 2026-12-01 and November
  needs `manual`.

### 2026-12-29: a time limit in Databricks

The 15-minute wait of decision 1 runs on the laptop, and so does the cancel. If the laptop goes away
during a run, nothing stops that run. The jobs had no `timeout_seconds` (0 on all six), one
concurrent run and queueing on, so a hung run would hold back every later one: each retry would
wait in the queue, be cancelled after 15 minutes and leave the hung run in place.

- T1. `timeout_seconds: 1080` (18 minutes) on the bronze, silver and gold jobs, also for runs
  started by hand. More than 15, so that the laptop cancels first while it is there. Less than 20,
  the 15-minute wait plus the 5-minute `retry_delay`: a retry then queues for at most about 13
  minutes. In that worst case about 2 minutes are left for the run itself, so it may take one more
  retry. The longest of the 87 runs from 2026-11-07 to 2026-12-29, dev and prod, took 2 minutes;
  the silver load of all dates (B5) took 1.3.
- T2. No `idempotency_token`. It would only prevent a second run when the response to `run_now` is
  lost. That run never overlaps the first one and gives the same tables (MERGE, dbt), at the cost
  of a minute or two. A token without the try number would do harm: Databricks returns the existing
  run for a known token, so a retry after a failure would get the failed run back.
- T3. Not verified: a run that reaches the limit. No run has hung, and we did not hang one on
  purpose. By the documentation Databricks sets such a run to "Timed Out"
  (https://docs.databricks.com/aws/en/jobs/configure-job, read 2026-12-29). That state sends the
  failure email (ADR 0020, F1), whose delivery ADR 0020 also lists as not verified.
- T4. Not verified: whether time in the queue counts towards `timeout_seconds`. The same page does
  not say, and no run has queued so far. If it counts, a retry that queued for long has less time
  left to run.
- T5. The limit works only after `databricks bundle deploy`: on dev after the merge, on prod with
  the next release. The Airflow image needs no rebuild.

### 2026-12-29: what a stolen ingest secret could do

Decision 2 says that the ingest principal gains no data access from `CAN_MANAGE_RUN`. That is too
strong:

- S1. Certain, from its own grants: read and write files in the raw volume of its environment
  (`infra/databricks/main.tf`), including deleting them (ADR 0007, F33), and start or cancel the
  three jobs. Raw is append-only by the code, not by the permission, so false files could reach
  bronze.
- S2. Probable: `run_now` in the pinned SDK (0.161.0) accepts `dbt_commands`, and the principal has
  `CAN_MANAGE_RUN` on the gold job (C4). It could then run its own dbt commands, and so SQL, as the
  transform principal, which reads raw and writes bronze, silver and gold. Not verified: we did not
  try to override the commands on Databricks.
- S3. Accepted: the secret is stored outside the repository and expires after 90 days, and dev and
  prod have separate principals (ADR 0007, ADR 0023). Dev raw has a manual copy outside Databricks,
  prod raw has none (ADR 0003).
