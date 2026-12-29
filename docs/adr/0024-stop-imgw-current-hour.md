# 0024. Stop collecting IMGW current-hour readings

## Status

Accepted

## Date

2026-12-29

## Context

Airflow runs only while the laptop is on. PSE data and the monthly IMGW archive can be fetched
later, so a break only delays them. The IMGW synop API serves only the newest hour (ADR 0005), so
the current-hour readings are the only data that a break loses for good.

### Facts

- F1. The archive gives the same values. In the 96 hours stored from 2026-11-04 to 2026-11-14,
  temperature is equal in 5472 of 5472 pairs of station and hour, wind speed in 5471 of 5472 (ADR
  0021, amendment 2026-12-29). Other periods were not compared. Silver replaces a current-hour row
  with the archive row of the same hour (ADR 0021, decision 4), and only the archive has cloud
  cover.
- F2. The archive of November 2026 has 57 of the 62 API stations. Missing: `001` Platforma, `215`
  Szczecinek, `285` Ostrołęka, `345` Koło and `695` Przemyśl.
- F3. The stored hours have gaps. Dev raw holds 106 complete hours, from 2026-11-04T14 to
  2026-12-29T09 UTC. From 2026-11-04T14 to 2026-11-14T10 it has 96 of 237 hours. Nothing was stored
  between 2026-11-14T10 and 2026-12-28T18, while Airflow was off. In the first night after the
  restart, 6 of the 16 hours from 2026-12-28T18 to 2026-12-29T09 were lost (2026-12-28T21 and T23,
  2026-12-29T01, T02, T03 and T05); the cause was not checked, probably the laptop was asleep.
- F4. Gold uses weather in one mart, `mart_weather_vs_generation`, and the dashboard in one chart,
  wind speed vs wind generation (ADR 0022). Prices and savings do not use it.
- F5. Prod never had current-hour readings (ADR 0023, B3) and takes its weather from the archive.
- F6. On 2026-12-29 at about 9:55 Warsaw time, Databricks refused to start a job with "Triggering
  new runs for organization ... is currently disabled temporarily". The same call worked a few
  minutes later. This affects `transform` wherever the readings are collected, so it speaks for
  none of the options.
- F7. GitHub Actions on the Free plan, private repository: 12 USD of compute a month included, 0.002
  USD a minute on a 1-core and 0.006 USD on a 2-core Linux runner, each job rounded up to a full
  minute. Standard runners are free in a public repository; whether that covers the 1-core runner
  was not checked. Scheduled workflows can be delayed or dropped, and in a public repository they
  are disabled after 60 days without repository activity.

### Options

Costs are estimates for a private repository, from the prices in F7 and a month of 31 days. They
include the CI of this repository: 299 minutes on 2-core runners in November 2026, about 1.8 USD.
The job times are assumptions, not measurements: 1 to 2 minutes per current-hour run on a 1-core
runner; for option C also a daily ingest of 3 minutes on a 1-core runner and a daily transform of 15
minutes on a 2-core runner.

- **A. Collect current hours in GitHub Actions**, twice an hour. About 5 to 8 USD of the included
  12 USD a month. Needs a Databricks secret in GitHub that can read and delete raw files, renewed
  before it expires. Hours can still be lost without notice when a run is dropped. Not checked:
  whether IMGW answers requests from GitHub's servers.
- **B. Stop collecting current hours** and use the monthly archive only. No new secret and no cost.
  Weather comes later.
- **C. Move all scheduling to GitHub Actions.** About 8 to 11 USD of the included 12 USD a month.
  Data would refresh without the laptop, but the project would lose Airflow with its catchup, run
  history and retries, and the secret in GitHub would also need the right to start jobs.

## Decision

Option B. The deciding reasons are F1 and F4: the archive brings the same values for 57 stations,
and only one chart uses them. A secret outside the laptop and a second scheduler are too much for
fresher data in that chart. Cost did not decide.

- `ingest_imgw` was paused on 2026-12-29 and its DAG file is removed. The last stored hour is
  2026-12-29T09 UTC.
- `transform` loses the bronze task `synop` and has 8 tasks: `check_ingest >> rce_pln >>
  silver_energy_price >> his_wlk_cal >> silver_grid_generation >> synop_archive >> silver_weather >>
  gold`. `silver_weather` keeps its command `scheduled imgw synop ... --layer silver`, because
  silver `synop` loads both sources.
- Nothing is deleted from raw, bronze or silver, and the run history of `ingest_imgw` stays in the
  Airflow database.
- The code in `src/` stays: the `imgw` ingestion command, bronze `imgw/synop` and the current-hour
  part of silver. Bronze and silver need it to rebuild the stored hours. The ingestion command is
  not needed for that; it stays to keep this change small and a return to option A easy.

Checked before the removal: after the last `transform` with the `synop` task (2026-12-29, 16:30
Warsaw time, 9 tasks successful), dev bronze has the same 106 hours as raw, and silver has all 10
hours stored since 2026-12-28 with `source = 'current'`, the last one 2026-12-29T09.

## Consequences

- Weather for a month arrives with its archive file, around the 5th working day of the next month
  (ADR 0007, F20). Just before that, the newest weather is about 5 to 6 weeks old, and the wind
  chart ends that much earlier than the others. Cloud cover is not affected.
- The five stations of F2 get no new rows. 57 stations stay above the 40 that the mart requires
  (ADR 0022).
- An archive file ends at 23:00 UTC, already the next Warsaw day, so the newest weather day has one
  hour (two in summer) until the next file. `has_full_hour_coverage` keeps it off the chart
  (ADR 0022, A9).
- There is no second source any more. If ingestion rejects every version of a month's file
  (ADR 0006, amendment 2026-12-29), that month has no weather until IMGW corrects the file.
- A laptop that is off now delays data. It loses only archive versions that IMGW replaces in the
  meantime, as before (ADR 0007).
- The stored hours exist only in dev raw and its manual backup (ADR 0003). They do not grow any
  more, so one backup made after 2026-12-29T09 UTC holds all of them. The backup of
  2026-12-28 lacks the last 10.
- To rebuild the stored hours from raw, bronze first and then silver, in the
  `airflow-scheduler` container:

  ```sh
  PY=/opt/energy-lakehouse/venv/bin/python
  "$PY" -m energy_lakehouse.transform manual imgw synop --from-date 2026-11-04 --to-date 2026-12-29
  "$PY" -m energy_lakehouse.transform manual imgw synop --from-date 2026-11-04 --to-date 2026-12-29 --layer silver
  ```

  If bronze lost the archive too, run `manual imgw synop_archive` before the silver step, so that
  the archive rows win; without the bronze archive table the silver step fails. Not run for this
  ADR; unit tests cover the arguments and the transformations.
- Revisit when the dashboard needs weather for the current month, or when Airflow runs outside the
  laptop. Hours missed until then cannot be fetched later.

## Sources

Checked 2026-12-29.

- https://docs.github.com/en/billing/concepts/product-billing/github-actions,
  https://docs.github.com/en/billing/reference/actions-runner-pricing and
  https://docs.github.com/en/actions/reference/workflows-and-actions/events-that-trigger-workflows
  (F7)
- Listing of dev raw and queries on dev bronze and silver (F3, Decision)
- Comparison of `2026_11_s.zip` with the current-hour runs in dev raw (F1, F2)
- Output of a manual job start during the catch-up of dev (F6)
- GitHub Actions run history of this repository (Options, CI minutes)
