# energy-lakehouse

[![CI](https://github.com/nataliastopa/energy-lakehouse/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/nataliastopa/energy-lakehouse/actions/workflows/ci.yml)

When is electricity cheapest in Poland, and how much does a household save by running its
dishwasher, washing machine and tumble dryer then instead of in the evening? This project answers
that with an end-to-end batch lakehouse on real public data: daily market prices from PSE (the
Polish transmission system operator) and weather data from IMGW (the Polish meteorological
institute) are ingested by Airflow, stored unchanged in Databricks, refined with PySpark and dbt,
and shown on a Databricks dashboard.

**Status (2026-12-30):** finished portfolio project. Airflow is switched off by 2027-02-03, dev is
not refreshed after that, and no further prod run is planned
([ADR 0007](docs/adr/0007-airflow-runtime.md#amendments)).

At a glance:

- Data sources: PSE prices and generation; IMGW weather from the monthly archive.
- Pipeline: Airflow -> Unity Catalog raw -> PySpark bronze/silver -> dbt gold -> AI/BI dashboard.
- Dev and prod with separate service principals; prod was released from annotated tags (see
  Releases) and loaded once, with a 7-day window. All results below are from dev.
- Quality: 953 tests, CI on every pull request and push to main, 25 ADRs.
- Result: shifting a dishwasher, washing machine or dryer to the cheapest window would have
  saved on average about 0.23-0.45 PLN per cycle over about 2.4 years of data.

## Result

Average saving per cycle over 880 business dates (about 2.4 years, 2024-06-14 to 2026-11-10,
checked 2026-12-30) of dev data, from `mart_shift_savings`
([ADR 0016](docs/adr/0016-gold-household-cost-and-windows.md), amendment A3):

| Appliance | Average saving per cycle | Min | Max |
| --- | --- | --- | --- |
| Tumble dryer | 0.45 PLN | 0.02 PLN | 1.64 PLN |
| Dishwasher | 0.41 PLN | 0.01 PLN | 1.75 PLN |
| Washing machine | 0.23 PLN | 0.02 PLN | 0.78 PLN |

Values are rounded to 2 decimals; the exact values are in ADR 0016, amendment A3.

Of the 2,640 cheapest windows on these 880 dates (one per appliance and date), 66% start between
09:00 and 12:59 local time and 29% between 00:00 and 02:59 (`mart_cheapest_windows`, checked
2026-12-30). The 90 autumn and winter days on the dashboard below differ: about half of their
windows start between 00:00 and 02:59.

Assumptions: the RCE price (the market energy price published by PSE, plus excise and VAT) stands in
for a dynamic tariff, the default start times (dishwasher 19:00, washing machine 17:00, tumble dryer
18:00) are synthetic, and each appliance draws constant power over its cycle (energy per cycle from
the EU EPREL database). Seller margin and distribution fees are left out, so
these figures are the energy component only, not a bill.

The daily average price falls as the share of PV and wind in demand rises: the correlation is
-0.539 over 929 business dates of dev data (2024-06-14 to 2026-12-29, checked 2026-12-30), from
`mart_price_vs_renewables`. Over the first 878 dates, up to 2026-11-08, it is -0.586
([ADR 0019](docs/adr/0019-gold-price-vs-renewables.md), amendment A2).

IMGW weather tracks wind generation: daily mean wind speed across IMGW synoptic stations
correlates 0.859 with daily mean wind generation over 334 days of dev data (2026-01-01 to
2026-11-30, checked 2026-12-29) with weather for every hour, from at least 40 stations on average,
from `mart_weather_vs_generation`
([ADR 0022](docs/adr/0022-gold-weather-vs-generation.md), amendment A8).

![Dashboard: average saving per cycle by appliance, estimated yearly saving table, daily gross price, average price by local hour, cheapest window start hour by appliance, daily price vs renewable share, average PV, wind and price by local hour, wind speed vs wind generation](docs/images/dashboard.png)

The screenshot of 2026-12-30 shows the last 90 days, the dashboard's default, so its averages differ
from the 880-day results above; its weather points end on 2026-11-30. The yearly saving is an
estimate that assumes one cycle of each appliance every day.

## Architecture

```mermaid
flowchart LR
    pse[PSE API<br/>prices,<br/>generation]
    imgw[IMGW<br/>monthly archive]

    subgraph laptop[Laptop]
        airflow[Airflow<br/>Docker, CLI]
    end

    subgraph dbx[Databricks Free Edition]
        raw[("Unity Catalog<br/>volume (raw)")]
        bronze[(bronze<br/>PySpark insert)]
        silver[(silver<br/>PySpark MERGE)]
        gold[(gold<br/>dbt, SQL<br/>warehouse)]
        dash[AI/BI<br/>dashboard]
    end

    pse --> airflow
    imgw --> airflow
    airflow -- upload --> raw
    raw --> bronze --> silver --> gold --> dash
    airflow -. trigger jobs .-> dbx

    tf[Terraform<br/>infra, grants] -.-> dbx
    dab[Asset Bundles<br/>jobs, dashboard] -.-> dbx
    ci[GitHub Actions<br/>CI checks]
```

- Airflow fetches and validates, then uploads raw files with the Databricks SDK. Databricks never
  calls external APIs and never reads Azure storage ([ADR 0003](docs/adr/0003-storage.md)).
- Airflow triggers the bronze, silver and gold jobs in sequence with the ingest principal's
  run-only permission (`CAN_MANAGE_RUN`); the jobs themselves run as the transform principal
  ([ADR 0013](docs/adr/0013-transform-trigger.md)).
- Azure holds only the Terraform state ([ADR 0004](docs/adr/0004-terraform-state-and-ci.md)).

## Stack

| Tool | Why | ADR |
| --- | --- | --- |
| Python 3.12 | Matches Databricks serverless environment version 6 | [0001](docs/adr/0001-python-version.md) |
| Unity Catalog volume | Raw storage that Free Edition can read without Azure credentials | [0003](docs/adr/0003-storage.md) |
| Terraform (state in Azure Blob) | Schemas, volumes, service principals and grants; state survives a lost laptop | [0004](docs/adr/0004-terraform-state-and-ci.md) |
| Airflow 3 (Docker, LocalExecutor) | Scheduling, catchup and backfill on one laptop | [0007](docs/adr/0007-airflow-runtime.md) |
| PySpark on serverless | Bronze and silver jobs; tested locally on the same Spark version, 4.2.0 | [0010](docs/adr/0010-spark-runtime-and-local-tests.md) |
| Databricks Asset Bundles | Jobs, the project wheel and the dashboard deployed from the repository | [0011](docs/adr/0011-databricks-job-deployment.md) |
| dbt Core on a SQL warehouse | Gold models, seeds with sourced tariffs, tests | [0015](docs/adr/0015-dbt-on-databricks.md) |
| AI/BI dashboard | Built in the editor, exported to JSON, names edited there, drift-tested | [0017](docs/adr/0017-dashboard-in-bundle.md) |

## Engineering highlights

- **Data contracts at ingestion.** API rows go through Pydantic models of the used fields only; a
  missing field or changed type fails the run, an unknown field logs a warning. A PSE business date
  must have 92, 96 or 100 periods, or nothing is stored
  ([ADR 0002](docs/adr/0002-pse-time-paging-and-contract.md),
  [ADR 0005](docs/adr/0005-imgw-current-hour-contract.md)).
- **Raw is immutable, bronze and silver loads can be repeated.** Each run writes a new `run_id=`
  directory with a `_SUCCESS` marker and never overwrites. Bronze is an insert-only MERGE; silver
  MERGEs PSE data on `period_start_utc` and weather on station and hour. On 2026-12-30 the day's
  six bronze and silver steps were repeated on dev over the same raw files, and all eight tables
  they write stayed identical, row by row. This is a one-time check, not a CI test
  ([ADR 0010](docs/adr/0010-spark-runtime-and-local-tests.md#amendments),
  [ADR 0012](docs/adr/0012-bronze-design.md),
  [ADR 0014](docs/adr/0014-silver-energy-price.md)).
- **UTC everywhere, 23- and 25-hour days handled.** PSE period times come only from
  `dtime_utc`, never from the local time fields; local time exists only in `_local` display
  columns. Silver checks each day against the length of its Warsaw day and quarantines incomplete
  days; the first full silver load had three 100-period and two
  92-period days and 0 quarantined
  ([ADR 0014](docs/adr/0014-silver-energy-price.md),
  [ADR 0016](docs/adr/0016-gold-household-cost-and-windows.md)).
- **Decimal and negative prices.** Prices are `Decimal` from the API to `decimal(12,5)` in silver.
  Negative prices are valid and pass through to costs; the lowest dev price is -1457.59 PLN/MWh,
  checked 2026-12-30 ([ADR 0014](docs/adr/0014-silver-energy-price.md)).
- **Least-privilege service principals.** The ingest principal can only read and write its own
  raw volume and run the jobs; the transform principal reads raw and writes bronze, silver and gold.
  What a stolen ingest secret could still do is in
  [ADR 0013](docs/adr/0013-transform-trigger.md#amendments).
  OAuth M2M secrets live outside the repository and expire after 90 days
  ([ADR 0007](docs/adr/0007-airflow-runtime.md),
  [ADR 0011](docs/adr/0011-databricks-job-deployment.md)).
- **Dev and prod.** Separate service principals and grants from the same Terraform; the bundle
  prod target runs in production mode and is deployed from annotated release tags. Prod is
  verified by job run results and dbt tests, because the admin has no `SELECT` on prod
  ([ADR 0011](docs/adr/0011-databricks-job-deployment.md),
  [ADR 0023](docs/adr/0023-prod-release.md)).
- **Monitoring.** Failed Databricks jobs send an email; failed Airflow tasks send an ntfy push
  ([ADR 0020](docs/adr/0020-alerts.md)).
- **Tests and CI.** As of 2026-12-30, 953 pytest tests pass with 96.68% coverage (minimum 95%),
  including local Spark tests. CI runs `make lint`, `make test`, `dbt parse`, all
  pre-commit hooks (terraform validate, sqlfluff) and a gitleaks scan of the full Git history,
  and in a separate job builds the Airflow image and runs the DAG tests in it, with no cloud
  credentials
  ([ADR 0004](docs/adr/0004-terraform-state-and-ci.md),
  [ADR 0010](docs/adr/0010-spark-runtime-and-local-tests.md)).
- **dbt data tests and unit tests.** As of 2026-12-30, 89 data tests and 8 unit tests, among them
  the cheapest-window logic on fixed 92- and 100-period days and hand-calculated gross prices and
  savings, run in every gold build; seeds carry the statutory source of each tariff value
  ([ADR 0016](docs/adr/0016-gold-household-cost-and-windows.md)).

## How to run

### Tests

No accounts or credentials needed. On macOS or Linux, install:

- git and `make`
- [uv](https://docs.astral.sh/uv/getting-started/installation/); it downloads Python 3.12 itself
- JDK 17, for the local Spark tests ([ADR 0010](docs/adr/0010-spark-runtime-and-local-tests.md)):
  `brew install --cask temurin@17` on macOS, `sudo apt install openjdk-17-jdk-headless` on Ubuntu
- on Linux, the system time zone database (`tzdata`), which minimal images leave out

On macOS the `Makefile` finds JDK 17 itself. On Linux, set `JAVA_HOME` to JDK 17 if `java -version`
shows another version.

```sh
git clone https://github.com/nataliastopa/energy-lakehouse.git
cd energy-lakehouse
uv sync --locked
make lint
make test
make dbt-parse   # dbt deps and parse with the pinned dbt-databricks, no connection
```

### Deployment

Install the tools above except the JDK, and also:

- A Databricks Free Edition workspace and the Databricks CLI with an admin profile
  `energy-lakehouse` in `~/.databrickscfg`.
- An Azure for Students subscription and the Azure CLI, for the Terraform state only.
- Terraform 1.17.1, the exact version `infra/databricks/versions.tf` requires.
- Docker with Compose, for Airflow and the DAG tests.
- `jq`, for `make airflow-profile`.

`infra/bootstrap.sh` stops if its storage account name is taken, and Azure names are global. In your
own copy, first set another name in the script and in `infra/databricks/backend.tf`.

Deploy to dev from the cloned repository, in this order:

```sh
az login
infra/bootstrap.sh                    # Terraform state storage in Azure; safe to re-run
cp infra/databricks/terraform.tfvars.example infra/databricks/terraform.tfvars   # then set databricks_account_id
make tf-init && make tf-plan && make tf-apply   # schemas, volumes, service principals, grants
make airflow-profile                  # ingest principal secret into a profile file outside the repo
databricks bundle deploy -t dev -p energy-lakehouse   # wheel, bronze/silver/gold jobs, dashboard
cp .env.example .env                  # then fill in the Airflow secrets
make airflow-up                       # local Airflow; all DAGs start paused
```

The value for `databricks_account_id` is `account_id` in the output of
`databricks auth describe -p energy-lakehouse`.

On a new deployment, `silver_weather` fails and gold does not run until the first IMGW monthly file
is stored. In January and early February none may be available yet.

`make airflow-build` rebuilds the image after a change in `src/`, `make airflow-test` runs the DAG
tests, and `make airflow-backfill-pse FROM=YYYY-MM-DD TO=YYYY-MM-DD` backfills PSE history
([ADR 0009](docs/adr/0009-pse-backfill.md)). Dashboard changes follow
[dashboards/README.md](dashboards/README.md).
`make airflow-ingest-pse RUN_TIME=2026-11-08T15:00:00Z` ingests one PSE run time before the DAG `start_date`, which a backfill skips.
`make prod-ingest RUN_TIME=...` and `make prod-transform RUN_TIME=...` run prod by hand from a release tag ([ADR 0023](docs/adr/0023-prod-release.md)).

## When source data is bad

Ingestion checks a PSE day or an IMGW archive file against everything silver needs. One bad record
rejects the whole day or file: nothing goes to raw, the task fails after its retries and sends the
ntfy push. The log says what is wrong and where (rows count from 0), and what to do next.

- **PSE:** `check_ingest` stops that day's `transform`. Later runs refresh the data again, but the
  gap test in `gold` fails until the missing day is fetched with `make airflow-ingest-pse`.
- **IMGW archive:** the other months are still stored and `transform` keeps using the last good
  version. The daily run retries the file until IMGW corrects it, up to the end of January of the
  next year. A month whose file was never accepted has no weather.
- **Late corrections:** each PSE date is fetched once. A later PSE correction needs
  `make airflow-ingest-pse` with a `RUN_TIME` one day before that date for prices, or one day after
  it for generation. Scheduled silver runs start at the first day of the previous month for PSE, and
  at the first month the archive ingest requests for weather. Older data, once fetched, also
  needs `python -m energy_lakehouse.transform manual`, and prod always needs
  `make prod-transform` ([ADR 0013](docs/adr/0013-transform-trigger.md),
  [ADR 0025](docs/adr/0025-late-imgw-archive-corrections.md)).
- **Closing a year:** a closed year of the IMGW archive needs one last load and a check by hand the
  next February: [docs/imgw-year-end.md](docs/imgw-year-end.md). This is not planned for 2026.

Silver stays the second line of defence: it fails on an invalid value and quarantines an incomplete
PSE day, in case ingestion missed one
([ADR 0006](docs/adr/0006-imgw-archive-versions.md#amendments),
[ADR 0014](docs/adr/0014-silver-energy-price.md#amendments)).

## Known limitations and next steps

- Databricks Free Edition: serverless only, a daily compute quota (backfills run in batches),
  restricted outbound internet, and inactive accounts can be deleted, so raw is not a permanent
  archive ([ADR 0003](docs/adr/0003-storage.md), [standards](docs/standards.md#environment-constraints)).
  Dev raw is copied by hand to `~/backups/energy-lakehouse/`, outside the repository; the commands
  to copy and restore it are in [ADR 0003](docs/adr/0003-storage.md#amendments).
- Airflow runs only while the laptop is on. Catchup and backfill fill gaps in PSE data
  ([ADR 0009](docs/adr/0009-pse-backfill.md)), and the daily archive run fetches the IMGW files
  published in the meantime.
- Weather comes a month at a time, around the 5th working day of the next month. Just before that,
  the newest weather is about 5 to 6 weeks old, and the wind chart ends earlier than the others.
  Hourly readings from the IMGW API were collected on dev only from 2026-11-04 to 2026-12-29, with
  gaps, and then stopped ([ADR 0024](docs/adr/0024-stop-imgw-current-hour.md)).
- RCE is a stand-in: real dynamic tariffs follow the day-ahead prices of TGE (the Polish Power
  Exchange), and costs leave out seller margin and distribution fees
  ([ADR 0016](docs/adr/0016-gold-household-cost-and-windows.md)).
- Dev is refreshed only while Airflow runs on the laptop, so its data can be out of date. No
  bronze, silver or gold job ran while Airflow was off, from 2026-11-14 until its restart on
  2026-12-28.
- Prod has no schedule. Its deployed version, `v1.0.2`, is older than `main`. Its data was loaded
  once, on 2026-11-11, by `v1.0.1`, with a 7-day window through `make prod-ingest` and
  `make prod-transform`. `mart_weather_vs_generation` should be empty there, because that window has
  no weather ([ADR 0023](docs/adr/0023-prod-release.md#amendments)).
- Failed Databricks jobs send an email on dev and prod; no failure has triggered it yet, so its
  delivery is not verified. Failed Airflow tasks (dev only, because Airflow runs dev) send an ntfy
  push if `ENERGY_LAKEHOUSE_NTFY_TOPIC` is set in `.env`; delivery was verified with a test message
  ([ADR 0020](docs/adr/0020-alerts.md), F10).
- The bronze and silver jobs install the wheel with lower version bounds, not the versions in
  `uv.lock`. The jobs import none of the wheel's dependencies, but a broken release could stop a run
  before it reads data. To revisit when a run fails while installing, or when a job starts to use
  one of them ([ADR 0011](docs/adr/0011-databricks-job-deployment.md#amendments)).
- Bronze reads every stored IMGW archive version on every run: 15 versions took 76 s on 2026-12-29,
  against a 15-minute wait. To revisit when a run takes more than 10 minutes
  ([ADR 0025](docs/adr/0025-late-imgw-archive-corrections.md#amendments)).
- dbt replaces a gold table before its data tests run. If a test fails, the dashboard can show the
  faulty data, or a mix of new and old tables, until the cause is fixed and gold runs again. No data
  test failed in 13 completed runs on dev up to 2026-12-29. To revisit when the dashboard gets
  other viewers or a test other than the date gap test fails
  ([ADR 0015](docs/adr/0015-dbt-on-databricks.md#amendments)).
- If the project is resumed: run Airflow outside the laptop so prod can be scheduled daily.

## Data sources and terms

The code is under the [MIT License](LICENSE); the data are not.

- **PSE** (Polskie Sieci Elektroenergetyczne S.A.): RCE prices and generation from the reports API
  (`api.raporty.pse.pl`). PSE allows reuse "zarówno w celach komercyjnych, jak i niekomercyjnych",
  provided the source and the date of acquisition are given and processed information is marked
  as processed ([PSE, ponowne wykorzystanie informacji sektora publicznego](https://www.pse.pl/bip/ponowne-wykorzystanie-informacji-publicznej),
  checked 2026-11-11). Source: information obtained from PSE S.A. through the reports API of
  www.pse.pl, business dates from 2024-06-14, fetched since November 2026; the results and the
  screenshot in this README use data fetched no later than 2026-12-30. It has been processed in
  full or in part.
- **IMGW-PIB**: synoptic data from the public API and archive. Required attribution
  ([Regulamin udostępniania danych IMGW-PIB](https://danepubliczne.imgw.pl/regulations), § 5
  ust. 3), with the addition for processed data (§ 5 ust. 4): "Źródłem pochodzenia danych jest
  Instytut Meteorologii i Gospodarki Wodnej – Państwowy Instytut Badawczy. Dane Instytutu
  Meteorologii i Gospodarki Wodnej – Państwowego Instytutu Badawczego zostały przetworzone."
  We treat both the current-hour synop observations and the `terminowe/synop` archive as
  high-value datasets under Commission Implementing Regulation (EU)
  [2023/138](https://eur-lex.europa.eu/eli/reg_impl/2023/138/oj), whose meteorological
  categories include "Observations data measured by weather stations" and "Climate data:
  validated observations" ([data.europa.eu](https://data.europa.eu/en/hvd-dashboard)); IMGW
  terms § 5 ust. 1 allow high-value data "w każdym celu" with the attribution above. IMGW does
  not label its datasets as high-value on danepubliczne.imgw.pl, so this mapping is our inference
  from the Annex; the reasoning is in
  [tests/fixtures/README.md](tests/fixtures/README.md#terms-of-use).
- `tests/fixtures/` holds API responses and archive files saved byte for byte, each with its URL
  and fetch time ([tests/fixtures/README.md](tests/fixtures/README.md)). They remain PSE and
  IMGW-PIB data under the terms above.

## Repository layout

```text
airflow/      Dockerfile, DAGs that only compose CLI commands, DAG tests
src/energy_lakehouse/
  ingestion/  PSE and IMGW clients, data contracts, raw upload
  transform/  CLI that triggers and waits for Databricks jobs
  spark/      bronze and silver: pure DataFrame functions, I/O only in jobs/
dbt/          gold: staging, marts, seeds, singular and unit tests
dashboards/   AI/BI dashboard JSON and dataset SQL
resources/    bundle job and dashboard definitions (databricks.yml at the root)
infra/        Terraform for Databricks, bootstrap script for the state storage
tests/        pytest unit tests and real API fixtures
docs/         standards.md, yearly IMGW instructions and architecture decision records (adr/)
```

Issue and pull request numbers in the ADRs, code comments and commit titles, such as #51 or
(PR 134), refer to the earlier, private repository where the project was developed.
