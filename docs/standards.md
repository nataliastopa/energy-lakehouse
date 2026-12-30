# Project standards

These rules apply to every line in the repository. All repository content (code, comments, commits,
README, ADRs) is in English. The only exception is verbatim quotations, such as the IMGW attribution
required by its terms of use (see [tests/fixtures/README.md](../tests/fixtures/README.md)).

Every rule that can be checked automatically is checked automatically; the rest are listed under
Checked only in review. The [Enforcement](#enforcement) section lists which file enforces each rule
and which rules are checked only in review. The configuration files are the single source of truth;
this document points to them instead of repeating them.

Architecture decisions are recorded in [docs/adr/](adr/).

## File structure

Every file has one obvious place. If it is unclear where something belongs, the code is doing too
much at once: split it instead of creating a `utils/` directory.

Entries marked `(planned)` do not exist yet; everything inside a planned directory is planned too.
Every unmarked entry exists in the repository today.

```text
energy-lakehouse/
├── .github/
│   ├── workflows/
│   │   └── ci.yml                    # pull requests and pushes to main: lint, types, tests, pre-commit hooks, DAG tests
│   ├── ISSUE_TEMPLATE/task.md        # (planned)
│   └── pull_request_template.md      # (planned)
├── airflow/
│   ├── Dockerfile                    # apache/airflow image plus the package in a separate venv from uv.lock
│   ├── check_timezone.py             # build step: Europe/Warsaw offsets on both 2026 DST days
│   ├── create_databricks_profile.sh  # service principal secret into the profile file outside the repo
│   ├── dags/
│   │   ├── ingestion_defaults.py     # venv CLI path, default_args, failure log and ntfy alert (ADR 0020),
│   │   │                             # data_interval_end in UTC
│   │   ├── ingest_pse.py             # rce_pln and his_wlk_cal, 16:00 Europe/Warsaw, catchup from go-live
│   │   ├── ingest_imgw_archive.py    # archive, 16:00 Europe/Warsaw
│   │   ├── transform.py              # bronze-{env} per report, silver-{env} after rce_pln, after
│   │   │                             # his_wlk_cal and after synop_archive, then gold-{env}, in sequence,
│   │   │                             # 16:30 Europe/Warsaw, paused at creation
│   │   └── snapshot_reference.py     # (planned)
│   └── tests/                        # DAG tests (unittest) run by make airflow-test inside the image
│       └── test_dags.py              # DAGs load, tasks and order, schedules across DST, UTC commands, retries, failure alert
├── dashboards/                       # AI/BI dashboard on gold, deployed with the bundle (ADR 0017)
│   ├── README.md                     # layout spec, export and re-sync commands
│   ├── datasets/                     # one SQL file per dataset; tables without catalog or schema
│   └── energy_prices.lvdash.json     # exported with bundle generate dashboard; drift-tested
├── dbt/                              # gold, run by the gold-{env} job (ADR 0015)
│   ├── dbt_project.yml               # var environment selects {environment}_silver; no default
│   ├── packages.yml                  # dbt_utils, dbt_expectations, versions pinned
│   ├── package-lock.yml              # written by dbt deps, pins transitive packages
│   ├── profiles.yml                  # local runs only; env_var() only, no secrets
│   ├── models/
│   │   ├── staging/
│   │   │   ├── pse/                  # _pse__sources.yml, _pse__models.yml, stg_pse__*.sql
│   │   │   └── imgw/                 # _imgw__sources.yml, _imgw__models.yml, stg_imgw__*.sql
│   │   ├── intermediate/             # (planned) int_*.sql, _intermediate__models.yml
│   │   └── marts/                    # tables (ADR 0016)
│   │       ├── core/                 # fct_energy_price.sql, fct_grid_generation.sql,
│   │       │                         # _core__models.yml (with unit tests)
│   │       └── analytics/            # mart_cheapest_windows.sql, mart_shift_savings.sql,
│   │                                 # mart_price_vs_renewables.sql, mart_weather_vs_generation.sql,
│   │                                 # _analytics__models.yml (with unit tests)
│   ├── seeds/                        # tariffs.csv, appliances.csv, _seeds.yml; a source per value
│   ├── snapshots/                    # (planned) snap_imgw__station.sql
│   ├── macros/                       # to_warsaw_local.sql: session-independent _local (ADR 0019)
│   └── tests/                        # singular tests, e.g. assert_tariffs_cover_each_business_date.sql
├── docs/
│   ├── images/dashboard.png          # dashboard screenshot shown in the README
│   ├── standards.md                  # this document
│   ├── imgw-year-end.md              # yearly manual load and check of the closed IMGW year (ADR 0025)
│   ├── adr/                          # 0000-template.md, 0001-python-version.md, ...
│   └── postmortems/                  # (planned)
├── infra/
│   ├── bootstrap.sh                  # Terraform state storage in Azure; safe to re-run
│   └── databricks/                   # schemas, raw volumes, ingest and transform service principals and their grants:
│                                     # versions.tf, backend.tf, providers.tf, main.tf, variables.tf,
│                                     # outputs.tf, locals.tf, .terraform.lock.hcl,
│                                     # terraform.tfvars.example (copied to the gitignored terraform.tfvars)
├── resources/                        # bundle job definitions (YAML), ADR 0011
│   ├── bronze.yml                    # serverless wheel task bronze-{target}: raw runs of any report;
│   │                                 # CAN_MANAGE_RUN for the ingest service principal (ADR 0013)
│   ├── energy_prices.dashboard.yml   # dashboard, generated, then edited by hand (ADR 0017)
│   ├── gold.yml                      # dbt task gold-{target}: dbt deps, dbt build on the SQL
│   │                                 # warehouse; dbt-databricks pinned with the Makefile (ADR 0015);
│   │                                 # CAN_MANAGE_RUN for the ingest service principal (ADR 0013)
│   └── silver.yml                    # serverless wheel task silver-{target}: report (default rce-pln),
│                                     # business dates (ADR 0018), or synop and UTC days (ADR 0021);
│                                     # CAN_MANAGE_RUN for the ingest service principal (ADR 0013)
├── src/energy_lakehouse/
│   ├── __init__.py
│   ├── settings.py                   # pydantic-settings: all environment configuration
│   ├── raw_layout.py                 # raw volume names and path segments, shared by ingestion and Spark
│   ├── errors.py                     # project exception hierarchy
│   ├── log_config.py                 # (planned) logging setup (not logging.py, which shadows the stdlib)
│   ├── timeutils.py                  # UTC, settlement periods, 23- and 25-hour days
│   ├── ingestion/
│   │   ├── __main__.py               # CLI: python -m energy_lakehouse.ingestion <report> <date> | imgw | imgw-archive
│   │   │                             # | scheduled (<report> | imgw-archive) <run_time> | check-pse <run_time>
│   │   ├── http.py                   # shared client: timeout, retry, rate limit, body and headers
│   │   ├── models.py                 # SourceRow: strict base row model shared by all sources
│   │   ├── contract.py               # decode JSON, validate rows, warn about unknown fields
│   │   ├── storage.py                # upload to the raw volume (Databricks SDK), never overwrite
│   │   ├── pse/
│   │   │   ├── models.py             # Pydantic row models: used fields only, values as Decimal
│   │   │   ├── contract.py           # value envelope, nextLink, completeness check (ADR 0002)
│   │   │   ├── client.py             # fetch a business date, follow nextLink, keep raw bodies
│   │   │   ├── ingest.py             # fetch and validate one business date, then store its pages
│   │   │   ├── readiness.py          # fail unless raw holds the dates of a scheduled run (ADR 0013)
│   │   │   └── schedule.py           # business date of a scheduled run, per report (ADR 0007)
│   │   └── imgw/
│   │       ├── models.py             # synop row model: used fields only, strings to Decimal (ADR 0005)
│   │       ├── contract.py           # validate the array, one hour and unique stations (ADR 0005)
│   │       ├── client.py             # fetch the current hour of all stations, keep the raw body
│   │       ├── ingest.py             # fetch and validate the current hour, then store it
│   │       └── archive/
│   │           ├── catalog.py        # monthly and station-year files, their names and URLs (ADR 0006)
│   │           ├── contract.py       # last-modified, content-length, zip, encoding, columns, identity, values
│   │           ├── client.py         # fetch one archive file, keep the raw body and its version
│   │           ├── ingest.py         # fetch and validate one file, store it unless the version exists;
│   │           │                     # a scheduled run over every expected month
│   │           └── schedule.py       # monthly files expected at a run time, tolerated 404s (ADR 0007)
│   ├── transform/
│   │   ├── __main__.py               # CLI: python -m energy_lakehouse.transform scheduled <source> <report> <run_time>
│   │   │                             # | manual <source> <report> [--from-date --to-date]; [--layer bronze|silver|gold]
│   │   ├── schedule.py               # date range of a scheduled run: PSE from the previous month (ADR 0013),
│   │   │                             # silver synop from the first month the archive ingest requests
│   │   │                             # (ADR 0025), bronze synop 7-day lookback (ADR 0012); the reports
│   │   │                             # the silver and gold jobs accept
│   │   └── trigger.py                # run bronze-{env}, silver-{env} (with the report) or gold-{env} by name
│   │                                 # with the SDK, wait, cancel on timeout
│   └── spark/
│       ├── schemas.py                # StructType for every table and parsed source page
│       ├── bronze.py                 # (file_path, body) to bronze rows; key parsed from the path
│       ├── quarantine.py             # (planned)
│       ├── silver/
│       │   ├── pse_days.py           # PSE pages: parsing, latest run per date, completeness (ADR 0018)
│       │   ├── energy_price.py       # rce-pln pages into energy_price (ADR 0014)
│       │   ├── grid_generation.py    # his-wlk-cal pages into grid_generation (ADR 0018)
│       │   └── weather.py            # synop pages and archive CSV into weather_hourly (ADR 0021)
│       └── jobs/                     # the only place with Spark I/O (ADR 0012)
│           ├── raw_runs.py           # complete runs: PSE dates, synop UTC days, archive versions
│           ├── archive_zip.py        # archive run: CSV members decoded from cp1250 on the driver
│           ├── bronze_job.py         # CLI: raw runs into {env}_bronze, MERGE insert only
│           └── silver_job.py         # CLI: bronze rce-pln, his-wlk-cal or IMGW synop into {env}_silver,
│                                     # MERGE
├── tests/
│   ├── conftest.py                   # local Spark session bound to 127.0.0.1 (ADR 0010)
│   ├── fixtures/                     # pse/, imgw/, README.md (source and fetch time of each file)
│   ├── unit/                         # mirroring src/: ingestion/, spark/, transform/
│   └── integration/                  # (planned) @pytest.mark.integration, run separately
├── .dockerignore                     # allowlist of what airflow/Dockerfile copies
├── .env.example                      # settings.py variables and the names of the compose secrets, no values
├── .gitignore
├── .pre-commit-config.yaml
├── .python-version
├── .sqlfluff                         # Databricks dialect, jinja templater with dbt builtins
├── databricks.yml                    # bundle, dev and prod targets, ADR 0011 and ADR 0023
├── docker-compose.yml                # local Airflow, LocalExecutor (ADR 0007)
├── Makefile
├── pyproject.toml
├── uv.lock                           # committed, for a reproducible environment
└── README.md                         # result, architecture (Mermaid), how to run
```

### Data layout in Databricks

Defined in [infra/databricks/locals.tf](../infra/databricks/locals.tf) and
[infra/databricks/main.tf](../infra/databricks/main.tf):

- Free Edition has a single catalog, `workspace`, so environments are separated by schema prefix:
  `{env}_{layer}` for `dev` and `prod` and the layers `raw`, `bronze`, `silver` and `gold`.
- Raw files live in the managed volume `landing` in each `{env}_raw` schema. They are uploaded with
  the Databricks SDK by `ingestion/storage.py`, from Airflow or the ingestion CLI; Databricks never
  reads Azure storage ([ADR 0003](adr/0003-storage.md)).
- Raw path layout, one directory per run:

  ```text
  /Volumes/workspace/{env}_raw/landing/{source}/{report}/{partition}/run_id={uuid}/
  ├── page-1.json    # response bodies exactly as received, numbered from 1 in fetch order
  ├── page-2.json
  └── _SUCCESS       # empty, written after all pages
  ```

  - `{partition}` is `business_date=YYYY-MM-DD` for PSE and `measured_at=YYYY-MM-DDTHH` (UTC) for
    IMGW `synop`. The IMGW hour is taken from the validated response, never from the clock
    ([ADR 0005](adr/0005-imgw-current-hour-contract.md)).
  - `run_id` is a new UUID for every run, so a re-run for the same partition writes a new
    directory next to the old one instead of replacing it.
  - IMGW `synop` stores an hour at most once: a run whose validated hour already has a complete
    run (one that has `_SUCCESS`) stores nothing and exits 0
    ([ADR 0008](adr/0008-imgw-skip-stored-hour.md)). PSE partitions are always stored again.
  - Pages are uploaded only after every page has passed the data contract and the source's
    completeness or consistency check; a run that fails those checks stores nothing.
  - `_SUCCESS` marks a complete run. A run that fails during upload keeps the pages it already
    wrote, which cannot be deleted (invariant 1), and has no marker. Bronze reads only run
    directories that contain `_SUCCESS`.
  - Every upload passes `overwrite=False`; the SDK overwrites when the argument is omitted. An
    existing path fails the run with `RawFileExistsError`.
- IMGW archive files replace earlier versions under the same URL, so their partition names the
  version ([ADR 0006](adr/0006-imgw-archive-versions.md)):

  ```text
  /Volumes/workspace/{env}_raw/landing/imgw/synop_archive/file={stem}/last_modified={YYYYMMDDTHHMMSSZ}/sha256={hex}/run_id={uuid}/
  ├── {stem}.zip     # the archive file exactly as received, under its IMGW name
  └── _SUCCESS
  ```

  - `{stem}` is the IMGW file name without `.zip` (`2026_02_s`, `2025_295_s`).
    `last_modified` is the response header in UTC; `sha256` is the hash of the stored body.
  - A run that finds a version with a complete run (one that has `_SUCCESS`) stores nothing, so a
    re-run without an IMGW change leaves the volume as it was.
- `settings.py` reads `ENERGY_LAKEHOUSE_ENVIRONMENT` (`dev` or `prod`) and
  `ENERGY_LAKEHOUSE_DATABRICKS_PROFILE` (a profile in `~/.databrickscfg` on the host, or in the
  file `DATABRICKS_CONFIG_FILE` points to inside the Airflow scheduler). Both are required; see
  `.env.example`.

### Directory boundaries

| Directory | Allowed | Not allowed |
| --- | --- | --- |
| `src/energy_lakehouse/` | All project logic | Importing `airflow`: the package must work without Airflow |
| `airflow/dags/` | Composing tasks and schedules | Business logic; module-level I/O (it runs on every DAG parse) |
| `src/.../spark/silver/` | Pure `DataFrame -> DataFrame` functions | Reading or writing tables |
| `src/.../spark/jobs/` | Reading, calling transformations, writing | Transformation logic |
| `dbt/models/staging/` | Rename, cast, 1:1 with the source | Joins and business logic |
| `dbt/models/marts/` | Joins, metrics, business logic | Referencing sources directly, bypassing staging |
| `tests/fixtures/` | Real, saved API responses | Data written by hand or generated |
| `infra/` | Terraform and the one bootstrap script | Resources created by ad hoc CLI commands |

There are no notebooks in the repository. Experiments happen in Databricks, and their conclusions go
into code or an ADR.

## Coding conventions

Consistency matters more than personal preference: if a convention is written here, follow it even
when you know a nicer way. Changing a convention means one pull request that changes this document
and all affected code together.

### Naming

| Element | Convention | Example |
| --- | --- | --- |
| Python module, function, variable | `snake_case`; functions start with a verb | `fetch_rce_prices`, `build_raw_path` |
| Class, Pydantic model | `PascalCase`, a noun | `RcePriceRecord`, `PseClient` |
| Constant | `UPPER_SNAKE_CASE` | `MAX_QUARANTINE_RATIO` |
| Table column | `snake_case`, unit in the name | `price_pln_per_mwh`, `pv_generation_mw` |
| Time column | Timezone suffix | `period_start_utc`, `observed_at_local` |
| Boolean column | `is_` / `has_` prefix | `is_current`, `has_negative_price` |
| Databricks schema | `{env}_{layer}` | `dev_raw`, `prod_silver` |
| dbt staging model | `stg_<source>__<entity>` | `stg_pse__energy_price` |
| DAG | `dag_id` equals the file name | `ingest_pse` |
| Terraform resource | `snake_case`, without repeating the type | `databricks_volume.landing`, not `.landing_volume` |

### Python

- Python 3.12 ([ADR 0001](adr/0001-python-version.md)); dependencies managed with `uv` only.
  `src/` layout, absolute imports (`from energy_lakehouse.ingestion.pse import client`).
- Type hints on every signature; `Any` is not allowed in `src/`. System boundaries (API responses,
  configuration) always go through Pydantic models; inside, use `dataclass(frozen=True)`.
- Time only as timezone-aware `datetime` (`zoneinfo`). The linter blocks naive datetimes and
  `datetime.now()` without a timezone.
- Monetary, power and weather measurement values are `Decimal`, not `float`
  ([ADR 0002](adr/0002-pse-time-paging-and-contract.md), [ADR 0005](adr/0005-imgw-current-hour-contract.md)).
- Errors: a project hierarchy in `errors.py` under `EnergyLakehouseError` (`SourceSchemaError`,
  `SourceIncompleteError`, ...). No bare `except:` and no `except Exception: pass`. Catch only what
  you can handle.
- I/O at the edges, logic in pure functions. A function that needs mocks in three places to be
  tested has the wrong shape.
- HTTP goes through the one client in `ingestion/http.py`: always a `timeout`; retries with
  `tenacity` only for network errors and 5xx responses.
- Logging through `logging` with the fields `run_id`, `source` and `partition`. Never `print`,
  never secrets in logs.
- A docstring only where it explains *why* or the function's contract. A comment that describes
  *what* obvious code does is deleted.

### PySpark

- Always `from pyspark.sql import functions as F` and `types as T`.
- Always read with an explicit schema from `schemas.py`. `inferSchema` is not allowed.
- A transformation is a function such as `def clean_energy_price(df: DataFrame) -> DataFrame`, with no
  side effects and no `SparkSession` inside.
- Built-in Spark functions instead of Python UDFs. `collect()` and `toPandas()` only in tests.
- Writes use `MERGE` on the business key; `overwrite` mode on silver tables is not allowed.
- Tests: `pyspark.testing.assertDataFrameEqual` on a few hand-built rows, including an edge case.

### SQL and dbt

- Lowercase keywords, 4-space indentation, trailing commas. `sqlfluff` checks this, not the
  reviewer.
- Model layout: import CTEs at the top (`with source as (select * from {{ ref(...) }})`), then logic
  CTEs, and finally `select * from final`.
- Explicit column lists in staging models and in the `final` CTE. `select *` only in import CTEs.
- Only `ref()` and `source()`; a hard-coded table name is a bug.
- Every model has a description and column descriptions in `_*__models.yml`. Every model's primary
  key has `unique` and `not_null` tests.
- One model per file; the file name equals the model name.

### Terraform

- Every module has `versions.tf`, `backend.tf`, `providers.tf`, `main.tf`, `variables.tf`,
  `outputs.tf` and `locals.tf`.
- Every variable has a `type` and a `description`, plus `validation` where the value has rules.
- Terraform and provider versions are pinned to exact versions in `versions.tf`, and
  `.terraform.lock.hcl` is committed.
- Values that differ per environment or are used in more than one place live in `locals`.
  `backend.tf` holds literals because Terraform backends cannot use variables or locals.
- Every Databricks object that supports a `comment` has one. The Azure resources created by `infra/bootstrap.sh` carry
  the tags `project` and `env`.
- `terraform plan` and `terraform apply` run only locally after `az login`
  ([ADR 0004](adr/0004-terraform-state-and-ci.md)).

### Airflow

- TaskFlow API (`@dag`, `@task`). The package lives in its own venv, not in Airflow's environment,
  so a DAG cannot import it ([ADR 0007](adr/0007-airflow-runtime.md)). Each task runs one command
  of the package CLI (`python -m energy_lakehouse.ingestion ...` or
  `python -m energy_lakehouse.transform ...`) with the venv's interpreter, and fails when the
  command exits non-zero.
- A scheduled task passes `data_interval_end` as an extended ISO 8601 UTC string
  (`2026-11-06T15:00:00Z`) to a `scheduled` command and nothing else. Business dates, the
  archive files to request and which 404s are tolerated are derived from it in the package, never
  in the DAG: `CronTriggerTimetable` intervals have zero length, so the interval itself names no
  business day.
- XCom carries only small values between tasks (a path, a record count), never data.
- The time window always comes from `data_interval_start` / `data_interval_end`.
- `default_args` set `retries`, `retry_exponential_backoff` and `on_failure_callback`;
  `max_active_runs=1` for `transform`.

### Git

- Commits follow Conventional Commits, in English, imperative mood, at most 72 characters
  (`feat(ingestion): add PSE rce-pln client`).
- One commit is one logical change. "Fix stuff", "update" and "wip" do not reach `main`: pull
  requests are squash-merged with a proper title.
- GitHub Actions are pinned to a full commit SHA, with the version in a trailing comment.

## Rules and constraints

Invariants are rules whose violation is a defect in the project, not a matter of style. Any
exception needs an ADR with its reasoning before the code is written.

### Architecture invariants

1. **Raw is immutable.** Files in the raw volume are only ever added; nothing overwrites or deletes
   them.
2. **Every run is idempotent.** Two runs for the same `logical_date` over the same raw files produce
   identical bronze and silver tables. The proof is a repeated run on dev, compared row by row
   ([ADR 0010](adr/0010-spark-runtime-and-local-tests.md#amendments)), not an automated test. A
   change to a MERGE, its keys or run selection needs this check again.
3. **Time in silver and gold is UTC.** Local time appears only in columns with the `_local` suffix.
4. **Layers do not skip.** Gold reads only from silver (through staging); silver reads only from
   bronze.
5. **Databricks does not call external APIs.** Data is fetched only in Airflow. Databricks also never
   reads Azure storage ([ADR 0003](adr/0003-storage.md)).
6. **One source of truth for configuration.** Environment-dependent values live only in
   `settings.py` (from environment variables); reference data lives only in `dbt/seeds/`.

### Deployment

- Infrastructure: `make tf-init`, `make tf-plan` and `make tf-apply`, run locally only. CI has no
  deploy workflow and holds no Azure or Databricks credentials
  ([ADR 0004](adr/0004-terraform-state-and-ci.md)).
- Databricks jobs: a bundle with the project wheel, deployed locally with
  `databricks bundle deploy -t {env}`; Terraform keeps schemas, volumes, service principals and
  grants ([ADR 0011](adr/0011-databricks-job-deployment.md)).
- dbt: the bundle job `gold-{env}`, a `dbt_task` on serverless with SQL on the warehouse,
  deployed with the same `bundle deploy` ([ADR 0015](adr/0015-dbt-on-databricks.md)).
- Dashboard: built in the AI/BI editor, exported with `bundle generate dashboard --bind` and
  deployed with the same `bundle deploy`; displayed names and texts are edited in the exported
  JSON ([ADR 0017](adr/0017-dashboard-in-bundle.md)), to dev only
  ([ADR 0023](adr/0023-prod-release.md), amendment 2026-11-11).
- Release: a clean `main` commit tagged `vX.Y.Z`, deployed to dev and checked there first, then to
  prod from the same commit; prod runs are started by hand ([ADR 0023](adr/0023-prod-release.md)).

### Dependencies

- Allowed Python libraries: `requests`, `tenacity`, `pydantic`, `pydantic-settings`, `pyspark`,
  `databricks-sdk`. Development: `pytest`, `pytest-cov`, `pytest-socket`, `ruff`, `mypy`,
  `pre-commit`, `types-requests` (type stubs that `mypy --strict` needs for `requests`). dbt:
  `dbt-databricks`, `sqlfluff`. Airflow is installed only in the Docker image, where the package
  has its own virtual environment built from `uv.lock` and never shares Airflow's
  ([ADR 0007](adr/0007-airflow-runtime.md)).
- Azure SDK libraries, including Azure storage clients, are not allowed. Raw goes only to the
  Unity Catalog volume, and Azure holds only the Terraform state ([ADR 0003](adr/0003-storage.md)).
- A new library requires an ADR that answers what problem it solves and why the existing
  dependencies are not enough.
- Everything is pinned: `uv.lock`, `dbt/packages.yml`, `.terraform.lock.hcl`, and the hook revisions
  in `.pre-commit-config.yaml`. The exception is the wheel's dependencies in the bronze and silver
  jobs ([ADR 0011](adr/0011-databricks-job-deployment.md#amendments)). A new dependency is added in the pull request that first uses it.
  Version updates of existing dependencies go in their own pull request, never alongside other
  changes.
- Library versions must match the Databricks serverless runtime. The Python version is recorded in
  [ADR 0001](adr/0001-python-version.md); the PySpark version is checked in the Databricks
  documentation and recorded in an ADR before PySpark is added
  ([ADR 0010](adr/0010-spark-runtime-and-local-tests.md)).

### Data

- Every business constant (quarantine threshold, tariff rate, standard) has a source: a link in the
  seed, in an ADR or in a comment next to the constant.
- Negative prices are valid. Every quality rule must follow from domain knowledge, not intuition.
- No personal data. Consumption profiles are synthetic and documented as such in the README.
- API responses in `tests/fixtures/` are real and have a recorded fetch time
  ([tests/fixtures/README.md](../tests/fixtures/README.md)).

### Security

- No secrets in the repository or its Git history. `gitleaks` scans staged changes in pre-commit and
  the full history in CI.
- Least privilege for the Terraform state: access is through Entra ID only, shared-key access on the
  storage account is disabled, and the signed-in user holds Storage Blob Data Contributor scoped to
  that account alone ([ADR 0004](adr/0004-terraform-state-and-ci.md)).
- Terraform authenticates to Databricks with a CLI profile in `~/.databrickscfg`, outside the
  repository.
- Airflow authenticates to Databricks as the service principal `energy-lakehouse-{env}-ingest`
  with OAuth M2M ([ADR 0007](adr/0007-airflow-runtime.md)). `make airflow-profile` creates its
  secret and writes it to `~/.config/energy-lakehouse/airflow.databrickscfg` (file mode 600,
  directory mode 700, excluded from Time Machine), without printing it. Only `airflow-scheduler`
  mounts the file, read-only; no `DATABRICKS_*` credential variable is set in any container.
- Manual prod runs authenticate as `energy-lakehouse-prod-ingest`.
  `make airflow-profile PROFILE_ENV=prod` writes its secret, the same way, to
  `~/.config/energy-lakehouse/prod.databrickscfg`, which no container mounts; the `prod-*` make
  targets point `DATABRICKS_CONFIG_FILE` at it for their own commands only
  ([ADR 0023](adr/0023-prod-release.md), amendment 2026-11-11).
- Service principal secrets live 90 days. To renew, delete the old secret, remove the file and run
  `make airflow-profile` (with `PROFILE_ENV=prod` for prod) again; the script never overwrites an
  existing file.
- Airflow's own secrets (Fernet key, JWT secret, UI and Postgres passwords) live in the gitignored
  `.env`, which Compose uses only for interpolation; none has a default in `docker-compose.yml`.
- The ntfy topic for failure alerts (`ENERGY_LAKEHOUSE_NTFY_TOPIC`, `airflow-scheduler` only) is
  the only access control on the alert stream: a long random name, kept in `.env`, never in the
  repository. It is low-sensitivity, because alerts carry only run identity and a log link
  ([ADR 0020](adr/0020-alerts.md)).
- CI holds no cloud credentials, runs with a read-only `GITHUB_TOKEN` and does not persist checkout
  credentials.
- If a secret leaks: revoke it first, then clean up the history.

### Environment constraints

Quotations below were checked on 2026-11-04.

- **Databricks Free Edition offers only serverless compute.** "Free Edition users only have access
  to serverless compute resources. Custom compute configurations are not supported." Consequence:
  no own clusters and no custom Spark configuration.
- **Free Edition compute is subject to a fair-usage quota.** "If you exceed your quota, your
  workspace's compute resources will be shut down and unavailable for the rest of the day (and in
  extreme cases, the rest of the month)." Consequence: backfills run in batches.
- **Free Edition does not support Scala or R.** "R and Scala" are listed under "The following
  features are not supported in Databricks Free Edition". Consequence: all Spark code is Python.
- **Free Edition restricts outbound internet access.** "Additionally, outbound internet access is
  restricted to a limited set of trusted domains." Consequence: invariant 5.
- **Free Edition accounts can be deleted when inactive**, so raw is not a permanent archive
  ([ADR 0003](adr/0003-storage.md)).
- **Airflow runs only while the laptop is on.** Consequence: missed PSE business dates are filled by
  catchup and backfill ([ADR 0009](adr/0009-pse-backfill.md)). The daily IMGW archive run fetches
  what was published in the meantime ([ADR 0006](adr/0006-imgw-archive-versions.md)). IMGW
  current-hour readings, which cannot be fetched later, are not collected ([ADR
  0024](adr/0024-stop-imgw-current-hour.md)).
- **Azure for Students has a limited credit.** "Free (no credit card required) with a $100 credit,
  which can be used within 12 months on most Azure products." Consequence: Azure holds only the
  Terraform state ([ADR 0003](adr/0003-storage.md)); no VMs and no Azure
  Databricks.

Sources: https://docs.databricks.com/aws/en/getting-started/free-edition-limitations,
https://azure.microsoft.com/en-us/free/students

### Scope

- No features beyond the MVP until the MVP is complete.
- No tool that does not solve a concrete problem in this project.
- `TODO` in code only with an issue number: `# TODO(#42): handle 25-hour day in rollup`.

## Enforcement

Each file below is the source of truth for what it checks. This section says what each one enforces;
read the file for the exact settings.

### [pyproject.toml](../pyproject.toml)

- **ruff** (lint and format): rule families include pycodestyle, pyflakes, import sorting, naming
  (`N`), naive datetimes (`DTZ`), `print` (`T20`), blind `except` (`BLE`), commented-out code
  (`ERA`), security checks (`S`, including `try`/`except`/`pass`), missing annotations and `Any` in
  signatures (`ANN`), banned relative imports (`TID`), complexity (`C90`) and pylint (`PL`). Tests
  have a few relaxed rules, listed under `per-file-ignores`.
- **mypy**: strict mode over `src/`, `tests/` and `airflow/check_timezone.py`, with the
  `pydantic.mypy` plugin so `BaseSettings` subclasses type-check. Test functions need no annotations.
  DAG files and DAG tests are not type-checked: Airflow is not in the project environment, and its
  own type definitions reject valid DAG code, such as `skip_on_exit_code=None`. The DAG tests cover
  them instead.
- **pytest**: unknown markers fail the run; tests marked `integration` are deselected by default;
  network access is blocked except to localhost (`pytest-socket`); coverage below the configured
  threshold fails the run.
- `requires-python` pins the Python minor version from [ADR 0001](adr/0001-python-version.md).

### [.pre-commit-config.yaml](../.pre-commit-config.yaml)

Runs on every commit after `uv run pre-commit install`, and on all files in CI.

- File hygiene: trailing whitespace, final newline, valid YAML, merge-conflict markers and large
  files. The raw fixture directories are excluded from the whitespace and newline fixers so that API
  responses stay byte-for-byte.
- `gitleaks`: secrets in staged changes. `gitleaks-history` scans the full history; it is in the
  `manual` stage, so commits skip it and CI runs it as a separate step.
- `terraform_fmt` and `terraform_validate`: formatting and validity of `infra/`. Validation
  initializes without a backend and with a read-only lock file, so it needs no credentials and fails
  if `.terraform.lock.hcl` is out of date.
- `sqlfluff-lint` on `dbt/models/`, with the dialect and style rules in `.sqlfluff`: lowercase
  keywords, identifiers, functions, literals and types, 4-space indentation, trailing commas.
- `ruff check`, `ruff format` and `mypy`, using the settings in `pyproject.toml`.

### [Makefile](../Makefile)

- `make lint`: ruff check, ruff format check and mypy.
- `make test`: pytest with the options from `pyproject.toml`.
- `make dbt-parse`: `dbt deps` and `dbt parse` through `uvx` with the pinned `dbt-databricks`,
  without a connection ([ADR 0015](adr/0015-dbt-on-databricks.md)).
- `make tf-init`, `make tf-plan`, `make tf-apply`: the only way to plan and apply infrastructure,
  locally after `az login`. `tf-init` refuses to change the lock file.
- `make airflow-build`, `make airflow-up`, `make airflow-down`: build, start and stop the local
  Airflow; `airflow-down` keeps the metadata database volume. `make airflow-profile` writes the
  Databricks profile file for the scheduler; `PROFILE_ENV=prod` writes the prod profile file for
  the `prod-*` targets instead. `make airflow-test` runs the DAG tests with unittest
  in the `airflow-dag-processor` image, which mounts no Databricks credentials; host pytest does
  not collect them, and CI runs them in the job `airflow`.
- `make airflow-backfill-pse FROM=YYYY-MM-DD TO=YYYY-MM-DD`: an Airflow backfill of `ingest_pse`
  in the running scheduler, one run at a time, rerunning failed runs; `TO` is the day after the
  last run date ([ADR 0009](adr/0009-pse-backfill.md)). `make airflow-backfill-pse-dry-run` with
  the same arguments only lists the runs.
  Both only for dates on or after the `ingest_pse` `start_date`.
- `make airflow-ingest-pse RUN_TIME=2026-11-08T15:00:00Z`: `scheduled rce-pln` and then
  `scheduled his-wlk-cal` of the package CLI in the running scheduler, for a run time before the
  `ingest_pse` `start_date`; stops at the first failure
  ([ADR 0009 amendment](adr/0009-pse-backfill.md#amendments)).
- `make prod-ingest RUN_TIME=2026-11-11T15:00:00Z`: the scheduled PSE and IMGW archive ingestion
  for prod, on the host with the project venv. `make prod-transform RUN_TIME=...`: bronze, silver
  and gold for prod, in the order of the `transform` DAG, without `check_ingest`.
  `make prod-run RUN_TIME=...`: `prod-ingest`, then `prod-transform`. Each needs `RUN_TIME` and the
  prod profile file and stops at the first failure ([ADR 0023](adr/0023-prod-release.md),
  amendment 2026-11-11).

### [.github/workflows/ci.yml](../.github/workflows/ci.yml)

The job `checks` runs on every pull request and on every push to `main`:

1. `uv sync --locked`, which fails if `uv.lock` does not match `pyproject.toml`.
2. `make lint`.
3. `make test`.
4. `make dbt-parse`, with the placeholder connection values from the `Makefile`; it downloads
   the dbt packages from dbt Hub.
5. All commit-stage pre-commit hooks on all files, with Terraform pinned to the same version as
   `versions.tf` (kept in sync by hand) and no Azure login.
6. The `gitleaks-history` hook on the full Git history, which the checkout fetches with
   `fetch-depth: 0`.

The job `airflow` runs in parallel on the same events
([ADR 0004 amendment](adr/0004-terraform-state-and-ci.md#amendments)):

1. `make airflow-build`.
2. `make airflow-test`.

Compose gets placeholder values from the workflow, not secrets.

### Repository ruleset on `main`

Configured in the GitHub repository settings (Rules); check it with
`gh api repos/nataliastopa/energy-lakehouse/rules/branches/main`.

- Changes reach `main` only through a pull request; no approving review is required.
- The status checks `checks` and `airflow` (the CI jobs above) must pass before merging.
- Squash is the only allowed merge method.
- Force pushes and branch deletion are blocked.

### Checked only in review

These rules have no automated check; the reviewer is responsible for them:

- Directory boundaries and architecture invariants, including idempotency (invariant 2).
- PySpark, dbt and Airflow conventions until their tooling exists.
- Naming rules for columns, dbt models and Terraform resources.
- The dependency allowlist and the ADR requirement for new libraries.
- Commit message format: only the squash-merge title reaches `main`, and nothing checks its format.
- Sources for business constants and the provenance of fixtures.
- `TODO` comments having an issue number.
