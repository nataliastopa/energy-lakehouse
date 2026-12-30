# 0023. Prod release

## Status

Accepted (amended 2026-12-30). ADR 0025 replaces the start of the silver weather range (B5).

Identifiers redacted before publication (2026-11-11).

## Date

2026-11-11

## Context

Issue #101. Every job, table and dashboard runs on dev only. Terraform already creates the prod
schemas (`prod_raw`, `prod_bronze`, `prod_silver`, `prod_gold`) and the prod landing volume, but
no prod identities, and the bundle has no prod target. Before anything reaches prod, it must be
decided what a release is, in what order it is deployed, and how prod gets its first data.

### Facts

- F1. CI holds no Azure or Databricks credentials. `terraform plan` and `apply` and every bundle
  command that needs credentials run only locally ([ADR 0004](0004-terraform-state-and-ci.md),
  [ADR 0011](0011-databricks-job-deployment.md)).
- F2. One Terraform state key holds dev and prod, so an apply covers both environments
  ([ADR 0004](0004-terraform-state-and-ci.md), Consequences).
- F3. Airflow runs locally, only while the laptop is on, and writes to dev
  ([ADR 0007](0007-airflow-runtime.md), Consequences).
- F4. Free Edition compute has a fair-usage quota, and dev and prod share one workspace and so
  one quota (standards, Environment constraints).
- F5. Raw is append-only and data is fetched only from the APIs, outside Databricks (invariants 1
  and 5).
- F6. The dev transform principal needs `roles/servicePrincipal.user` for the deployer on its
  rule set, or the job deploy fails with 403 ([ADR 0011](0011-databricks-job-deployment.md),
  A1, A2).

## Decision

### 1. Prod identities

Terraform creates `energy-lakehouse-prod-ingest` and `energy-lakehouse-prod-transform` in
`infra/databricks/`, the same way as the dev principals: the same entitlements (ingest
`workspace_consume`; transform `workspace_access` and `databricks_sql_access`),
`prevent_destroy`, the same Unity Catalog grants on the `prod_*` schemas and the prod landing
volume, and the same transform rule set for the deployer (F6). The resources iterate over
`local.environments`, so dev addresses do not change. The admin gets no `SELECT` on prod
([ADR 0011](0011-databricks-job-deployment.md), A6).

### 2. What a release is

A release is a clean `main` commit with an annotated tag `vX.Y.Z`. Only a tagged commit is
deployed to prod.

### 3. Order

1. Deploy the tagged commit to dev (`make tf-apply`, `databricks bundle deploy -t dev`) and run
   the dev checks.
2. Only after the dev checks pass, deploy the same commit to prod
   (`databricks bundle deploy -t prod`).

All deploys are local and manual (F1). Infrastructure for both environments is applied with the
one `make tf-apply` (F2).

### 4. Runs on prod

Airflow stays on dev (F3). Prod runs are started by hand through the package CLI
(`python -m energy_lakehouse.ingestion` and `python -m energy_lakehouse.transform`) with
`ENERGY_LAKEHOUSE_ENVIRONMENT=prod` and a prod ingest profile.

### 5. First prod data

Prod starts with a 7-day window fetched from the APIs, not a full backfill, because prod shares
the Free Edition quota with dev (F4).

### Alternatives rejected

- Deploying from CI: CI holds no credentials by design (F1).
- A second Airflow stack for prod: a second scheduler, database and profile on the same laptop,
  which still runs only while the laptop is on (F3).
- Copying dev raw to prod: prod data comes only from the APIs (F5).

## Consequences

- The prod principals exist after the next `make tf-apply`; the plan adds them and changes
  nothing on dev.
- Not part of this change, each in a later issue: the bundle `prod` target, which needs the prod
  transform principal's application id (Terraform output
  `transform_service_principal_application_ids["prod"]`), and the prod ingest secret and profile.
  `airflow/create_databricks_profile.sh` writes only the dev profile.
- The admin cannot query prod tables directly; prod results are checked through the job run
  results.
- Prod data is only as fresh as the last manual run.

## Amendments

### 2026-11-11: bundle prod target (#103)

- A1. `databricks.yml` gets the target `prod` with `mode: production`. `run_as` and the variable
  `transform_service_principal` are `<id>` (Terraform output
  `transform_service_principal_application_ids["prod"]`); `ingest_service_principal` is
  `<id>` (`energy-lakehouse-prod-ingest`); `sql_warehouse_id` is
  the same warehouse as dev (ADR 0015, F11); `alert_email` is `${workspace.current_user.userName}`
  (ADR 0020). The target-level permissions are the same as on dev: `CAN_MANAGE` for the deployer
  and `CAN_VIEW` for the transform principal (ADR 0011, A4). Jobs `bronze-prod`, `silver-prod` and
  `gold-prod` come from the unchanged job files, with `CAN_MANAGE_RUN` for the prod ingest
  principal.
- A2. What `mode: production` checks in CLI v1.23.0
  (`bundle/config/mutator/resourcemutator/validate_target_mode.go`): without an explicit
  `workspace.root_path` it is an error, or only a recommendation when every job has `run_as`. The
  target sets `root_path` to `/Workspace/Users/${workspace.current_user.userName}/.bundle/${bundle.name}/${bundle.target}`,
  the default path and the one the CLI suggests, so nothing moves. Production mode changes no
  resource settings (`apply_target_mode.go` acts only on development mode); no presets are set.
  The docs also recommend service principals for production, which `run_as` provides.
  Source: https://docs.databricks.com/aws/en/dev-tools/bundles/deployment-modes
- A3. `git.branch: main` on the target: deploy fails on any other branch unless `--force`
  (`bundle/config/mutator/validate_git_details.go`, run from `bundle/phases/plan.go`, not from
  `validate`). A checked-out release tag is a detached HEAD, for which the CLI reads no branch
  (`libs/git/repository.go`, `CurrentBranch`), and the check is skipped, so deploying a tag
  (decision 2) works. Not verified by a deploy.
- A4. The dashboard `energy_prices` stays on dev. The admin, its only viewer, has no `SELECT` on
  prod (decision 1, ADR 0011 A6), so a prod copy with `embed_credentials: false` (ADR 0017) would
  show no data. `resources/energy_prices.dashboard.yml` defines it under `targets.dev.resources`
  instead of the top-level `resources`. A target's `resources` hold "the resource definitions for
  the target" (https://docs.databricks.com/aws/en/dev-tools/bundles/reference), and an included
  file may carry a `targets` block (CLI v1.23.0 acceptance test
  https://github.com/databricks/cli/tree/v1.23.0/acceptance/bundle/includes/plan_multifile).
  A prod dashboard needs prod grants for its viewer or another `embed_credentials` decision.
- A5. Checks, CLI v1.23.0, profile `energy-lakehouse`: `bundle validate -t dev -o json` gives the
  same JSON before and after the change. `bundle plan -t dev`: 0 to add, 0 to change, 0 to
  delete, 8 unchanged. `bundle validate -t prod -o json`: the three jobs with `run_as` set to the
  prod transform principal, no dashboard. `bundle generate dashboard --resource energy_prices
  --force -t dev` still finds the dashboard under the dev target, and the re-exported JSON has no
  diff. No prod deploy has run yet.

### 2026-11-11: first prod run (#105)

- B1. Prod profile: `make airflow-profile PROFILE_ENV=prod` runs
  `airflow/create_databricks_profile.sh prod`, which creates a 90-day secret for
  `energy-lakehouse-prod-ingest` (Terraform output `ingest_service_principal_application_ids["prod"]`)
  and writes profile `energy-lakehouse-prod-ingest` to
  `~/.config/energy-lakehouse/prod.databrickscfg`, mode 600, in the same mode-700 directory
  excluded from Time Machine as the dev file. It never overwrites an existing file and never
  prints the secret. `PROFILE_ENV` defaults to `dev`, which keeps the previous behaviour; it is
  not named `ENV` because a shell may already export that. The dev file and its mount in
  `docker-compose.yml` are unchanged, and no container mounts the prod file.
- B2. Prod runs: three make targets, each with `RUN_TIME=YYYY-MM-DDTHH:MM:SSZ`, run on the host
  with the project venv (`uv run python -m ...`), with `ENERGY_LAKEHOUSE_ENVIRONMENT=prod`,
  `ENERGY_LAKEHOUSE_DATABRICKS_PROFILE=energy-lakehouse-prod-ingest` and
  `DATABRICKS_CONFIG_FILE` set to the prod file for those commands only. Each fails before any
  call when `RUN_TIME` is empty or the prod file is missing, and stops at the first failure.
  - `make prod-ingest`: ingestion `scheduled rce-pln`, `scheduled his-wlk-cal`,
    `scheduled imgw-archive`.
  - `make prod-transform`: transform `scheduled pse rce-pln` (bronze, then `--layer silver`);
    `scheduled pse his-wlk-cal` (bronze, then `--layer silver`); `scheduled imgw synop_archive`
    (bronze), `scheduled imgw synop --layer silver`; `scheduled pse rce-pln --layer gold`.
  - `make prod-run`: `prod-ingest`, then `prod-transform`, for later single-day runs.

  `RUN_TIME` is a `data_interval_end`, as in the DAGs, so one run time covers the same business
  dates and ranges as the dev schedule (ADR 0013). `settings.py` and both CLIs need no change:
  they read only these variables, and the SDK reads `DATABRICKS_CONFIG_FILE` itself (ADR 0007).
- B3. Limitation: prod gets no IMGW current-hour data. The API serves only the newest hour
  (ADR 0005), so a manual run would store one hour at most; no `imgw` ingest and no bronze
  `imgw synop` run on prod. Prod weather comes from the monthly archive files only, so the current
  month has no weather rows until its archive file is published, around the 5th working day of
  the next month (ADR 0007, decision 5).
- B4. Because bronze creates a table only when it loads a run, `prod_bronze.imgw_synop` does not
  exist. Silver `synop` treats a missing current-hour table as empty and logs a warning with the
  table name (`read_current_synop` in `spark/jobs/silver_job.py`), so `weather_hourly` is loaded
  from the archive alone. On dev the table exists and nothing changes.
- B5. First load: one ingest run time stores one business date per PSE report (`rce-pln` for
  `W + 1`, `his-wlk-cal` for `W - 1`, ADR 0007, decision 5). The 7-day window of decision 5 is
  `make prod-ingest` for 7 consecutive `RUN_TIME`s, oldest first, then one `make prod-transform`
  with the latest `RUN_TIME`. Its PSE ranges cover 8 business dates (ADR 0012, lookback) and its
  silver weather range starts on the first day of the previous month (ADR 0013, E3), so one
  transform covers every ingested day and the quota is spent once (F4).
- B6. Order: prod jobs run the wheel deployed from a release tag (decision 2), so the silver fix
  in B4 reaches prod only with a new release. Order: merge this change, tag `v1.0.1` on `main`,
  deploy the tag to dev and run the dev checks, then `databricks bundle deploy -t prod` from the
  same tag (decision 3); only then `make airflow-profile PROFILE_ENV=prod` and the first load
  (B5). Results are added after the first load.

### 2026-11-11: first prod release and load results

- C1. Release `v1.0.0`: `databricks bundle deploy -t prod` from the checked-out
  tag passed despite `git.branch: main`, because the detached HEAD skips the branch check (A3,
  now verified). It created 6 resources (`bronze-prod`, `silver-prod`, `gold-prod` and their
  permissions) and no dashboard (A4). This also confirms the deployer can run jobs as the prod
  transform principal (decision 1, F6).
- C2. Release `v1.0.1` (silver weather without the current-hour table, B4): dev
  deployed from `main` first, then prod from the tag (decision 3): 0 resource changes, a new wheel.
- C3. `make airflow-profile PROFILE_ENV=prod` (B1): the file is mode 600 in a mode-700 directory
  excluded from Time Machine. The value it prints is the secret id, not the secret; `grep` for it
  in the file gives 0 matches.
- C4. First load (B5): `make prod-ingest` for `RUN_TIME` 2026-11-05 to 2026-11-11 at 15:00Z stored
  in prod raw `rce-pln` business dates 2026-11-06 to 2026-11-12 (7) and `his-wlk-cal` business
  dates 2026-11-04 to 2026-11-10 (7). The IMGW archive stored 20 files on the first run and logged
  "version already stored" on the later runs.
- C5. `make prod-transform RUN_TIME=2026-11-11T15:00:00Z`: 7 job runs, all `SUCCESS`, in about
  8 minutes (19:14:49 to 19:22:57 CET). Bronze and silver `rce-pln` 2026-11-05 to 2026-11-12,
  bronze and silver `his-wlk-cal` 2026-11-03 to 2026-11-10, bronze `synop_archive` all files,
  silver `synop` 2026-10-01 to 2026-11-11, and gold (`dbt build` on `prod_gold`, all data and unit
  tests passed).
- C6. Verification is by job run results and dbt tests only, because the admin has no `SELECT` on
  prod ([ADR 0011](0011-databricks-job-deployment.md), A6).

### 2026-11-13: package version matches the release tag (#112)

- D1. The release procedure (decision 3) gains a first step: set `version` in `pyproject.toml` to
  the tag without the `v` and merge it to `main` before tagging.
- D2. Known inconsistency: `v1.0.0` and `v1.0.1` were tagged with package version `0.1.0`. Fixed
  from `v1.0.2`.

### 2026-12-28: PSE ranges and gap test

- E1. From the next release, scheduled PSE ranges start on the first day of the previous month, not
  7 days back as in B5, and `dbt build` fails when a business date is missing between two others.
  After a break, a single `make prod-run` is no longer enough: follow
  [ADR 0013](0013-transform-trigger.md), G6.

### 2026-12-30: no weather mart rows and no further runs

- G1. `mart_weather_vs_generation` should be empty on prod, although its tests passed (C5): an empty
  table has no rows to fail. The archive then ended on 2026-10-31 (ADR 0021, dev runs), generation
  starts on 2026-11-04 (C4), and the mart joins the two by hour. Inferred, because the admin has
  no `SELECT` on prod (C6).
- G2. No further release or prod run is planned. The secret for prod runs is deleted
  ([ADR 0007](0007-airflow-runtime.md#amendments)); prod stays on `v1.0.2` with the data of
  2026-11-11.
