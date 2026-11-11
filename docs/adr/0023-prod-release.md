# 0023. Prod release

## Status

Accepted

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
