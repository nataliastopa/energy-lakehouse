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
