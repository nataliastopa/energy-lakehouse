# 0015. dbt on Databricks

## Status

Accepted (amended 2026-12-29). CI runs `dbt parse` since 2026-11-14, so "Nothing in CI runs dbt" in
Consequences no longer holds.

Identifiers redacted before publication (2026-11-11).

## Date

2026-11-09

## Context

Issue #70. Gold is built with dbt Core from silver (invariant 4). `docs/standards.md` (Deployment)
left open how dbt is deployed. Jobs are already deployed with a bundle and run as the transform
service principal (ADR 0011), and Terraform keeps schemas and grants.

### Facts

Documentation and sources, checked on 2026-11-09:

- F1. A bundle `dbt_task` has `project_directory`, `commands` (required, up to 10, run in
  sequence), `warehouse_id`, `catalog` and `schema` (both "only valid when `warehouse_id` is
  set"), `profiles_directory` ("only valid when no `warehouse_id` is set") and `source`
  (`WORKSPACE` or `GIT`). On serverless, `environment_key` is required for dbt tasks.
  Source: https://docs.databricks.com/aws/en/dev-tools/bundles/job-task-types
- F2. "Databricks recommends pinning your dbt tasks to a specific version of the dbt-databricks
  package." The run-as principal needs CAN USE on the SQL warehouse, and Databricks injects
  `DBT_ACCESS_TOKEN` for it. Source: https://docs.databricks.com/aws/en/jobs/dbt
- F3. "DBT tasks use a job-level environment for library configuration"; dependencies take "any
  format valid in a requirements.txt file".
  Source: https://docs.databricks.com/aws/en/compute/serverless/dependencies
- F4. The Databricks CLI v1.23.0 `dbt-sql` template, with serverless, puts `dbt-databricks` in
  `environments[].spec.dependencies` of the job.
  Source: https://github.com/databricks/cli/blob/v1.23.0/libs/template/templates/dbt-sql/template/%7B%7B.project_name%7D%7D/resources/%7B%7B.project_name%7D%7D.job.yml.tmpl
- F5. The CLI v1.23.0 syncs the git file set plus `sync.include`, minus `sync.exclude`
  (`libs/sync/filelist.go`), so an exclude always wins over an include. Patterns are gitignore
  lines compiled by `go-gitignore` (`libs/fileset/ignorer.go`), which supports `!` negation. The
  bundle documentation does not state this precedence.
  Sources: https://github.com/databricks/cli/blob/v1.23.0/libs/sync/filelist.go,
  https://docs.databricks.com/aws/en/dev-tools/bundles/reference
- F6. Free Edition allows "One SQL warehouse, limited to a `2X-Small` cluster size", and
  "outbound internet access is restricted to a limited set of trusted domains". It says nothing
  about warehouse permissions for service principals.
  Source: https://docs.databricks.com/aws/en/getting-started/free-edition-limitations
- F7. `databricks_permissions` (provider 1.141.0) "is _authoritative_ for permissions on objects"
  and, for a warehouse changed without an owner, makes "the currently authenticated principal" the
  owner. The provider has no non-authoritative permission resource for warehouses.
  Source: https://github.com/databricks/terraform-provider-databricks/blob/v1.141.0/docs/resources/permissions.md
- F8. `CREATE TABLE` "Allows a user to create a table or view in a schema".
  Source: https://docs.databricks.com/aws/en/data-governance/unity-catalog/manage-privileges/privileges
- F9. Release dates: `dbt-databricks` 1.12.8 on 2026-10-24 (1.13.0, on 2026-10-29, is newer
  but was less than 14 days old); `dbt-labs/dbt_utils` 1.4.1 on 2026-06-28;
  `metaplane/dbt_expectations` 0.10.10 on 2025-12-02; `dbt-core` 1.12.5 on 2026-09-15, the
  newest release that `dbt-databricks` 1.12.8 accepts (F10). Sources:
  https://pypi.org/project/dbt-databricks/, https://pypi.org/project/dbt-core/,
  https://github.com/dbt-labs/dbt-utils/releases, https://github.com/metaplane/dbt-expectations/releases
- F10. `dbt-databricks` 1.12.8 requires `dbt-core>=1.11.2,<1.12.6`. `dbt_utils` 1.4.1 and
  `dbt_expectations` 0.10.10 require dbt `<3.0.0`; `dbt_expectations` brings
  `godatadriven/dbt_date`, which `dbt deps` locked at 0.21.0.

Workspace state, reported by the admin on 2026-11-09:

- F11. The one warehouse is "Serverless Starter Warehouse", id `<id>`. Its ACL: group
  `users` CAN_USE (direct), group `admins` CAN_MANAGE (inherited from `/sql/warehouses/`), no
  explicit owner shown.

### Options considered

1. **dbt Core as a `dbt_task` in the bundle** (chosen).
   - Same deployment, `run_as` and targets as bronze and silver (ADR 0011); the dbt CLI runs on
     serverless jobs compute and the SQL on the warehouse.
   - Depends on the job environment installing `dbt-databricks` and on `dbt deps` reaching dbt
     Hub (F6).
2. **dbt Cloud.**
   - Hosted scheduler and IDE, but another account, its own credentials to the workspace and a
     second place where deployments are defined; CI holds no credentials by design (ADR 0004).
3. **dbt run by Airflow on the laptop.**
   - Needs dbt and Databricks credentials in the Airflow image and runs only while the laptop is
     on; Airflow tasks only call the package CLI (standards, Airflow), and dbt is not a project
     dependency.
4. **Notebooks running dbt or SQL.**
   - The repository has no notebooks (standards, Directory boundaries), and SQL in notebooks
     loses dbt's tests, lineage and `ref()`.

## Decision

- Job `gold-${bundle.target}` in `resources/gold.yml`: one `dbt_task` with `source: WORKSPACE`,
  `project_directory: ../dbt`, `warehouse_id` from the bundle variable `sql_warehouse_id`,
  `catalog: workspace`, `schema: {env}_gold`, commands `dbt deps` and
  `dbt build --vars "{environment: {env}}"`. `run_as` is the target's transform service principal.
- The job environment sets `environment_version: "6"` (ADR 0010) and pins
  `dbt-databricks==1.12.8` and `dbt-core==1.12.5` (F2, F4, F9). Locally dbt runs through
  `uvx --from dbt-databricks==1.12.8 --with dbt-core==1.12.5` (`make dbt-parse`), outside
  `uv.lock`. The pins in `resources/gold.yml` and the `Makefile` change together. A new version
  must be at least 14 days old; the same rule holds for `packages.yml`.
- `dbt/package-lock.yml` is committed, so `dbt deps` installs the same transitive versions
  (F10) on the job and locally.
- The var `environment` selects the source schema `{environment}_silver`; it has no default, so a
  run without it fails.
- `profiles.yml` is for local runs only and reads everything through `env_var()`. On the job,
  `warehouse_id` excludes `profiles_directory` (F1), so Databricks builds the profile.
- Sync: `exclude: ["*", "!dbt/", "!dbt/**"]` uploads only `dbt/` (F5); `!dbt/` is needed
  because in gitignore semantics a file cannot be re-included while its parent directory is
  excluded. The uploaded file list is checked after the first deploy. Gitignored `dbt/target/`,
  `dbt/logs/` and `dbt/dbt_packages/` are not in the git file set and are not uploaded.
- Warehouse: the transform principal relies on the `users` group's CAN_USE (F11). No
  `databricks_permissions` on the warehouse, because it would replace the whole ACL (F7). The id
  is a bundle variable, not a Terraform data source, because the bundle cannot read Terraform
  outputs and the job is the only consumer.
- Terraform: the transform principal gets `USE_SCHEMA`, `CREATE_TABLE`, `SELECT` and `MODIFY` on
  `{env}_gold`, as on bronze and silver (ADR 0011; `CREATE_TABLE` covers views, F8). The admin
  gets `USE_SCHEMA` and `SELECT` on `dev_gold`, as on the other dev layers. Reading the source
  uses the existing grants on `{env}_silver`.
- SQL style: `.sqlfluff` with the `databricks` dialect and the jinja templater with dbt builtins,
  so the pre-commit hook needs no dbt install or connection.

## Consequences

- The transform principal's warehouse access depends on the `users` group keeping CAN_USE.
  Fallback, if the first run fails with a warehouse permission error: a `databricks_permissions`
  resource that keeps `users` CAN_USE and adds CAN_USE for the transform principal.
- Not verified, decided by the first dev run: whether Databricks honours `catalog` and `schema`
  in its generated profile under the project's profile name, and whether `dbt deps` reaches dbt
  Hub through the Free Edition outbound restrictions (F6). If `dbt deps` is blocked, the work
  stops and is reported; there is no workaround in this decision.
- A release of the dbt project is a `bundle deploy`, like the wheel jobs. Nothing in CI runs dbt;
  `make dbt-parse` is local and downloads packages from dbt Hub.
- Airflow does not trigger the gold job yet; that is a separate change.

## Amendments

### 2026-11-09: first dev run, SQL access entitlement

First run of `gold-dev`:

- A1. `dbt deps` succeeded on serverless, so dbt Hub is reachable from Free Edition. `dbt parse`
  succeeded: 1 model, 2 tests.
- A2. `dbt build` failed on connect: "This API is disabled for users without the
  databricks-sql-access or workspace-consume entitlements" (HTTP 403, `OpenSession`). The
  transform service principal had only `workspace_access` (ADR 0011, A3).
- A3. Fix: `databricks_sql_access = true` on `databricks_service_principal.transform`, next to
  `workspace_access`, which stays. `workspace_consume` is not an option: the provider does not
  allow it with `workspace_access` or `databricks_sql_access` (provider 1.141.0,
  https://github.com/databricks/terraform-provider-databricks/blob/v1.141.0/docs/resources/service_principal.md).
  Data access still comes only from the Unity Catalog grants.
- Still open until the next run, after `make tf-apply`: whether the `users` group's CAN_USE on
  the warehouse is enough (Consequences), and whether `catalog` and `schema` reach the
  generated profile.

### 2026-11-09: dev run after the entitlement

After `make tf-apply` of `databricks_sql_access`:

- A4. Run <id> of `gold-dev` ended TERMINATED SUCCESS in about 1 min 12 s
  (2026-11-09 18:05:42 to 18:06:54 Europe/Warsaw).
- A5. The `users` group's CAN_USE on the Serverless Starter Warehouse is enough for the transform
  service principal; no warehouse permission resource is needed, and the fallback in
  Consequences is not used.
- A6. `catalog` and `schema` reach the generated profile: `workspace.dev_gold.stg_pse__energy_price`
  has 84484 rows, last `business_date` 2026-11-10, the same as silver.
- A7. Sync with `exclude: ["*", "!dbt/", "!dbt/**"]` uploaded only `dbt/` (7 files).

### 2026-11-14: dbt parse in CI

Issue #117. The CI job `checks` runs `make dbt-parse` after `make test`, with the `uvx` that
comes with `setup-uv`. It uses the placeholder `DBT_HOST`, `DBT_HTTP_PATH` and `DBT_ACCESS_TOKEN`
values from the `Makefile`, so CI still holds no credentials (ADR 0004). This replaces "Nothing in
CI runs dbt" in Consequences: `dbt deps` in CI downloads packages from dbt Hub, and `dbt build`
still runs only on the job.

### 2026-12-29: data tests run after the tables are replaced

`dbt build` replaces a table with `create or replace` and runs its data tests afterwards. Known
limitation, code unchanged:

- G1. When a test with severity `error` fails, dbt skips the models that depend on the tested one and
  they keep their previous version. The dashboard reads six gold tables, so it can show faulty data
  or a mix of new and old tables until the cause is fixed and gold runs again. The failed run alerts
  (ADR 0020), but the dashboard itself shows no warning.
- G2. Some checks already run first: unit tests before their model, and the staging and tariff tests
  before the price table. `assert_no_business_date_gaps` must not block a refresh, by design.
- G3. Measured on dev, 2026-11-09 to 2026-12-29: 14 runs of `gold-dev`. In the 13 successful ones 934
  data tests ran without a failure, only warnings about days with incomplete weather. The failed
  run is the one in A2, before anything was built.
- G4. Rejected for now: build and test in a separate schema, then publish. It needs a new schema and
  grants, and takes about twice the median 103 s of a gold run (estimate). Restoring the previous
  table version after a failed test was rejected too: it changes tables in the middle of a failure.
- G5. Revisit when the dashboard gets viewers other than the admin, who receives the alerts, or when
  a test other than the gap test fails. Then take the separate schema.
