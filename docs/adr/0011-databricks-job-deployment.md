# 0011. Databricks job deployment

## Status

Accepted (amended 2026-12-29)

Identifiers redacted before publication (2026-11-11).

## Date

2026-11-06

## Context

Issue #51. Bronze and silver run as Databricks serverless jobs. Terraform already manages schemas,
volumes, the ingest service principals and their grants (ADR 0004). ADR 0004 mentions that jobs are
deployed with Databricks Asset Bundles, while `docs/standards.md` (Deployment) said the decision was
still to come; this ADR makes the decision.

### Facts

Documentation, checked on 2026-11-06:

- F1. The product is now "Declarative Automation Bundles (formerly known as Databricks Asset
  Bundles)" and needs Databricks CLI "v0.218.0 or above".
  Source: https://docs.databricks.com/aws/en/dev-tools/bundles/
- F2. CLI 1.20.0: "The Terraform deployment engine was removed." Bundles deploy with the direct
  engine, independent of the project's Terraform.
  Source: https://docs.databricks.com/aws/en/release-notes/dev-tools/bundles
- F3. A bundle builds a wheel with `build: uv build --wheel` as an artifact.
  Source: https://docs.databricks.com/aws/en/dev-tools/bundles/library-dependencies
- F4. For serverless tasks, "the task environment is required to be specified using
  environment_key in the task settings."
  Source: https://docs.databricks.com/aws/en/dev-tools/bundles/resources
- F5. "Serverless compute is supported with the notebook, Python script, dbt, Python wheel, and JAR
  task types." Source: https://docs.databricks.com/aws/en/jobs/run-serverless-jobs
- F6. The Terraform provider pinned in `infra/databricks/.terraform.lock.hcl` (1.141.0) supports an
  `environment` block on `databricks_job`, but building and uploading a wheel is outside the
  resource. Source:
  https://raw.githubusercontent.com/databricks/terraform-provider-databricks/v1.141.0/docs/resources/job.md
- F7. `MODIFY` on a table: "The user must also have `SELECT` on the table."
  Source: https://docs.databricks.com/aws/en/data-governance/unity-catalog/manage-privileges/privileges

Smoke test on dev, 2026-11-06, Databricks CLI v1.23.0, profile `energy-lakehouse`:

- F8. A bundle created with `databricks bundle init default-python` and trimmed to one serverless
  `python_wheel_task` worked on Free Edition: `bundle validate`, `bundle deploy` (5 s, including
  `uv build --wheel` and the upload), `bundle run` (65 s end to end, run TERMINATED SUCCESS) and
  `bundle destroy` (2 s). `databricks jobs list` showed no job afterwards.
- F9. The template sets `environment_version: "5"`; the smoke test set `"6"`.

### Options considered

1. **Bundles for jobs, Terraform for everything else** (chosen).
   - One tool builds, uploads and deploys the wheel with the job definition (F3, F8).
   - Two deployment tools, each with its own state; the bundle no longer shares Terraform's engine
     (F2).
2. **Terraform `databricks_job`.**
   - One tool and one plan for all Databricks objects.
   - The wheel has to be built and uploaded outside Terraform (F6), and every code release becomes
     an infrastructure apply against the shared state (ADR 0004).
3. **Bundles with source files, no wheel.**
   - Simplest upload, but imports from `src/` depend on how files are synced, and the deployed code
     is not the same artifact that tests ran against.

## Decision

- Jobs are defined in a bundle (`databricks.yml`, job YAML in `resources/`) and run the project's
  wheel, built by `uv build --wheel`, as `python_wheel_task` tasks.
- Terraform keeps schemas, volumes, service principals and grants (ADR 0004). The bundle defines
  no Unity Catalog objects.
- Targets `dev` and `prod`. Every job environment sets `environment_version: "6"` explicitly (F9,
  ADR 0010).
- `run_as` is a new service principal `energy-lakehouse-{env}-transform`, created by Terraform
  with these grants and nothing else:
  - `USE_CATALOG` on `workspace`;
  - `USE_SCHEMA` on `{env}_raw` and `READ_VOLUME` on `{env}_raw.landing`, with no write privilege
    on raw;
  - `USE_SCHEMA`, `CREATE_TABLE`, `SELECT` and `MODIFY` on `{env}_bronze` and `{env}_silver`.
    `SELECT` is needed because MERGE updates the target table (F7).
- Deploys run only locally, with the admin CLI profile: `databricks bundle deploy -t {env}`. CI
  holds no Databricks credentials (ADR 0004) and runs no bundle command that needs them.
- Airflow will trigger the jobs through the package CLI, in a `transform` DAG
  (`airflow/dags/transform.py`, planned). That wiring is a separate decision.

## Consequences

- A release is a local `bundle deploy`, separate from `make tf-apply`. The transform service
  principal and its grants must be applied with Terraform before the first deploy that uses it.
- Nothing in CI checks the bundle; an invalid `databricks.yml` surfaces only at a local
  `bundle validate`.
- The bundle keeps its own deployment state in the workspace, outside the Azure Terraform state.
- Not verified on Free Edition: `run_as` with a service principal, and which role the deploying
  user needs on that principal. The first deploy to dev, in the implementation pull request,
  decides, and this ADR is amended then.
- Fallback if `run_as` with a service principal does not work on Free Edition: the jobs run as the
  deploying admin. That is an exception to least privilege, recorded in this ADR when the
  amendment is made; the transform service principal and its grants are then not created.
- Environment version 6 is pinned in the bundle; moving to a newer version follows ADR 0010.

## Amendments

### 2026-11-06: run_as with the transform service principal works on Free Edition

First dev deploy and runs of `bronze_pse` (issue #57), Databricks CLI v1.23.0:

- A1. The first `bundle deploy` failed creating the job: "The user creating or updating the job
  must have 'servicePrincipal.user' role on the service principal" (403). The principal's rule
  set held only `roles/servicePrincipal.manager` for the admin.
- A2. Fix: Terraform `databricks_access_control_rule_set.transform` keeps that rule and adds
  `roles/servicePrincipal.user` for the admin (`data.databricks_current_user`). The resource is
  authoritative for the rule set. After it was applied, the deploy created the job and its
  permissions.
- A3. The first run (<id>) failed at start: "does not have access to Databricks
  Workspace". `workspace-consume`, enough for the Files API (ADR 0007, F33), does not cover jobs.
  Fix: `workspace_access = true` on the transform principal in place of `workspace_consume`;
  the ingest principal is unchanged. Data access still comes only from the Unity Catalog grants.
- A4. The bundle grants the principal `CAN_VIEW` on the deployment, so it can read the wheel from
  the deployer's bundle folder.
- A5. Run <id> (`rce-pln`, 2026-11-01..2026-11-05) ended TERMINATED SUCCESS as the
  service principal: the wheel and its dependencies installed on environment version 6, and 5
  files gave 5 rows. An identical second run added 0 rows. The table is owned by the principal.

- A6. The admin, though owner of the schemas, had no `SELECT` on the table the principal created.
  Terraform `databricks_grant.admin_dev_layer_schema` gives the admin `USE_SCHEMA` and `SELECT`
  on `dev_bronze` and `dev_silver`, for checking job results on dev; prod gets no such grant.

The fallback (jobs run as the deploying admin) is not needed.

### 2026-11-09: SQL access for the gold job

The gold job's dbt task opens a session on the SQL warehouse, which `workspace_access` alone does
not allow (HTTP 403 on `OpenSession`). The transform principal also gets
`databricks_sql_access`; details in [ADR 0015](0015-dbt-on-databricks.md), amendment of
2026-11-09.

### 2026-12-29: library versions in the jobs stay unpinned

The wheel declares only lower bounds (`pyproject.toml`), and the bronze and silver environments add
no pins, so a job can install newer versions than `uv.lock` has. Known limitation, code unchanged:

- V1. The jobs import none of these libraries. Loading both entry points locally imports only
  PySpark from outside the standard library; `databricks-sdk`, `pydantic`, `pydantic-settings`,
  `requests` and `tenacity` serve the Airflow side, which installs from `uv.lock`. PySpark comes
  with environment version 6, which is pinned.
- V2. Pinning everything in `uv.lock` would be riskier than the drift. It would raise `protobuf` from
  6.33.5, the version in environment 6, to 7.36.2 under the Databricks Connect client.
- V3. The gold environment cannot match `uv.lock`: `dbt-databricks` 1.12.8 requires
  `databricks-sdk<0.118.0`, and `uv.lock` has 0.161.0. Its two main packages are pinned (ADR 0015).
- V4. No run on dev or prod has failed while installing so far (job history up to 2026-12-29). What
  remains: a broken release can fail the installation, so a run stops before it reads
  data and sends the failure email.
- V5. Revisit when a run fails while installing, or when a job starts to import one of these
  libraries. The smallest fix is to pin the five direct dependencies in `resources/bronze.yml` and
  `resources/silver.yml`, with a test that compares them with `uv.lock`.

Sources, read 2026-12-29:
https://docs.databricks.com/aws/en/release-notes/serverless/environment-version/six,
https://pypi.org/project/dbt-databricks/1.12.8/
