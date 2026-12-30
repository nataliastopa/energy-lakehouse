# 0007. Airflow runtime: version, image, Databricks authentication, secrets and schedules

## Status

Accepted (amended 2026-12-30). The `ingest_imgw` DAG is removed by ADR 0024.
ADR 0025 replaces the backfill DAG planned for station-year files (decision 5).

Identifiers redacted before publication (2026-11-11).

## Date

2026-11-05

## Context

Issue #35: decide how Airflow runs locally and how it reaches Databricks, before writing compose
files or DAGs. Airflow runs on one MacBook (Apple Silicon, 16 GB RAM) and only while the laptop is
on (`docs/standards.md`, Environment constraints). Everything below was checked on 2026-11-05 unless
a different date is given.

### Facts

Airflow release and runtime:

- F1. The newest `apache-airflow` release on PyPI is 3.3.2 (`info.version`), with
  `requires_python` `!=3.15,>=3.10`.
- F2. The official `docker-compose.yaml` for 3.3.2 sets `AIRFLOW__CORE__EXECUTOR: CeleryExecutor`
  and defines `postgres` (`postgres:16`), `redis` (`redis:7.2-bookworm`), `airflow-apiserver`,
  `airflow-scheduler`, `airflow-dag-processor`, `airflow-worker`, `airflow-triggerer`,
  `airflow-init`, plus `airflow-cli` and `flower` behind Compose profiles. Its header reads: "This
  configuration is for local development. Do not use it in a production deployment." The how-to
  page says: "You should allocate at least 4GB memory for the Docker Engine (ideally 8GB)."
- F3. The executor documentation: "Airflow comes configured with the `LocalExecutor` by default"
  and "You can use the `LocalExecutor` for small, single-machine production installations." It
  runs tasks inside the scheduler process. The other executors listed are remote (Celery, Batch,
  Edge, Kubernetes, ECS).
- F4. Docker on this machine: Engine 29.9.2, Compose v5.6.1, `aarch64`, 10 CPUs,
  8319438848 bytes of memory (7.7 GiB).
- F5. Pulled on this machine: `apache/airflow:3.3.2` runs natively as `aarch64` with **Python
  3.13.15**. The Docker image page says the default is Python 3.12; the pulled image contradicts
  it. `apache/airflow:3.3.2-python3.12` runs Python 3.12.14 on Debian 12 (bookworm), ships `uv`
  0.12.10 and the constraints it was built with in `/home/airflow/constraints.txt`. It contains 30
  `apache-airflow-providers-*` packages, among them `apache-airflow-providers-standard` 1.19.0, and
  no package named `databricks*`.
- F6. The image build guide recommends extending the image with a Dockerfile, pinning
  `apache-airflow==${AIRFLOW_VERSION}` in every install ("`pip` might decide to downgrade or
  upgrade apache-airflow for you") and installing against `${HOME}/constraints.txt`.
  `_PIP_ADDITIONAL_REQUIREMENTS` is for quick checks only. For isolated dependencies it describes a
  virtualenv at `/opt/airflow/venv` used by `ExternalPythonOperator`, created without
  `--system-site-packages`, "the typical setup for the ExternalPythonOperator". Released images
  "are not going to change after release".

Dependencies:

- F7. Versions in `uv.lock` against the 3.3.2 Python 3.12 constraints:

  | package | `uv.lock` | Airflow constraints | `pyproject.toml` lower bound |
  |---|---|---|---|
  | `pydantic` | 2.14.2 | 2.13.5 | `>=2.14.2` |
  | `pydantic-settings` | 2.16.2 | 2.15.0 | `>=2.16.2` |
  | `tenacity` | 9.2.1 | 9.1.4 | `>=9.2.1` |
  | `requests` | 2.34.2 | 2.34.2 | `>=2.34.2` |
  | `urllib3` | 2.8.0 | 2.7.0 | (transitive) |
  | `protobuf` | 7.36.2 | 6.33.6 | (transitive, via `databricks-sdk`) |
  | `google-auth` | 2.62.1 | 2.58.0 | (transitive, via `databricks-sdk`) |
  | `databricks-sdk` | 0.161.0 | not listed | `>=0.161.0` |

- F8. In a throwaway `3.3.2-python3.12` container, with the repository mounted read-only:
  - `uv pip install --dry-run -c ~/constraints.txt .` into Airflow's environment fails: "Because
    energy-lakehouse==0.1.0 depends on tenacity>=9.2.1 and tenacity==9.1.4, ... your requirements
    are unsatisfiable."
  - `uv sync --locked --no-dev` into a separate environment (`UV_PROJECT_ENVIRONMENT`) succeeds
    with the image's `uv` 0.12.10 (local `uv` is 0.13.7). In it, `energy_lakehouse.ingestion`
    imports, `databricks-sdk` is 0.161.0 and `pydantic` 2.14.2; `import airflow` fails.

Databricks authentication:

- F9. `databricks-sdk` 0.161.0 (`credentials_provider.py`) tries, in order: `pat`, `basic`,
  `metadata-service`, `oauth-m2m`, `env-oidc`, `file-oidc`, `github-oidc`, `azure-client-secret`,
  `github-oidc-azure`, `azure-cli`, `azure-devops-oidc`, `external-browser`, `databricks-cli`,
  `runtime-oauth`, `runtime`, `google-credentials`, `google-id`, `model-serving`.
  - `pat` needs `host` and `token`; `oauth-m2m` needs `host`, `client_id`, `client_secret` and
    uses the client-credentials grant against the workspace's OIDC endpoint.
  - `databricks-cli` runs the `databricks` executable found on `PATH` (`DatabricksCliTokenSource`).
  - `env-oidc` and `file-oidc` exchange an ID token from an external identity provider.
  - `config.py`: the profile file is `DATABRICKS_CONFIG_FILE`, default `~/.databrickscfg`.
    `_known_file_config_loader` skips any key already set, so environment variables win over the
    profile file. The OAuth M2M documentation says the same.
- F10. `storage.create_files_client` calls `WorkspaceClient(profile=...)`; `settings.py` requires
  `ENERGY_LAKEHOUSE_DATABRICKS_PROFILE` and reads only environment variables, not `.env` files.
- F11. `~/.databrickscfg` (values not reproduced): profile `energy-lakehouse` with
  `auth_type = databricks-cli`, and `[__settings__]` with `auth_storage = secure`. `~/.databricks/`
  does not exist. Databricks CLI v1.23.0.
- F12. Free Edition limitations page (last updated 2026-10-18): "No access to the account console
  or account-level APIs." "Authentication is limited to email OTP, Sign in with Google, and Sign in
  with Microsoft." It does not mention personal access tokens, service principals or OAuth.
- F13. Databricks documentation (AWS):
  - Authentication overview (updated 2026-10-30): OAuth for service principals (M2M) is for
    "Unattended, automated, and CI/CD workflows"; OAuth U2M is for "attended" use in a browser.
  - OAuth M2M page (updated 2026-10-30): "Account admins and workspace admins can create an OAuth
    secret for a service principal", in the workspace under Settings, Identity and access, Service
    principals. Secret lifetime up to 730 days, at most five secrets per service principal, and a
    secret is deleted after 90 days without use.
  - PAT page (updated 2026-10-07), titled "(legacy)": "Where possible, Databricks recommends using
    OAuth instead of PATs". Admins can disable PATs; unused tokens are revoked after 90 days.
- F14. Read-only CLI calls against our workspace with profile `energy-lakehouse`: the user is in
  the `admins` group; `service-principals list` returns an empty list (no error); `tokens list`
  returns no tokens; `workspace-conf get-status enableTokensConfig` returns `"true"`. No service
  principal, secret or token was created by these calls.

Spike for decision 3, 2026-11-05, Databricks CLI v1.23.0 with the maintainer's profile
`energy-lakehouse` (workspace admin), except where marked "as the service principal":

- F25. `service-principals create --display-name energy-lakehouse-dev-ingest --active` (workspace
  SCIM, `/api/2.0/preview/scim/v2/ServicePrincipals`) succeeded without the account console:
  `id` `<id>`, `applicationId` `<id>`. It was created
  with no entitlements, and the response lists none.
- F26. `grants update` with the `applicationId` as `principal` succeeded for `USE_CATALOG` on
  `workspace`, `USE_SCHEMA` on `workspace.dev_raw` and `READ_VOLUME`, `WRITE_VOLUME` on
  `workspace.dev_raw.landing` (the privileges the volume documentation lists for writing a file);
  `grants get` showed them. The catalog `workspace` also grants `USE_CATALOG` to
  `_workspace_users_workspace_<id>`.
- F27. `service-principal-secrets-proxy create <id> --lifetime 3600s` (the numeric SCIM
  `id`, not the `applicationId`) returned an `ACTIVE` secret with `expire_time`
  `2026-11-05T10:59:01Z`. The value was written straight into a mode-600 profile file outside the
  repository and never displayed.
- F28. As the service principal, `WorkspaceClient(profile=..., config_file=...,
  auth_type="oauth-m2m")` resolved `auth_type=oauth-m2m`. Its first call, `current_user.me()`
  (`GET /api/2.0/preview/scim/v2/Me`), failed with `PermissionDenied`: "This API is disabled for
  users without the databricks-sql-access or workspace-access or workspace-consume entitlements."
  The run stopped there: no upload was attempted and nothing was written to the volume. Whether
  the Files API applies the same entitlement gate was not tested.
- F29. Clean-up, as the maintainer: the secret was deleted and `service-principal-secrets-proxy
  list <id>` returns `[]`; all three grants were removed and `grants get` on the volume
  returns `{}`, on the schema `{}`, and on the catalog only the workspace users group;
  `_spike_adr0007/` does not exist in `dev_raw.landing`; the profile file was deleted.
  `energy-lakehouse-dev-ingest` still exists (`active: true`) with no secret, no grants and no
  entitlements, on purpose: it is the real dev identity, kept so that no orphaned identity is
  left in the account, and Terraform imports it in the compose pull request.
- F30. Repeated spike, 2026-11-05, still with no entitlements and without `current_user.me()`:
  the same three grants (checked with `grants get`) and a new 1-hour secret (`ACTIVE`, expiring
  `2026-11-05T11:03:27Z`, mode-600 file outside the repository). As the service principal with
  `auth_type=oauth-m2m`, the first call the ingestion code makes, `files.upload(...,
  overwrite=False)` to `/Volumes/workspace/dev_raw/landing/_spike_adr0007/test-<uuid>.txt`,
  failed with the same `PermissionDenied`: "This API is disabled for users without the
  databricks-sql-access or workspace-access or workspace-consume entitlements." So the Files API
  is gated by the same entitlement check as the SCIM `Me` API. `get_metadata` and the deletes
  were not reached. `fs ls` on `_spike_adr0007/` afterwards: "no such directory", so nothing was
  written to raw.
- F31. Clean-up after F30, with the same proof as F29: secret deleted (`list` returns `[]`), all
  three grants removed (volume and schema `{}`, catalog only the workspace users group), no
  `_spike_adr0007/` directory, profile file deleted, `energy-lakehouse-dev-ingest` still exists
  with no secret, grants or entitlements.
- F32. Databricks entitlements documentation (updated 2026-10-28):
  - `workspace-consume` (consumer access): "Grants access to a simplified environment for viewing
    dashboards, Genie Agents, and Databricks Apps shared with them". The consumer access page
    (updated 2026-10-30): "Users with only consumer access cannot create new objects in the
    workspace"; "users benefit from the consumer experience only if consumer access is their sole
    entitlement".
  - `workspace-access`: "Grants access to core workspace features such as notebooks, jobs, models,
    and pipelines."
  - `databricks-sql-access`: "Grants access to Databricks SQL features, including dashboards,
    queries, and SQL warehouses."
  - None of the three pages mentions the Files API or Unity Catalog volumes; they also do not
    address service principals with consumer access specifically. Entitlements are no longer
    inherited from the `users` group under the new behaviour, which is enforced for all
    workspaces from 2026-09-14.
  - Unity Catalog grants still apply on top of any entitlement: volume access needs
    `USE CATALOG`, `USE SCHEMA` and `READ VOLUME` / `WRITE VOLUME` (F26).
- F33. Third run, 2026-11-05. `service-principals patch <id>` with a SCIM `PatchOp`
  `add` on `entitlements` set `workspace-consume`; `service-principals get` then listed
  `entitlements: [{"value": "workspace-consume"}]` and nothing else. The same three grants and a
  new 1-hour secret (`ACTIVE`, expiring `2026-11-05T11:07:13Z`, mode-600 file outside the
  repository, never displayed). As the service principal with `auth_type=oauth-m2m`, every
  call the ingestion code makes succeeded, run immediately after the patch:
  - `files.upload(..., overwrite=False)` of 25 bytes to
    `/Volumes/workspace/dev_raw/landing/_spike_adr0007/test-<uuid>.txt`, with `<uuid>`
    `fa9d03b9-27c9-4200-9a99-67ad6db01048`;
  - `files.get_metadata` on it: `content_length=25`, `last_modified=Thu, 05 Nov 2026 10:07:18 GMT`;
  - `files.delete` on the file and `files.delete_directory` on `_spike_adr0007/`.

  This was the one file written to and deleted from `dev_raw.landing/_spike_adr0007/`, a one-off
  exception to append-only raw approved for this spike. The fallback to `workspace-access` was
  not needed.
- F34. Clean-up after F33, as the maintainer: secret deleted (`list` returns `[]`); all three
  grants removed (volume and schema `{}`, catalog only the workspace users group);
  `_spike_adr0007/` does not exist, and `dev_raw.landing` holds only `imgw` and `pse`; the profile
  file was deleted. `energy-lakehouse-dev-ingest` (`id` `<id>`, `applicationId`
  `<id>`) exists, `active: true`, with exactly one entitlement,
  `workspace-consume`, no secrets and no grants. Terraform imports it in the compose pull
  request.

Secrets:

- F15. `.gitignore` covers `.env` and `.databrickscfg`. `.env.example` says ".env files are not
  read. Credentials stay in ~/.databrickscfg."
- F16. The official compose file takes `FERNET_KEY`, `AIRFLOW__API_AUTH__JWT_SECRET` (default
  `airflow_jwt_secret`) and `AIRFLOW_UID` from Compose variable interpolation, tells users to put
  `AIRFLOW_UID` in a `.env` file, and hard-codes the Postgres user and password `airflow`.

Publication times (Warsaw local time; UTC from the same responses):

- F17. `rce-pln` `publication_ts`, one value per business date, in every PSE fixture:

  | business_date | publication_ts (local) | publication_ts_utc |
  |---|---|---|
  | 2026-03-29 | 2026-03-28 14:07:18 | 2026-03-28 13:07:18 |
  | 2026-04-05 | 2026-04-04 14:30:11 | 2026-04-04 12:30:11 |
  | 2026-10-14 | 2026-10-13 13:58:11 | 2026-10-13 11:58:11 |
  | 2026-10-15 | 2026-10-14 13:43:14 | 2026-10-14 11:43:14 |
  | 2026-10-25 | 2026-10-24 14:09:21 | 2026-10-24 12:09:21 |

- F18. `his-wlk-cal` `publication_ts`:

  | business_date | publication_ts (local) | publication_ts_utc |
  |---|---|---|
  | 2026-03-29 | 2026-03-30 02:52:06 | 2026-03-30 00:52:06 |
  | 2026-04-05 | 2026-04-06 02:52:16 | 2026-04-06 00:52:16 |
  | 2026-10-15 | 2026-10-16 02:52:06 | 2026-10-16 00:52:06 |
  | 2026-10-25 | 2026-10-26 02:52:12 | 2026-10-26 01:52:12 |

- F19. IMGW current hour (ADR 0005, fixtures README): the API serves only the newest hour. At
  2026-11-03 18:04:41Z it served hour 17; at 2026-11-04 14:19:39Z it served hour 14. Read as UTC,
  the newest hour was published between 19 minutes and about 1 h 4 min after it started.
- F20. IMGW archive (ADR 0006): monthly files are published "around the 5th working day after the
  end of the month"; `2026_09_s.zip` was logged on 2026-10-06, 10-16, 10-23 and 10-30;
  `2026_10_s.zip` returned 404 at about 20:09Z on 2026-11-04 and was stored on 2026-11-05;
  `2025_12_s.zip` was replaced until 2026-01-30 and `2025_01_s.zip` on 2026-02-05. Monthly files
  are 1.4 to 1.7 MB; `HttpClient` waits at least 1 s between requests.

Scheduling in Airflow 3.3.2:

- F21. Timetables page: `[scheduler] create_cron_data_intervals` "Airflow 3 defaults to `False`".
  For `CronTriggerTimetable`, "`data_interval_start` and `data_interval_end` are the same; the time
  when a Dag run is triggered"; its optional `interval` makes the interval end at the trigger
  time. `CronDataIntervalTimetable` triggers a run at the end of each interval. "By default,
  `catchup` is set to `False`." Cron timetables take a `timezone` argument.
- F22. Time zones page: `default_timezone` is `utc` after installation; "Time zone aware Dags that
  use cron schedules respect daylight savings time"; Airflow stores datetimes in UTC and does not
  convert template values to local time.
- F23. `docs/standards.md`: `dag_id` equals the file name; planned DAG files are `ingest_pse.py`,
  `ingest_imgw.py`, `transform.py`, `snapshot_reference.py`; "The time window always comes from
  `data_interval_start` / `data_interval_end`."

Time zone database:

- F24. In both images, `TZ` is unset and `date` prints UTC. The `3.3.2-python3.12` image has the
  Debian package `tzdata` `2026b-0+deb12u1` at `/usr/share/zoneinfo`, and Airflow's environment
  also has the PyPI package `tzdata` 2026.4. `zoneinfo.TZPATH` starts with `/usr/share/zoneinfo`.
  `ZoneInfo("Europe/Warsaw")` gives UTC+2 at 2026-03-29 12:00 and UTC+1 at 2026-10-25 12:00.
  `uv.lock` has no `tzdata` package.

Manual run of the compose setup (issue #39), 2026-11-05, with `airflow/Dockerfile`,
`docker-compose.yml` and `airflow/create_databricks_profile.sh` from that change:

- F35. `make airflow-build` built the image in about 15 s. `airflow/check_timezone.py` passed in
  both Airflow's interpreter and the package's venv, and `energy_lakehouse.ingestion` imports in
  the venv. With `build:` in the shared `x-airflow-common` block, Compose built the same image four
  times, once per Airflow service; with `build:` on `airflow-init` only, a rebuild exports one
  image. The other Airflow services set `pull_policy: never`, so Compose never looks for the
  local-only image in a registry. A clean start (image removed, then `make airflow-up`) built the
  image through `airflow-init` and all four long-running services became healthy, but Compose
  first tried to pull the image for `airflow-init`, which has both `image:` and `build:`, and
  printed "pull access denied for energy-lakehouse-airflow, repository does not exist or may
  require 'docker login'". `airflow-init` now sets `pull_policy: build`, so the image is always
  built and never pulled.
- F36. `make airflow-profile` created a secret for `energy-lakehouse-dev-ingest` with a 90-day
  lifetime (`expire_time` `2027-02-03T18:50:46Z`) and wrote
  `~/.config/energy-lakehouse/airflow.databrickscfg` with mode 600 in a mode-700 directory
  excluded from Time Machine. No secret value was printed.
- F37. `make airflow-up`: `postgres`, `airflow-apiserver`, `airflow-scheduler` and
  `airflow-dag-processor` healthy; `airflow-init` exited 0.
- F38. Inside `airflow-scheduler`, running as `AIRFLOW_UID` set to the host uid, the ingestion CLI
  started by hand loaded profile `energy-lakehouse-dev-ingest` (`host`, `auth_type`, `client_id`,
  `client_secret`) from `/run/energy-lakehouse/databrickscfg`, the read-only mount of the mode-600
  file, and stored `pse/rce-pln/business_date=2026-10-17` with `page-1.json` and `_SUCCESS`; exit
  code 0.
- F39. `docker stats` with the stack running: scheduler 434.1 MiB, apiserver 266.4 MiB,
  dag-processor 162.4 MiB, postgres 43.7 MiB, about 0.9 GiB in total, with Docker limited to
  7.748 GiB.

### Inferences

- I1. The tag without a Python suffix moved to 3.13 (F5), so only the `-python3.12` tag satisfies
  ADR 0001.
- I2. With four ingestion DAGs and one maintainer, the Celery broker, worker and Flower solve no
  problem here. The trimmed stack uses about 0.9 GiB (F39); the full Celery stack was not run, so
  the saving itself was not measured.
- I3. The host's CLI tokens are in the macOS keychain (`auth_storage = secure`, no
  `~/.databricks/`, F11), so they cannot be mounted into a Linux container. A CLI inside the
  container would need its own browser login.
- I4. Free Edition allows a workspace admin to create a service principal and an OAuth secret
  (F25, F27), and the OAuth M2M token exchange works: the `PermissionDenied` in F28 is an
  entitlement check on an authenticated call, not a failed login. This is a Databricks identity
  in the workspace, not an Entra ID app in the university tenant, so it is not what ADR 0003 and
  0004 rule out.
- I7. The service principal got no entitlement from the `users` group (F25, F30), which fits the
  new entitlement behaviour in F32: every workload identity here needs one entitlement assigned
  explicitly. `workspace-consume`, the narrowest of the three by documented scope (F32), is
  enough for the Files API on a Unity Catalog volume (F33), so "cannot create new objects in the
  workspace" does not cover volume files; what the identity can touch is then decided by Unity
  Catalog grants alone. Observed once; Databricks does not document it, so a change in
  entitlement enforcement could break it.
- I5. PSE publishes on Warsaw local time: `his-wlk-cal` appears at 02:52 local in both summer and
  winter, which is 00:52 and 01:52 UTC (F18). `rce-pln` is day-ahead: published between 13:43 and
  14:30 local on the day before `business_date` (F17, five samples).
- I6. Because the IMGW lag varies (F19), one run per hour at a fixed minute loses an hour whenever
  that hour is published late and the next one early: a run at HH:40 misses hour H if H appears at
  H+1:04 and H+1 at H+1:19. Each hour is the newest one for at least 1 h minus the spread of the
  lag, about 15 minutes with the three samples seen.

## Decision

### 1. Airflow version and executor

Options:

1. **Official compose as published: CeleryExecutor** with Redis, a worker and optional Flower.
   - Matches the documentation exactly, so upstream changes are easy to follow.
   - Three containers that four small DAGs do not need (I2); the docs ask for 4 to 8 GB, and
     Docker has 7.7 GiB (F4).
2. **Official compose trimmed to LocalExecutor** (recommended): `postgres`, `airflow-init`,
   `airflow-apiserver`, `airflow-scheduler`, `airflow-dag-processor`; no Redis, worker or Flower.
   - LocalExecutor is the default executor and documented for single-machine installs (F3).
   - Tasks run inside the scheduler container, so a heavy task competes with scheduling. Our
     tasks are HTTP downloads and uploads of at most a few MB each.
   - The triggerer runs deferrable tasks only; none are planned, so it is left out until one is.
     Whether 3.3.2 needs the triggerer for anything else was not checked.
3. **Stay on Airflow 2.x.** No reason found: the project has no Airflow code to migrate.

Version: Airflow 3.3.2, image `apache/airflow:3.3.2-python3.12` (I1), metadata database Postgres 16
as in the official compose. The image runs natively on Apple Silicon (F5). The trimmed stack uses
about 0.9 GiB of Docker's 7.7 GiB (F39).

### 2. Getting our package into the image

Options:

1. **Install into Airflow's environment with Airflow's constraints.**
   - What the image guide recommends (F6).
   - Unsatisfiable today (F8): our lower bounds for `pydantic`, `pydantic-settings` and `tenacity`
     are above Airflow's pins (F7). Lowering them is a dependency change, and the code would then
     run on versions that `uv.lock`, CI and the tests never used.
2. **Install into Airflow's environment without constraints**, at the `uv.lock` versions.
   - Our code runs on tested versions.
   - Airflow runs on versions it was not tested with, including a major `protobuf` change (6 to 7,
     F7). Every Airflow or `uv.lock` update can break the other side.
3. **`_PIP_ADDITIONAL_REQUIREMENTS`.** For quick checks only (F6), reinstalls on every container
   start, and has the same conflict as option 1 or 2.
4. **A separate virtual environment in the image, built from `uv.lock`** (recommended).
   - The Dockerfile copies `pyproject.toml`, `uv.lock` and `src/` and runs `uv sync --locked
     --no-dev` into a fixed path outside Airflow's environment. Shown to work with the image's own
     `uv` (F8). Python is 3.12 in both environments.
   - Exactly the `uv.lock` versions, the same as CI; Airflow keeps its constraints.
   - Tasks reach the package across an interpreter boundary. The preferred way is to run the
     existing CLI (`python -m energy_lakehouse.ingestion`) with the venv's interpreter: it
     already exists, takes plain arguments and exits non-zero on `EnergyLakehouseError`. The
     alternative is `@task.external_python` (the typical setup in F6;
     `apache-airflow-providers-standard` is installed, F5). Either way, arguments cross as plain
     values (strings, dates), never Airflow objects. The preference is confirmed in the DAG pull
     request; neither was tested here.
   - Fits invariant "src never imports airflow": the venv cannot import Airflow (F8).
   - The image holds two environments and is larger; a rebuild is needed after any change in
     `src/`.
5. **A separate image per task** (Docker or Kubernetes operators). Needs the Docker socket or a
   cluster and providers that are not installed; too heavy for this project.

### 3. Databricks authentication without a browser

Options (F9):

1. **`databricks-cli` (U2M) inside the container.** Needs a Linux Databricks CLI in the image and
   a browser login per container; the host's tokens cannot be shared (I3). Rejected.
2. **A personal access token of the maintainer** (`pat`).
   - Works today: tokens are enabled (F14). Simplest setup.
   - A long-lived bearer token with all of the maintainer's rights, a workspace admin (F14).
     Databricks labels PATs legacy (F13). The same token would reach dev and prod.
3. **A Databricks service principal with an OAuth secret** (`oauth-m2m`, recommended).
   - The documented method for unattended workflows (F13); the SDK refreshes short-lived access
     tokens itself from `client_id` and `client_secret`.
   - Created in the workspace by a workspace admin, without the account console (F12, F13). It is
     a Databricks identity, not an Entra ID app in the university tenant (I4).
   - Least privilege: one service principal per environment, each granted only what uploading to
     its own `{env}_raw.landing` volume needs, so a dev run cannot write to prod. Creating the
     service principals and grants belongs in `infra/databricks/`; the exact provider resources
     must be checked against the version in `.terraform.lock.hcl` before use.
   - The secret expires after at most 730 days and is deleted after 90 days without use (F13),
     so a long laptop break means generating a new secret.
   - On Free Edition, creating the service principal, its grants and its secret works without
     the account console (F25-F27). A service principal without entitlements is refused by the
     SCIM `Me` API and by the Files API upload (F28, F30); with `workspace-consume` alone, upload,
     metadata and delete on the volume work (F33, I7).
4. **OIDC token federation** (`env-oidc`, `file-oidc`). Needs an external identity provider
   issuing tokens to the containers; there is none locally. Rejected.

Decision: option 3, confirmed by the spike (F25-F34). On Free Edition, a workspace admin creates
the service principal and its OAuth secret without the account console, and with the
entitlement `workspace-consume` and the grants `USE_CATALOG` on `workspace`, `USE_SCHEMA` on
`{env}_raw` and `READ_VOLUME`, `WRITE_VOLUME` on `{env}_raw.landing`, the service principal runs
every Files API call the ingestion code makes with `oauth-m2m`. Option 2 is not needed.

The dev service principal is `energy-lakehouse-dev-ingest` (F25). It exists with exactly one
entitlement, `workspace-consume`, and no secrets or grants (F34). Terraform imports it in its own
pull request before the compose file (#37); its entitlement and the four grants above are then
managed in `infra/databricks/`, and its secret is generated when the Airflow profile file is
written.

The settings contract stays as it is (F10): `ENERGY_LAKEHOUSE_DATABRICKS_PROFILE` names a profile,
and the profile holds `host`, `client_id` and `client_secret`.

### 4. Where secrets live

Options:

1. **`.env` next to the compose file**, read by Compose variable interpolation and passed into
   containers as environment variables (`DATABRICKS_CLIENT_SECRET` and so on).
   - Already gitignored (F15) and the pattern the official compose expects (F16).
   - Environment variables override the profile (F9), so a stray `DATABRICKS_*` variable
     silently replaces it; values are visible in `docker inspect`.
2. **A separate profile file outside the repository**, mounted read-only into the container that
   runs tasks, with `DATABRICKS_CONFIG_FILE` pointing at it (recommended for Databricks).
   - Keeps the SDK's own mechanism and the existing settings contract (F9, F10).
   - Holds only the Airflow profiles, not the maintainer's U2M profile.
   - The file lives outside the repository, so nothing gitignored is relied on for Databricks
     credentials.
3. **Airflow Connections or Variables** in the metadata database.
   - Encrypted with the Fernet key.
   - The package would need Airflow to read them, or the DAG would have to pass secrets as task
     arguments into the venv. Conflicts with "src never imports airflow". Rejected.
4. **macOS keychain.** Not reachable from Linux containers. Rejected.

Decision:

- Databricks credentials: option 2. The Airflow profile file lives outside the repository with
  file mode 600 and is mounted read-only into `airflow-scheduler` only: with LocalExecutor, tasks
  run in the scheduler (F3), so the API server and the DAG processor never hold the credentials.
  No `DATABRICKS_*` credential variable is set in any container; the scheduler gets only
  `DATABRICKS_CONFIG_FILE`, the path of the mounted file (F38).
- The OAuth secret lives 90 days (F36): the file is plaintext on a laptop, so a stolen copy should
  stop working soon, and a secret unused for 90 days is deleted anyway (F13). It is renewed by
  deleting the old secret and the file and writing a new one.
- Non-secret settings (`ENERGY_LAKEHOUSE_ENVIRONMENT`, `ENERGY_LAKEHOUSE_DATABRICKS_PROFILE`): in
  the `environment` of `airflow-scheduler` in the compose file.
- Airflow's own secrets (Fernet key, JWT secret, admin password, Postgres password): in the
  gitignored `.env`, used only for Compose interpolation. The defaults in the official compose
  (F16) are replaced. `.env.example` gains their names, without values, in the compose pull
  request.

### 5. Schedules

All DAGs use cron schedules with `CronTriggerTimetable` (the Airflow 3 default for cron strings,
F21), so `data_interval_start` equals `data_interval_end`, which is the trigger time in UTC. Times
of day are written in Europe/Warsaw via the timetable's `timezone`, because PSE publishes on Warsaw
time (I5) and DST must move the run with it (F22). No schedule falls between 02:00 and 03:00
local, where the DST gap and fold are.

#### `ingest_pse`: `rce-pln` and `his-wlk-cal`

Options:

1. **One DAG, one run a day at 16:00 Europe/Warsaw, both reports** (recommended).
   - At 16:00 local, `rce-pln` for tomorrow (latest seen 14:30, F17) and `his-wlk-cal` for
     yesterday (02:52, F18) are both published.
   - Matches the planned single file `ingest_pse.py` (F23).
   - `his-wlk-cal` arrives about 13 hours after publication. Accepted in review: this delay is
     fine for the dashboard, so there is one PSE DAG.
   - The 16:00 margin rests on five samples. A late publication fails the `rce-pln` completeness
     check, and task retries cover it; the retry count and delay are set in the DAG pull request.
2. **Two DAGs**, `rce-pln` at 16:00 and `his-wlk-cal` early in the morning.
   - `his-wlk-cal` is fresher, but needs a second DAG file and a change to the planned layout.
3. **`CronDataIntervalTimetable`** so that the data interval is the business day.
   - Works only for `his-wlk-cal`; `rce-pln` is for the day after the run, which no interval
     ending at the trigger time can express. Rejected.

Mapping the data interval to `business_date` (option 1). Let `W` be the calendar date of
`data_interval_end` converted to Europe/Warsaw:

- `rce-pln`: `business_date = W + 1 day`.
- `his-wlk-cal`: `business_date = W - 1 day`.

The conversion and the offsets are a pure function in `src/energy_lakehouse/`, tested on DST days;
the DAG passes `data_interval_end` and nothing else. Examples:

| run (local) | `data_interval_end` (UTC) | `W` | `rce-pln` | `his-wlk-cal` |
|---|---|---|---|---|
| 2026-03-28 16:00 CET | 2026-03-28 15:00 | 2026-03-28 | 2026-03-29 (92 periods) | 2026-03-27 |
| 2026-03-30 16:00 CEST | 2026-03-30 14:00 | 2026-03-30 | 2026-03-31 | 2026-03-29 (92 periods) |
| 2026-10-24 16:00 CEST | 2026-10-24 14:00 | 2026-10-24 | 2026-10-25 (100 periods) | 2026-10-23 |
| 2026-10-26 16:00 CET | 2026-10-26 15:00 | 2026-10-26 | 2026-10-27 | 2026-10-25 (100 periods) |

`catchup=True` from the go-live date: PSE data can be fetched again later, so runs missed while
the laptop was off are created when Airflow starts. How far back a backfill goes and in what
batches is left to the backfill ADR.

#### `ingest_imgw`: current hour

Options:

1. **Hourly at a fixed minute.** Loses hours when the lag varies (I6).
2. **Every 15 minutes** (recommended).
   - Catches every hour as long as each stays the newest for 15 minutes or more (I6).
   - About four runs per hour store the same hour under new `run_id`s; ADR 0005 accepts this.
     Skipping an hour that already has a complete run (as `has_complete_run` does for the
     archive) would remove the copies; that is a separate change to the ingest.
3. **Every 5 minutes.** Safer against a narrower window, at three times the requests and copies.

The data interval is not used: the partition comes from the response (ADR 0005). `catchup=False`
and `max_active_runs=1`: a missed hour cannot be fetched later, so catch-up runs would only fetch
the current hour again. The 15-minute window rests on three lag samples; the stored
`measured_at` values show gaps once the DAG runs, and the interval is revisited then.

#### IMGW archive

The archive needs a different schedule from the current hour, so it is its own DAG. Because
`dag_id` equals the file name (F23), the planned layout gains a file such as
`ingest_imgw_archive.py`.

- Daily at 16:00 Europe/Warsaw, `catchup=False`: each run fetches the current state of each file,
  and an unchanged version stores nothing (ADR 0006), so a missed day costs nothing that the next
  run does not fetch. A version replaced and replaced again between two runs is never seen.
- Files: the newest expected month is the month before the UTC month of `data_interval_end`
  (IMGW hours are UTC, ADR 0005). Each run requests every monthly file from January to that
  month, in the year of that month. In January this is December of the previous year and every
  month before it: the previous year's monthly files are still published and replaced then
  (F20: `2025_12_s.zip` until 2026-01-30). At most 12 files of 1.4 to 1.7 MB a day (F20).
  Station-year files of closed years stay with the backfill DAG (ADR 0006, point 6).
- A 404 is tolerated, with a log line and no failure, only for:
  - the newest expected month, which may not be published yet (around the 5th working day,
    F20);
  - months of a year that has closed, which may have switched to station-year files (ADR 0006,
    I3).

  Any other 404 fails the run. This rule lives in the package, not in the DAG; the DAG passes
  `data_interval_end` and nothing else. It amends ADR 0006 point 5, where every 404 fails, for
  scheduled runs only; a single file requested through the CLI still fails on 404.

### 6. Time zone database in the image

Options:

1. **Use the system tz database of the image** (recommended). Debian's `tzdata` is in the image,
   and `zoneinfo` finds it first (F24); the separate venv finds it too, since `uv.lock` has no
   `tzdata` (F24). Container `TZ` stays unset, so the process clock is UTC; Airflow keeps
   `default_timezone = utc`; every timetable names Europe/Warsaw explicitly.
   - The image does not change after release (F6), so new tz rules arrive with a new Airflow
     image tag. Local runs use macOS's database, which may be a different version.
2. **Add the PyPI `tzdata` package to `uv.lock`.**
   - The same tz version on macOS, CI and in the container.
   - A new dependency, which needs its own ADR, and `zoneinfo` still prefers the system database
     when it exists.
3. **Set `TZ=Europe/Warsaw` in the containers.** The code never relies on the process time zone
   (`zoneinfo` with explicit zones, timezone-aware datetimes), so this changes nothing for us and
   makes logs and `date` output ambiguous. Rejected.

The image build checks `ZoneInfo("Europe/Warsaw")` offsets on both 2026 DST days, as in F24, so a
broken tz database fails the build, not a run.

## Consequences

- Airflow is pinned to `3.3.2-python3.12`. An Airflow upgrade means checking the new tag's
  Python, constraints and tz database again; F5 shows that tag defaults can move.
- Our package and Airflow never share an environment, so `uv.lock` updates and Airflow updates
  are independent. DAG code cannot call package functions in-process.
- `docs/standards.md` changes when the compose file and DAGs land: the `airflow/` entry describes
  the separate venv; the DAG list gains the archive DAG; the Airflow conventions say that business
  dates are derived from `data_interval_end` in Europe/Warsaw by a package function, because
  `CronTriggerTimetable` intervals have zero length.
- With option 3, Terraform manages the service principals and their grants (dev now, prod
  later), and each OAuth secret is renewed at least every 730 days and used at least every 90.
- The local Airflow writes to `dev` (`ENERGY_LAKEHOUSE_ENVIRONMENT=dev`) until the pipeline is
  stable; prod, with its own service principal, comes later in a separate change.
- The spike left no file in raw: the plan was to write one test file to
  `dev_raw.landing/_spike_adr0007/` and delete it, a one-off exception to append-only raw approved
  for this spike only. The first run stopped before the upload and the second had its upload
  refused (F28-F31); the third wrote and deleted exactly one 25-byte file (F33, F34). Raw holds
  no trace of the spike.
- Hours of IMGW current data can still be lost when the laptop is off; that is the known
  limitation from ADR 0003, and the archive remains the source for weather history.
- The entitlement rests on one observation that Databricks does not document (I7). If a later
  run fails with the entitlement `PermissionDenied` from F28, the next candidate is
  `workspace-access`, replacing `workspace-consume` so the identity never holds two.
- Verified by the manual run: the trimmed stack's memory use (F39), and that the mode-600 profile
  file mounted into `airflow-scheduler` alone is readable there with `AIRFLOW_UID` set to the host
  uid and is enough for an upload to `dev_raw` (F38).
- Not verified: that a task run by LocalExecutor, not a CLI started by hand in the container, sees
  the scheduler's mount and environment; how the venv is called from a task (CLI preferred);
  whether 3.3.2 needs the triggerer for anything but deferrable tasks. The first DAG pull request
  checks the first two.

## Open questions

None. Decision 3 was the last open point; it is settled by the spike (F33).

## Amendments

### 2026-11-11: "Not verified" items closed by later operation

- B1. A task run by LocalExecutor sees the scheduler's mount and environment: the scheduled
  `transform` run `scheduled__2026-11-07T15:30:00+00:00` ran its 4 tasks to success as
  `energy-lakehouse-dev-ingest`, which needs the mounted profile file
  (inferred from ADR 0013, amendment 2026-11-07, A2).
- B2. The venv is called through the CLI: every task is a `@task.bash` that runs
  `/opt/energy-lakehouse/venv/bin/python -m energy_lakehouse.ingestion ...` or
  `... -m energy_lakehouse.transform ...` (`airflow/dags/ingestion_defaults.py`,
  `airflow/dags/transform.py`), the form used by the run in B1.
- B3. The triggerer: `docker-compose.yml` has no triggerer service, no DAG uses a deferrable
  operator, and the run in B1 completed without one. Whether Airflow 3.3.2 needs it for
  anything else was not investigated further, because nothing in this project depends on it.

### 2026-12-30: the secrets are not renewed

- C1. Dev: the secret from F36 expires on 2027-02-03 and is not renewed. Airflow is switched off by
  then, and dev is not refreshed any more.
- C2. Prod: the secret for manual prod runs (ADR 0023, B1) was deleted on 2026-12-30, together with
  its profile file. The prod jobs and tables were not deleted.
- C3. To resume, create new secrets: for dev, delete the old secret if it is still listed, remove
  `~/.config/energy-lakehouse/airflow.databrickscfg` and run `make airflow-profile`; for prod, run
  `make airflow-profile PROFILE_ENV=prod`. After a longer break, fill the PSE gaps as in ADR 0013,
  G1 to G7. The scheduled ingest does not return to a closed IMGW year: see
  [the yearly instructions](../imgw-year-end.md) and, for prod, ADR 0025, Consequences.
- C4. Without runs, Databricks may delete the inactive Free Edition account (ADR 0003).

## Sources

All checked 2026-11-05 unless noted.

- https://pypi.org/pypi/apache-airflow/json (F1)
- https://airflow.apache.org/docs/apache-airflow/stable/howto/docker-compose/index.html and
  https://airflow.apache.org/docs/apache-airflow/3.3.2/docker-compose.yaml (F2, F16)
- https://airflow.apache.org/docs/apache-airflow/3.3.2/core-concepts/executor/index.html (F3)
- https://airflow.apache.org/docs/docker-stack/index.html and
  https://airflow.apache.org/docs/docker-stack/build.html (F5, F6)
- https://raw.githubusercontent.com/apache/airflow/constraints-3.3.2/constraints-3.12.txt and
  `/home/airflow/constraints.txt` in the image (F7)
- https://airflow.apache.org/docs/apache-airflow/3.3.2/authoring-and-scheduling/timetable.html
  (F21)
- https://airflow.apache.org/docs/apache-airflow/3.3.2/authoring-and-scheduling/timezone.html
  (F22)
- https://docs.databricks.com/aws/en/getting-started/free-edition-limitations (F12)
- https://docs.databricks.com/aws/en/dev-tools/auth/,
  https://docs.databricks.com/aws/en/dev-tools/auth/oauth-m2m,
  https://docs.databricks.com/aws/en/dev-tools/auth/pat (F13)
- https://docs.databricks.com/aws/en/volumes/privileges (F26) and
  https://docs.databricks.com/aws/en/admin/users-groups/manage-service-principals (F29)
- https://docs.databricks.com/aws/en/security/auth/entitlements and
  https://docs.databricks.com/aws/en/ai-bi/consumers/ (F32)
- `.venv/lib/python3.12/site-packages/databricks/sdk/credentials_provider.py` and `config.py`,
  `databricks-sdk` 0.161.0 (F9); `service/oauth2.py`, `service/catalog.py`, `service/iam.py`
  (request shapes used in the spike)
- `databricks <command> --help` for `service-principals`, `service-principal-secrets-proxy` and
  `grants`, CLI v1.23.0 (F25-F29)
- Commands run on this machine: `docker info`, `docker run` on both Airflow images, Databricks CLI
  read-only calls (F4, F5, F8, F14, F24)
- Manual run on this machine: `make airflow-build`, `make airflow-profile`, `make airflow-up`, the
  ingestion CLI in `airflow-scheduler`, `docker stats`, `docker compose build` (F35-F39)
- [tests/fixtures/README.md](../../tests/fixtures/README.md) and the PSE fixtures (F17, F18, F19),
  [ADR 0005](0005-imgw-current-hour-contract.md), [ADR 0006](0006-imgw-archive-versions.md) (F19,
  F20)
