# 0003. Raw storage location

## Status

Accepted (amended 2026-12-28)

Identifiers redacted before publication (2026-11-11).

## Date

2026-11-04

## Context

AGENTS.md described the pipeline as PSE and IMGW APIs -> ADLS (raw) -> Databricks. Issue #11 tested
whether our Databricks workspace can read ADLS Gen2 at all. Test resources were temporary and have
been deleted.

Environment:

- The workspace is Databricks Free Edition. `databricks metastores summary` reports `cloud: aws`,
  `region: us-east-2`. Free Edition offers only serverless compute, and "outbound internet access is
  restricted to a limited set of trusted domains"; the list of domains is not published.
  Source: https://docs.databricks.com/aws/en/getting-started/free-edition-limitations
- On Databricks on AWS, Unity Catalog storage credentials are documented only for AWS IAM roles (S3)
  and Cloudflare R2 API tokens. Azure managed identity credentials are documented only for Azure
  Databricks. Sources:
  https://docs.databricks.com/aws/en/connect/unity-catalog/cloud-storage/storage-credentials,
  https://docs.databricks.com/aws/en/sql/language-manual/sql-ref-storage-credentials,
  https://learn.microsoft.com/en-us/azure/databricks/connect/unity-catalog/cloud-storage/external-locations-adls
- Our user has `CREATE_STORAGE_CREDENTIAL` and `CREATE_EXTERNAL_LOCATION` on the metastore, so
  privileges were not the limiting factor.
- The Azure subscription ("Azure for Students") and its directory belong to the university tenant.
  The subscription allows deployments only in `italynorth`, `polandcentral`,
  `belgiumcentral`, `swedencentral` and `germanywestcentral`. The tenant's authorization policy has
  `defaultUserRolePermissions.allowedToCreateApps = true`; creating an app registration was not
  attempted.

Test: an ADLS Gen2 account in `polandcentral` (hierarchical namespace, Standard LRS) held a 3-row
CSV. A serverless notebook (Spark 4.2.0) tried to read it four ways:

| Test | Method | Result |
|---|---|---|
| A | `dbutils.fs.ls` and `spark.read` on `abfss://`, no credentials | Failed: `InvalidConfigurationValueException`, "Invalid configuration value detected for fs.azure.account.key" |
| B | `abfss://` with a SAS set via `spark.conf.set` (`FixedSASTokenProvider`) | `fs.azure.account.auth.type.*` and `fs.azure.sas.token.provider.type.*` failed with `CONFIG_NOT_AVAILABLE.WITHOUT_SUGGESTION` ("Configuration ... is not available"). The `fs.azure.sas.fixed.token.*` result was not observed. The read then failed with the same error as A. |
| C | `pandas.read_csv` over HTTPS to `*.blob.core.windows.net` with a read-only container SAS | OK: 3 rows; `spark.createDataFrame` with an explicit schema worked |
| D | Same CSV uploaded with `databricks fs cp` to a managed Unity Catalog volume, read with `spark.read` | OK: file listed (54 bytes), 3 rows |

So on this workspace Spark cannot read ADLS directly: Unity Catalog has no Azure credential type
here, and serverless rejects session-level `fs.azure.*` configuration. HTTPS from Python on the
driver reached Azure Blob Storage. A Unity Catalog volume worked without any external credential.

The Databricks SDK and Azure SDK are not dependencies of this project (not in `uv.lock`).

### Options considered

1. **Raw in a Unity Catalog volume**, uploaded by Airflow with the Databricks SDK. (Chosen.)
   - Spark reads raw directly with explicit schemas, as in test D. No external credential is
     needed inside Databricks.
   - Raw lives in Databricks-managed storage, inside the Free Edition account. Its lifetime and
     limits are tied to that account, and raw is not available to tools outside Databricks without
     going through Databricks.
   - Airflow needs a Databricks token and the Databricks SDK as a new dependency.
   - The ADLS step in the documented architecture (AGENTS.md) would be replaced.

2. **Raw in ADLS**, pulled into Databricks over HTTPS from Python, as in test C.
   - Keeps the documented architecture and keeps raw outside Databricks, in our own Azure storage.
   - Airflow also needs a write credential for ADLS, and uploading from Python needs a client
     library that is not yet a dependency.
   - Needs a stored credential in a Databricks secret scope: either a SAS, which expires and needs a
     rotation process, or a service principal, which would be created in the university tenant.
   - The read runs in Python on the driver, not through Spark's file readers, so the pull job needs
     its own listing and download logic and its own handling of files that do not fit in memory.
   - Depends on `*.blob.core.windows.net` staying reachable; Free Edition does not publish its list
     of allowed domains.
   - Raw data crosses from Azure (EU) to AWS (us-east-2) on every read.

3. **Raw written to both** the volume and ADLS.
   - Databricks reads from the volume as in option 1; ADLS holds an independent copy outside
     Databricks.
   - Every run writes twice. The two copies can diverge, so one must be declared the source of
     truth and append-only and idempotency rules must hold for both.
   - Carries the dependencies and credentials of options 1 and 2 together.

## Decision

Raw files are stored in a Unity Catalog managed volume, one per environment. Airflow uploads them
with the Databricks SDK. Databricks never reads Azure storage.

## Consequences

- No Azure storage credential is stored in Databricks, and there is no token to rotate.
- Azure is used only for the Terraform state backend.
- Raw data lives inside the Databricks Free Edition workspace. Free Edition can delete inactive
  accounts ("Databricks may delete Free Edition accounts that are inactive for a prolonged period."
  Source: https://docs.databricks.com/aws/en/getting-started/free-edition-limitations), so raw is
  not a permanent archive. PSE data and the IMGW archive can be re-downloaded;
  IMGW current-hour API snapshots cannot, so for weather the archive is the source for history.
- On a paid Azure Databricks workspace, an ADLS external location would be the standard choice;
  revisit this decision if the project moves there.

## Amendments

### 2026-12-28: manual backup of dev raw

Raw had no copy outside Databricks. The IMGW current-hour snapshots, and archive versions that IMGW
has since replaced (ADR 0006), cannot be downloaded again.

Decision: copy all of dev raw to the laptop by hand, into a new dated directory each time. Prod is
left out: it holds no current-hour snapshots. Backups stay outside the repository, and a second
copy of the `.tar.gz` belongs outside the laptop. Make a new copy weekly while Airflow runs, and
before risky infrastructure changes.

Copy, on macOS, with the ingest DAGs paused so that raw does not change. This only reads from
Databricks:

```sh
SRC=dbfs:/Volumes/workspace/dev_raw/landing
NAME="raw-dev-$(date +%F)"
mkdir -p ~/backups/energy-lakehouse && cd ~/backups/energy-lakehouse
for report in pse/his-wlk-cal pse/rce-pln imgw/synop imgw/synop_archive; do
  mkdir -p "$NAME/$report"
  databricks fs cp -r "$SRC/$report" "$NAME/$report" -p energy-lakehouse || break
done
find "$NAME" -type f | wc -l
```

Check it before packing. An interrupted copy can leave a truncated file, and `_SUCCESS` only shows
that the upload to Databricks was complete. The file count must not be lower than in the previous
backup (2026-12-28: 3766 files). Then run the loop again with `NAME="$NAME-check"` and compare the
two directories with `diff -r`; no output means they are identical. On a difference, start again in
a new directory.

Pack the first directory, with `NAME` set back to it. `COPYFILE_DISABLE=1` keeps the macOS `._*`
files out of the archive:

```sh
(cd "$NAME" && find . -type f ! -name SHA256SUMS -print0 | sort -z | xargs -0 shasum -a 256 > SHA256SUMS)
COPYFILE_DISABLE=1 tar -czf "$NAME.tar.gz" "$NAME"
shasum -a 256 "$NAME.tar.gz" > "$NAME.tar.gz.sha256"
```

Restore to a new Databricks account. Not tested, because it needs a second account:

1. Set `NAME` to the backup, check it with `shasum -a 256 -c "$NAME.tar.gz.sha256"`, unpack it and
   run `shasum -a 256 -c SHA256SUMS` in the unpacked directory.
2. Point the CLI profile `energy-lakehouse` at the new workspace and set the new
   `databricks_account_id` in `terraform.tfvars`.
3. The old Terraform state describes the deleted account, so set a new `key` in
   `infra/databricks/backend.tf` and run
   `terraform -chdir=infra/databricks init -reconfigure -lockfile=readonly`. Do not use
   `-migrate-state`: it copies the old state to the new key. Then `make tf-plan` and
   `make tf-apply`.
4. Keep Airflow and the Databricks jobs off until the upload is checked: `_SUCCESS` can arrive
   before the data files, and bronze would treat that run as complete. Copy each of the four
   directories back to the same path with `databricks fs cp -r`, download the result and compare it
   with the backup using `diff -r`.
5. Deploy the bundle and load the tables in manual mode, in batches because of the compute quota
   (ADR 0012). `synop_archive` takes no dates; the silver `synop` range must start at the oldest
   archive file. Then load gold.
6. Remove `~/.config/energy-lakehouse/airflow.databrickscfg`, which holds the old account's secret,
   and run `make airflow-profile`. Fetch PSE from the last business date in the backup on with
   `make airflow-ingest-pse RUN_TIME=...`, one day at a time: a backfill skips runs that already
   succeeded (ADR 0009, F8).
