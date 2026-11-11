# 0003. Raw storage location

## Status

Accepted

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
