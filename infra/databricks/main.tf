resource "databricks_schema" "layer" {
  for_each = local.schemas

  catalog_name = local.catalog
  name         = each.key
  comment      = "${each.value.env}: ${local.layer_comments[each.value.layer]}"
}

resource "databricks_volume" "landing" {
  for_each = local.environments

  catalog_name = local.catalog
  schema_name  = databricks_schema.layer["${each.key}_raw"].name
  name         = "landing"
  volume_type  = "MANAGED"
  comment      = "Landing zone for raw files uploaded by Airflow (ADR 0003)."
}

# Created by hand in the ADR 0007 spike, so it is imported rather than created.
import {
  for_each = local.ingest_service_principal_ids
  to       = databricks_service_principal.ingest[each.key]
  id       = each.value
}

resource "databricks_service_principal" "ingest" {
  for_each = local.ingest_service_principal_ids

  display_name = "energy-lakehouse-${each.key}-ingest"
  # The narrowest entitlement that lets the Files API reach a volume (ADR 0007, F33).
  workspace_consume = true

  # Recreating it gives it a new applicationId, which breaks the Airflow profile file (ADR 0007,
  # decision 3).
  lifecycle {
    prevent_destroy = true
  }
}

# databricks_grant, not databricks_grants: it manages only this principal's privileges, so the
# workspace users group keeps its USE_CATALOG on the catalog.
resource "databricks_grant" "ingest_catalog" {
  for_each = local.ingest_service_principal_ids

  catalog    = local.catalog
  principal  = databricks_service_principal.ingest[each.key].application_id
  privileges = ["USE_CATALOG"]
}

resource "databricks_grant" "ingest_schema" {
  for_each = local.ingest_service_principal_ids

  schema     = databricks_schema.layer["${each.key}_raw"].id
  principal  = databricks_service_principal.ingest[each.key].application_id
  privileges = ["USE_SCHEMA"]
}

resource "databricks_grant" "ingest_volume" {
  for_each = local.ingest_service_principal_ids

  volume     = databricks_volume.landing[each.key].id
  principal  = databricks_service_principal.ingest[each.key].application_id
  privileges = ["READ_VOLUME", "WRITE_VOLUME"]
}

resource "databricks_service_principal" "transform" {
  for_each = local.transform_environments

  display_name = "energy-lakehouse-${each.key}-transform"
  # workspace-consume was enough for the Files API (ADR 0007, F33), but a job run as this
  # principal failed with "does not have access to Databricks Workspace" (run <id>,
  # 2026-11-06). Workspace access "grants access to core workspace features such as notebooks,
  # jobs, models, and pipelines" (https://docs.databricks.com/aws/en/security/auth/entitlements);
  # the provider cannot combine it with workspace_consume (provider v1.141.0,
  # docs/resources/service_principal.md). Data access still comes only from the Unity Catalog
  # grants below.
  workspace_access = true
  # The gold job's dbt task failed to open a session on the SQL warehouse: "This API is disabled
  # for users without the databricks-sql-access or workspace-consume entitlements" (403,
  # OpenSession, ADR 0015 amendment). workspace_consume cannot be combined with this or with
  # workspace_access (provider v1.141.0, docs/resources/service_principal.md).
  databricks_sql_access = true

  # Recreating it gives it a new applicationId, which the bundle's run_as references (ADR 0011).
  lifecycle {
    prevent_destroy = true
  }
}

resource "databricks_grant" "transform_catalog" {
  for_each = local.transform_environments

  catalog    = local.catalog
  principal  = databricks_service_principal.transform[each.key].application_id
  privileges = ["USE_CATALOG"]
}

resource "databricks_grant" "transform_raw_schema" {
  for_each = local.transform_environments

  schema     = databricks_schema.layer["${each.key}_raw"].id
  principal  = databricks_service_principal.transform[each.key].application_id
  privileges = ["USE_SCHEMA"]
}

# Read only: raw is append-only and written by the ingest principal alone.
resource "databricks_grant" "transform_raw_volume" {
  for_each = local.transform_environments

  volume     = databricks_volume.landing[each.key].id
  principal  = databricks_service_principal.transform[each.key].application_id
  privileges = ["READ_VOLUME"]
}

# SELECT because MERGE reads the target table, and MODIFY requires it (ADR 0011, F7).
resource "databricks_grant" "transform_layer_schema" {
  for_each = local.transform_layer_schemas

  schema     = databricks_schema.layer[each.key].id
  principal  = databricks_service_principal.transform[each.value].application_id
  privileges = ["USE_SCHEMA", "CREATE_TABLE", "SELECT", "MODIFY"]
}

# The admin who runs make tf-apply and bundle deploy.
data "databricks_current_user" "admin" {}

# Dev only: lets the admin check job results independently of the job's own logs, since the
# tables are owned by the transform principal and schema ownership gives no SELECT on them
# (ADR 0011, amendment). Prod gets no such grant.
resource "databricks_grant" "admin_dev_layer_schema" {
  for_each = toset(["dev_bronze", "dev_silver", "dev_gold"])

  schema     = databricks_schema.layer[each.key].id
  principal  = data.databricks_current_user.admin.user_name
  privileges = ["USE_SCHEMA", "SELECT"]
}

# Authoritative: it replaces the whole rule set of the principal, so every rule found before
# Terraform managed it is repeated here, or applying would remove it.
resource "databricks_access_control_rule_set" "transform" {
  for_each = local.transform_environments

  name = "accounts/${local.account_id}/servicePrincipals/${databricks_service_principal.transform[each.key].application_id}/ruleSets/default"

  # Present before Terraform: the creator of a service principal becomes its manager. Kept so
  # the admin can still manage it.
  grant_rules {
    principals = [data.databricks_current_user.admin.acl_principal_id]
    role       = "roles/servicePrincipal.manager"
  }

  # A job's run_as needs its deployer to hold this role on the principal (403 on the first
  # bundle deploy, ADR 0011).
  grant_rules {
    principals = [data.databricks_current_user.admin.acl_principal_id]
    role       = "roles/servicePrincipal.user"
  }
}
