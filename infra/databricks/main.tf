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
  # The narrowest entitlement, as for the ingest principal (ADR 0007, F33); what it can touch is
  # decided by the Unity Catalog grants below.
  workspace_consume = true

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
