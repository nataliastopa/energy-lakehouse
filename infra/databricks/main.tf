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
