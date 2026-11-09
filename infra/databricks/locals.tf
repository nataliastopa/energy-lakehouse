locals {
  # Free Edition has a single catalog, so environments are separated by schema prefix.
  catalog      = "workspace"
  environments = toset(["dev", "prod"])

  # Databricks account of the workspace, from `databricks auth describe -p energy-lakehouse`
  # (account_id in ~/.databrickscfg); confirmed by reading a rule set under it on 2026-11-06.
  account_id = "<id>"

  layer_comments = {
    raw    = "Raw PSE and IMGW API responses as files in the landing volume. Append-only."
    bronze = "Raw files loaded into Delta tables with explicit schemas."
    silver = "Cleaned, deduplicated and typed data; timestamps in UTC."
    gold   = "dbt star schema (facts and dimensions) and marts for the dashboard."
  }

  # SCIM ids of the existing ingest service principals; prod gets its own in a later change
  # (docs/adr/0007-airflow-runtime.md, decision 3).
  ingest_service_principal_ids = {
    dev = "<id>"
  }

  # Run-as identity of the bronze, silver and gold jobs; prod gets its own in a later change
  # (docs/adr/0011-databricks-job-deployment.md).
  transform_environments = toset(["dev"])

  transform_layers = toset(["bronze", "silver", "gold"])

  transform_layer_schemas = {
    for pair in setproduct(local.transform_environments, local.transform_layers) :
    "${pair[0]}_${pair[1]}" => pair[0]
  }

  schemas = {
    for pair in setproduct(local.environments, keys(local.layer_comments)) :
    "${pair[0]}_${pair[1]}" => {
      env   = pair[0]
      layer = pair[1]
    }
  }
}
