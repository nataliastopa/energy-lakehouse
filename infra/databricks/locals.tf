locals {
  # Free Edition has a single catalog, so environments are separated by schema prefix.
  catalog      = "workspace"
  environments = toset(["dev", "prod"])

  layer_comments = {
    raw    = "Raw PSE and IMGW API responses as files in the landing volume. Append-only."
    bronze = "Raw files loaded into Delta tables with explicit schemas."
    silver = "Cleaned, deduplicated and typed data; timestamps in UTC."
    gold   = "dbt star schema (facts and dimensions) and marts for the dashboard."
  }

  transform_layers = toset(["bronze", "silver", "gold"])

  transform_layer_schemas = {
    for pair in setproduct(local.environments, local.transform_layers) :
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
