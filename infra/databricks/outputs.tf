output "schema_full_names" {
  description = "Full names of the layer schemas, keyed by {env}_{layer}."
  value       = { for key, schema in databricks_schema.layer : key => schema.id }
}

output "volume_full_names" {
  description = "Full names of the landing volumes, keyed by environment."
  value       = { for env, volume in databricks_volume.landing : env => volume.id }
}
