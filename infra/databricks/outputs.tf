output "schema_full_names" {
  description = "Full names of the layer schemas, keyed by {env}_{layer}."
  value       = { for key, schema in databricks_schema.layer : key => schema.id }
}

output "volume_full_names" {
  description = "Full names of the landing volumes, keyed by environment."
  value       = { for env, volume in databricks_volume.landing : env => volume.id }
}

output "ingest_service_principal_application_ids" {
  description = "Application IDs (OAuth client_id) of the ingest service principals, keyed by environment."
  value       = { for env, sp in databricks_service_principal.ingest : env => sp.application_id }
}

output "transform_service_principal_application_ids" {
  description = "Application IDs of the transform service principals, the bundle's run_as, keyed by environment."
  value       = { for env, sp in databricks_service_principal.transform : env => sp.application_id }
}
