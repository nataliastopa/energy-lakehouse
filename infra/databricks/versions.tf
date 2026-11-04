terraform {
  required_version = "1.17.1"

  required_providers {
    databricks = {
      source  = "databricks/databricks"
      version = "1.141.0"
    }
  }
}
