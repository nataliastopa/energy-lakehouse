variable "databricks_profile" {
  description = "Databricks CLI profile in ~/.databrickscfg used to authenticate; credentials stay outside the repo."
  type        = string
  default     = "energy-lakehouse"
}

variable "databricks_account_id" {
  description = "Databricks account of the workspace (account_id in `databricks auth describe`); set in terraform.tfvars, see terraform.tfvars.example."
  type        = string

  validation {
    condition     = can(regex("^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$", var.databricks_account_id))
    error_message = "databricks_account_id must be a lowercase UUID."
  }
}
