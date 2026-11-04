variable "databricks_profile" {
  description = "Databricks CLI profile in ~/.databrickscfg used to authenticate; credentials stay outside the repo."
  type        = string
  default     = "energy-lakehouse"
}
