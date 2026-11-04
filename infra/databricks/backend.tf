# Storage is created by infra/bootstrap.sh. One key holds both dev and prod objects;
# see docs/adr/0004-terraform-state-and-ci.md for why.
terraform {
  backend "azurerm" {
    resource_group_name  = "energylh-shared-rg"
    storage_account_name = "energylhsharedtfstate"
    container_name       = "tfstate"
    key                  = "databricks.tfstate"
    use_azuread_auth     = true
    use_cli              = true
  }
}
