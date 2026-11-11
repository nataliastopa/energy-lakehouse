# 0004. Terraform state and CI

## Status

Accepted

Identifiers redacted before publication (2026-11-11).

## Date

2026-11-04

## Context

Databricks objects (schemas, volumes, secret scopes; jobs are deployed with Databricks Asset Bundles) will be managed with Terraform in
`infra/databricks/`. Terraform needs a state file before the first resource is written, and
the state must survive a lost laptop and must not be edited by two runs at once.

Environment:

- Per ADR 0003, Azure is used only for the Terraform state backend. The Azure subscription
  ("Azure for Students") and its directory belong to the university tenant. Deployments are
  allowed only in a fixed list of regions, which includes `polandcentral`.
- ADR 0003 rejected creating a service principal in the university tenant. Without one, CI has no
  identity that can read the state or call Databricks, so CI cannot run `terraform plan`.
- The project has one maintainer, who signs in to Azure with `az login`.
- The Terraform `azurerm` backend supports Entra ID authentication to blob storage
  (`use_azuread_auth`), so state access does not need storage account keys. It locks state with
  blob leases.
- The `terraform_validate` hook of pre-commit-terraform (v1.109.4, pinned in
  `.pre-commit-config.yaml`) runs `terraform init -backend=false` before `terraform validate`
  (`hooks/_common.sh`), so it does not contact the backend.

### Options considered

1. **Azure Blob Storage, created by a bootstrap script.** (Chosen.)
   - The storage account cannot hold the state that describes itself, so it is created outside
     Terraform by `infra/bootstrap.sh` with the Azure CLI. It is the only Azure resource managed
     this way.
   - Access is through Entra ID only: shared-key access is disabled and the signed-in user gets
     the Storage Blob Data Contributor role on the account. There are no keys to leak or rotate.
   - Blob versioning and soft delete keep earlier state versions recoverable.
   - Depends on the university tenant and the Students subscription.
2. **HCP Terraform free tier.**
   - Independent of the university account; the state would survive losing access to the
     tenant.
   - Adds another external account and an API token. A token in CI would allow remote plans, but
     the Databricks provider would still need credentials stored in HCP Terraform.
   - Puts state with a third party instead of next to the rest of the project's Azure resources.
3. **Local state.**
   - No setup and no cloud dependency.
   - The state exists only on one disk. Losing it means re-importing every resource, and there is
     no locking.

## Decision

Terraform state is stored in Azure Blob Storage: resource group `energylh-shared-rg`, storage
account `energylhsharedtfstate`, container `tfstate`, in `polandcentral`, created by
`infra/bootstrap.sh`. The backend authenticates with Entra ID (`use_azuread_auth`); shared-key
access on the account is disabled.

`terraform plan` and `terraform apply` run only locally after `az login` (`make tf-init`,
`make tf-plan`, `make tf-apply`). CI holds no Azure or Databricks credentials and runs only
`terraform fmt` and `terraform validate` without a backend.

`infra/databricks/` uses a single state key, `databricks.tfstate`, for both dev and prod objects.

## Consequences

- The state is tied to the university tenant and the Students subscription. If access to either
  ends, the state must be moved (for example to option 2) before then, or the resources must be
  re-imported.
- Only someone with the Storage Blob Data Contributor role on the account can plan or apply. Today
  that is one person; adding another needs a role assignment, not a shared key.
- CI does not catch errors that only appear in a plan (provider API errors, permission problems,
  drift). Those surface only when the plan runs locally.
- The single state key is a deliberate trade-off: dev and prod are planned and applied together,
  so one plan shows both and there is one backend to manage. A change to dev cannot be applied
  without also applying any pending prod change, and a broken state affects both environments.
  Revisit this if the environments need to be changed independently.
- `infra/bootstrap.sh` is the only place the storage account settings are defined. It re-applies
  them on every run, so re-running it corrects manual changes made in the portal.
