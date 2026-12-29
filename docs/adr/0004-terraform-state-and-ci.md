# 0004. Terraform state and CI

## Status

Accepted (amended 2026-12-29)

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

## Amendments

### 2026-12-29: DAG tests in CI

- A1. The job `airflow` in `.github/workflows/ci.yml` builds the Airflow image and runs the DAG
  tests on every pull request and every push to `main`. It holds no credentials: the values that
  `docker-compose.yml` requires are placeholders, and the tests use no database.
- A2. No path filter. The image and its tests depend on `airflow/`, `src/`, `docker-compose.yml`,
  `.dockerignore`, `pyproject.toml`, `uv.lock` and `README.md` (the package build reads it), which
  45 of the last 60 commits on `main` (up to #130) touched, so a filter would skip only about
  25% of the runs. A workflow skipped by a path filter also leaves its required check pending,
  which
  [blocks the merge](https://docs.github.com/en/pull-requests/how-tos/merge-and-close-pull-requests/troubleshooting-required-status-checks).
- A3. A separate job, not steps in `checks`: it runs in parallel, so the image build does not
  lengthen `checks`.
- A4. DAG files and DAG tests stay outside mypy. Airflow 3.3.2 declares `skip_on_exit_code` of
  `@task.bash` as `int`, although its documentation and operator also accept `None`, which every
  task here uses. Checking them would need an ignore for each task and a second environment with
  Airflow; the DAG tests check that code instead.
- A5. Measured on 2026-12-29 in one run, the first on GitHub (#132): `airflow` took 65 s, of which
  54 s built the image and 7 s ran the 20 tests; `checks` took 358 s in parallel.
- A6. Estimate from that run, while the repository is private: GitHub
  [rounds each job up to a whole minute](https://docs.github.com/en/billing/concepts/product-billing/github-actions),
  so `airflow` adds 2 minutes to the 6 of `checks`. At the pace of November 2026 (108 runs) that is
  216 more minutes a month, 864 in total, of the about 2,000 that the Free plan covers.
- A7. If `airflow` takes more than 4 minutes, add an image cache or skip the job with a job-level
  `if`, which reports success and does not block the merge; not a workflow path filter (A2).
