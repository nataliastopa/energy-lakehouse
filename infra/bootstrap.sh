#!/usr/bin/env bash
# Creates the Terraform state storage, the only Azure resource managed outside Terraform
# (see docs/adr/0004-terraform-state-and-ci.md). Safe to re-run: each step checks before
# creating, and account settings are re-applied on every run to undo manual drift.
set -euo pipefail

readonly LOCATION="polandcentral"
readonly RESOURCE_GROUP="energylh-shared-rg"
readonly STORAGE_ACCOUNT="energylhsharedtfstate"
readonly CONTAINER="tfstate"
readonly ROLE="Storage Blob Data Contributor"
readonly SOFT_DELETE_DAYS=7
readonly EXPECTED_SUBSCRIPTION="Azure for Students"
readonly TAGS=(project=energy-lakehouse env=shared)

log() {
  printf '==> %s\n' "$*"
}

die() {
  printf 'error: %s\n' "$*" >&2
  exit 1
}

az account show --only-show-errors --output none \
  || die "not signed in to Azure; run 'az login' first"

subscription_name="$(az account show --query name --output tsv)"
if [[ "$subscription_name" != "$EXPECTED_SUBSCRIPTION" ]]; then
  die "current subscription is '${subscription_name}', expected '${EXPECTED_SUBSCRIPTION}'; select it with 'az account set' and re-run"
fi
log "subscription: ${subscription_name}"

if [[ "$(az group exists --name "$RESOURCE_GROUP")" == "true" ]]; then
  log "resource group ${RESOURCE_GROUP} exists"
else
  log "creating resource group ${RESOURCE_GROUP} in ${LOCATION}"
  az group create \
    --name "$RESOURCE_GROUP" \
    --location "$LOCATION" \
    --tags "${TAGS[@]}" \
    --only-show-errors --output none
fi

log "enforcing resource group tags"
az group update \
  --name "$RESOURCE_GROUP" \
  --tags "${TAGS[@]}" \
  --only-show-errors --output none

account_count="$(az storage account list \
  --resource-group "$RESOURCE_GROUP" \
  --query "length([?name=='${STORAGE_ACCOUNT}'])" \
  --output tsv)"

if [[ "$account_count" == "1" ]]; then
  log "storage account ${STORAGE_ACCOUNT} exists"
else
  # Storage account names are global across Azure; a taken name needs a human decision,
  # not a generated suffix that would silently change the backend address.
  available="$(az storage account check-name \
    --name "$STORAGE_ACCOUNT" \
    --query nameAvailable --output tsv)"
  if [[ "$available" != "true" ]]; then
    reason="$(az storage account check-name \
      --name "$STORAGE_ACCOUNT" \
      --query message --output tsv)"
    die "storage account name ${STORAGE_ACCOUNT} is not available: ${reason}"
  fi
  log "creating storage account ${STORAGE_ACCOUNT}"
  az storage account create \
    --name "$STORAGE_ACCOUNT" \
    --resource-group "$RESOURCE_GROUP" \
    --location "$LOCATION" \
    --kind StorageV2 \
    --sku Standard_LRS \
    --https-only true \
    --min-tls-version TLS1_2 \
    --allow-blob-public-access false \
    --allow-shared-key-access false \
    --tags "${TAGS[@]}" \
    --only-show-errors --output none
fi

log "enforcing account security settings and tags"
az storage account update \
  --name "$STORAGE_ACCOUNT" \
  --resource-group "$RESOURCE_GROUP" \
  --https-only true \
  --min-tls-version TLS1_2 \
  --allow-blob-public-access false \
  --allow-shared-key-access false \
  --tags "${TAGS[@]}" \
  --only-show-errors --output none

log "enforcing blob versioning and soft delete (${SOFT_DELETE_DAYS} days)"
az storage account blob-service-properties update \
  --account-name "$STORAGE_ACCOUNT" \
  --resource-group "$RESOURCE_GROUP" \
  --enable-versioning true \
  --enable-delete-retention true \
  --delete-retention-days "$SOFT_DELETE_DAYS" \
  --enable-container-delete-retention true \
  --container-delete-retention-days "$SOFT_DELETE_DAYS" \
  --only-show-errors --output none

# container-rm goes through the management plane, so it works without account keys and
# without waiting for the data-plane role assignment below to propagate.
container_exists="$(az storage container-rm exists \
  --storage-account "$STORAGE_ACCOUNT" \
  --resource-group "$RESOURCE_GROUP" \
  --name "$CONTAINER" \
  --query exists --output tsv)"

if [[ "$container_exists" == "true" ]]; then
  log "container ${CONTAINER} exists"
else
  log "creating container ${CONTAINER}"
  az storage container-rm create \
    --storage-account "$STORAGE_ACCOUNT" \
    --resource-group "$RESOURCE_GROUP" \
    --name "$CONTAINER" \
    --public-access off \
    --only-show-errors --output none
fi

account_id="$(az storage account show \
  --name "$STORAGE_ACCOUNT" \
  --resource-group "$RESOURCE_GROUP" \
  --query id --output tsv)"
user_object_id="$(az ad signed-in-user show --query id --output tsv)"

assignment_count="$(az role assignment list \
  --assignee-object-id "$user_object_id" \
  --role "$ROLE" \
  --scope "$account_id" \
  --fill-principal-name false \
  --query "length(@)" --output tsv)"

if [[ "$assignment_count" != "0" ]]; then
  log "role '${ROLE}' already assigned to the signed-in user"
else
  log "assigning role '${ROLE}' to the signed-in user"
  az role assignment create \
    --assignee-object-id "$user_object_id" \
    --assignee-principal-type User \
    --role "$ROLE" \
    --scope "$account_id" \
    --only-show-errors --output none
fi

log "done; backend: resource_group_name=${RESOURCE_GROUP} storage_account_name=${STORAGE_ACCOUNT} container_name=${CONTAINER}"
log "a new role assignment can take a few minutes before 'make tf-init' succeeds"
