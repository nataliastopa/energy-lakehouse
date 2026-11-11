#!/usr/bin/env bash
# Creates an OAuth secret for the ingest service principal of one environment and writes its
# Databricks profile file. dev: the file docker-compose.yml mounts into airflow-scheduler
# (docs/adr/0007-airflow-runtime.md, decisions 3 and 4). prod: the file `make prod-run` uses on
# the host (docs/adr/0023-prod-release.md, amendment 2026-11-11). The secret goes from the CLI
# response straight into the file and is never printed; never add --debug to the CLI calls below,
# it logs response bodies.
#
# Usage: create_databricks_profile.sh dev|prod
#
# Renewal: delete the old secret with `databricks service-principal-secrets-proxy delete`, remove
# the file, and run this script again. It refuses to overwrite an existing file.
#
# Needs `az login` (Terraform state is in Azure) and the admin profile in ~/.databrickscfg.
set -euo pipefail

readonly ADMIN_PROFILE="energy-lakehouse"
readonly PROFILE_DIR="${HOME}/.config/energy-lakehouse"
# 90 days. Databricks allows up to 730 and deletes a secret unused for 90 (ADR 0007, F13); the file
# is plaintext on a laptop, so a stolen copy should stop working soon. Same format as the spike (F27).
readonly SECRET_LIFETIME="7776000s"

reserved_file=""
secret_created=""
secret_id=""
scim_id=""

log() {
  printf '==> %s\n' "$*"
}

warn() {
  printf 'warning: %s\n' "$*" >&2
}

die() {
  printf 'error: %s\n' "$*" >&2
  exit 1
}

cleanup() {
  local status=$?
  if ((status == 0)); then
    return
  fi
  if [[ -n "$reserved_file" ]]; then
    rm -f "$reserved_file"
  fi
  if [[ -n "$secret_created" ]]; then
    if [[ -n "$secret_id" ]]; then
      printf 'error: a secret was created but not saved; delete it with:\n' >&2
      printf '  databricks service-principal-secrets-proxy delete %s %s -p %s\n' \
        "$scim_id" "$secret_id" "$ADMIN_PROFILE" >&2
    else
      printf 'error: a secret was created but not saved; find and delete it with:\n' >&2
      printf '  databricks service-principal-secrets-proxy list %s -p %s\n' \
        "$scim_id" "$ADMIN_PROFILE" >&2
    fi
  fi
}
trap cleanup EXIT

case "${1:-}" in
  dev) readonly PROFILE_FILE="${PROFILE_DIR}/airflow.databrickscfg" ;;
  prod) readonly PROFILE_FILE="${PROFILE_DIR}/prod.databrickscfg" ;;
  *) die "usage: $0 dev|prod" ;;
esac
readonly ENVIRONMENT="$1"
readonly PROFILE_NAME="energy-lakehouse-${ENVIRONMENT}-ingest"

cd "$(dirname "${BASH_SOURCE[0]}")/.."

for tool in databricks jq terraform; do
  command -v "$tool" >/dev/null || die "'${tool}' not found on PATH"
done

# Checked before any lookup so that a renewal without removing the old file fails fast; the
# noclobber reservation below is what actually guarantees no overwrite.
[[ -e "$PROFILE_FILE" ]] \
  && die "${PROFILE_FILE} exists; delete its secret and the file first to renew"

client_id="$(terraform -chdir=infra/databricks output -json ingest_service_principal_application_ids \
  | jq -er --arg env "$ENVIRONMENT" '.[$env]')" \
  || die "no ${ENVIRONMENT} application id in the Terraform output; run 'az login' and 'make tf-init'"
log "client_id: ${client_id}"

# The secret API takes the numeric SCIM id, not the applicationId (ADR 0007, F27).
scim_id="$(databricks service-principals list -p "$ADMIN_PROFILE" -o json \
  | jq -er --arg app "$client_id" '
      [.[] | select(.applicationId == $app)]
      | if length == 1 then .[0].id
        else error("expected one service principal with applicationId \($app), found \(length)")
        end')"
log "service principal id: ${scim_id}"

# auth describe omits sensitive fields unless --sensitive is passed.
host="$(databricks auth describe -p "$ADMIN_PROFILE" -o json \
  | jq -er 'select(.status == "success") | .details.host')" \
  || die "could not read the host of profile ${ADMIN_PROFILE}"
log "host: ${host}"

umask 077
mkdir -p "$PROFILE_DIR"
chmod 700 "$PROFILE_DIR"
if command -v tmutil >/dev/null && tmutil addexclusion "$PROFILE_DIR"; then
  log "excluded ${PROFILE_DIR} from Time Machine"
else
  warn "could not exclude ${PROFILE_DIR} from Time Machine; continuing"
fi

# noclobber makes the redirect fail if the file appeared in the meantime, before any secret exists.
set -o noclobber
: >"$PROFILE_FILE" || die "${PROFILE_FILE} exists; delete its secret and the file first to renew"
set +o noclobber
reserved_file="$PROFILE_FILE"

# Held only in this variable: never an argument of another process, never echoed.
response="$(databricks service-principal-secrets-proxy create "$scim_id" \
  --lifetime "$SECRET_LIFETIME" -p "$ADMIN_PROFILE" -o json)"
secret_created="yes"
secret_id="$(printf '%s' "$response" | jq -er '.id')"
expire_time="$(printf '%s' "$response" | jq -er '.expire_time')"

printf '%s' "$response" | jq -er \
  --arg profile "$PROFILE_NAME" \
  --arg host "$host" \
  --arg client_id "$client_id" \
  '"[\($profile)]
host = \($host)
auth_type = oauth-m2m
client_id = \($client_id)
client_secret = \(.secret // error("the response has no secret"))"' \
  >>"$PROFILE_FILE"
unset response

reserved_file=""
secret_created=""
log "wrote ${PROFILE_FILE} (profile ${PROFILE_NAME})"
log "secret ${secret_id} expires ${expire_time}"
