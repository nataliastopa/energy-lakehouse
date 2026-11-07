from typing import Literal

type Environment = Literal["dev", "prod"]

# infra/databricks/locals.tf and main.tf
CATALOG = "workspace"
VOLUME = "landing"
# Written after all pages; bronze reads only runs that have it.
SUCCESS_MARKER = "_SUCCESS"
RUN_ID_PREFIX = "run_id="
BUSINESS_DATE_PREFIX = "business_date="
MEASURED_AT_PREFIX = "measured_at="
# IMGW archive version: file=/last_modified=/sha256= (ADR 0006).
ARCHIVE_FILE_PREFIX = "file="
LAST_MODIFIED_PREFIX = "last_modified="
SHA256_PREFIX = "sha256="


def build_landing_dir(environment: Environment) -> str:
    return f"/Volumes/{CATALOG}/{environment}_raw/{VOLUME}"
