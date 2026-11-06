from typing import Literal

type Environment = Literal["dev", "prod"]

# infra/databricks/locals.tf and main.tf
CATALOG = "workspace"
VOLUME = "landing"
# Written after all pages; bronze reads only runs that have it.
SUCCESS_MARKER = "_SUCCESS"
RUN_ID_PREFIX = "run_id="
BUSINESS_DATE_PREFIX = "business_date="


def build_landing_dir(environment: Environment) -> str:
    return f"/Volumes/{CATALOG}/{environment}_raw/{VOLUME}"
