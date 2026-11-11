.PHONY: lint test tf-init tf-plan tf-apply airflow-build airflow-up airflow-down airflow-profile airflow-test \
	airflow-backfill-pse airflow-backfill-pse-dry-run check-backfill-range airflow-ingest-pse \
	check-run-time dbt-parse check-prod-profile prod-ingest prod-transform prod-run

TF := terraform -chdir=infra/databricks

# dbt runs from an ephemeral uvx environment, outside uv.lock (ADR 0015). Both versions change
# together with the dbt-databricks and dbt-core pins in resources/gold.yml.
DBT_DATABRICKS_VERSION := 1.12.8
DBT_CORE_VERSION := 1.12.5
DBT := uvx --from dbt-databricks==$(DBT_DATABRICKS_VERSION) --with dbt-core==$(DBT_CORE_VERSION) dbt

# Pins local Spark tests to JDK 17 (ADR 0010) on macOS; on Linux CI setup-java sets JAVA_HOME.
JDK17_HOME := $(shell /usr/libexec/java_home -v 17 2>/dev/null)
ifneq ($(JDK17_HOME),)
export JAVA_HOME := $(JDK17_HOME)
endif

lint:
	uv run ruff check .
	uv run ruff format --check .
	uv run mypy

test:
	uv run pytest

# Parse renders the profile but opens no connection, so placeholders stand in for the
# credentials; deps downloads the packages from dbt Hub.
dbt-parse:
	cd dbt && DBT_HOST=parse.invalid DBT_HTTP_PATH=unused DBT_ACCESS_TOKEN=unused \
		ENERGY_LAKEHOUSE_ENVIRONMENT=dev \
		sh -c '$(DBT) deps --profiles-dir . && $(DBT) parse --profiles-dir . --vars "{environment: dev}"'

# Local only, after az login; CI never touches the backend (ADR 0004).
tf-init:
	$(TF) init -lockfile=readonly

tf-plan:
	$(TF) plan -out=tfplan

tf-apply:
	$(TF) apply tfplan

# Local Airflow (ADR 0007). Secrets for compose come from .env; see .env.example.
airflow-build:
	docker compose build

airflow-up:
	docker compose up -d

# DAG tests need Airflow, which only the image has. The DAG processor parses DAGs like this and,
# unlike the scheduler, mounts no Databricks credentials; --no-deps leaves the database stopped.
airflow-test:
	docker compose run --rm --no-deps -T -v ./airflow/tests:/opt/airflow/tests:ro \
		airflow-dag-processor python -m unittest discover -s /opt/airflow/tests -v

# Keeps the metadata database volume.
airflow-down:
	docker compose down

# PSE backfill (ADR 0009). The CLI reads a bare date as 00:00 UTC, so TO is the day after the last
# run date. Reruns failed runs and skips successful ones, so the same command resumes a backfill.
# Only for dates on or after the DAG start_date; earlier dates use airflow-ingest-pse (ADR 0009
# amendment 2026-11-09).
PSE_BACKFILL = docker compose exec -T airflow-scheduler airflow backfill create --dag-id ingest_pse \
	--from-date "$(FROM)" --to-date "$(TO)" --max-active-runs 1 --reprocess-behavior failed

check-backfill-range:
	@test -n "$(FROM)" -a -n "$(TO)" || { \
		echo "FROM and TO are required: make $(MAKECMDGOALS) FROM=YYYY-MM-DD TO=YYYY-MM-DD" >&2; \
		exit 1; }

airflow-backfill-pse: check-backfill-range
	$(PSE_BACKFILL)

airflow-backfill-pse-dry-run: check-backfill-range
	$(PSE_BACKFILL) --dry-run

# PSE ingestion for dates before the DAG start_date, which a backfill does not run (ADR 0009
# amendment 2026-11-09). The same package CLI and interpreter as the ingest_pse tasks.
INGESTION_CLI = docker compose exec -T airflow-scheduler \
	/opt/energy-lakehouse/venv/bin/python -m energy_lakehouse.ingestion

check-run-time:
	@test -n "$(RUN_TIME)" || { \
		echo "RUN_TIME is required: make $(MAKECMDGOALS) RUN_TIME=2026-11-08T15:00:00Z" >&2; \
		exit 1; }

airflow-ingest-pse: check-run-time
	$(INGESTION_CLI) scheduled rce-pln "$(RUN_TIME)"
	$(INGESTION_CLI) scheduled his-wlk-cal "$(RUN_TIME)"

# Creates a service principal secret; needs az login. Refuses to overwrite an existing profile file.
# PROFILE_ENV=prod writes the profile prod-run uses (ADR 0023, amendment 2026-11-11); not ENV, which
# a shell may already set.
PROFILE_ENV ?= dev

airflow-profile:
	airflow/create_databricks_profile.sh "$(PROFILE_ENV)"

# First and later prod runs, by hand on the host (ADR 0023, decision 4 and amendment 2026-11-11).
# The prod variables are set per command, so the shell and the dev Airflow stack never see them.
# Each target stops at the first failure. Ingest and transform are separate so that a first load
# of several run times transforms once.
PROD_PROFILE_FILE := $(HOME)/.config/energy-lakehouse/prod.databrickscfg
PROD_ENV = ENERGY_LAKEHOUSE_ENVIRONMENT=prod \
	ENERGY_LAKEHOUSE_DATABRICKS_PROFILE=energy-lakehouse-prod-ingest \
	DATABRICKS_CONFIG_FILE="$(PROD_PROFILE_FILE)"
PROD_INGESTION = $(PROD_ENV) uv run python -m energy_lakehouse.ingestion
PROD_TRANSFORM = $(PROD_ENV) uv run python -m energy_lakehouse.transform

check-prod-profile:
	@test -f "$(PROD_PROFILE_FILE)" || { \
		echo "$(PROD_PROFILE_FILE) is missing: run make airflow-profile PROFILE_ENV=prod" >&2; \
		exit 1; }

prod-ingest: check-run-time check-prod-profile
	$(PROD_INGESTION) scheduled rce-pln "$(RUN_TIME)"
	$(PROD_INGESTION) scheduled his-wlk-cal "$(RUN_TIME)"
	$(PROD_INGESTION) scheduled imgw-archive "$(RUN_TIME)"

prod-transform: check-run-time check-prod-profile
	$(PROD_TRANSFORM) scheduled pse rce-pln "$(RUN_TIME)"
	$(PROD_TRANSFORM) scheduled pse rce-pln "$(RUN_TIME)" --layer silver
	$(PROD_TRANSFORM) scheduled pse his-wlk-cal "$(RUN_TIME)"
	$(PROD_TRANSFORM) scheduled pse his-wlk-cal "$(RUN_TIME)" --layer silver
	$(PROD_TRANSFORM) scheduled imgw synop_archive "$(RUN_TIME)"
	$(PROD_TRANSFORM) scheduled imgw synop "$(RUN_TIME)" --layer silver
	$(PROD_TRANSFORM) scheduled pse rce-pln "$(RUN_TIME)" --layer gold

# Sub-makes, not prerequisites: transform must never start after a failed ingest, also under -j.
prod-run:
	$(MAKE) prod-ingest RUN_TIME="$(RUN_TIME)"
	$(MAKE) prod-transform RUN_TIME="$(RUN_TIME)"
