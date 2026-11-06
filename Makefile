.PHONY: lint test tf-init tf-plan tf-apply airflow-build airflow-up airflow-down airflow-profile airflow-test

TF := terraform -chdir=infra/databricks

lint:
	uv run ruff check .
	uv run ruff format --check .
	uv run mypy

test:
	uv run pytest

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

# Creates a service principal secret; needs az login. Refuses to overwrite an existing profile file.
airflow-profile:
	airflow/create_databricks_profile.sh
