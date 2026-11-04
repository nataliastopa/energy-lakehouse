.PHONY: lint test tf-init tf-plan tf-apply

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
