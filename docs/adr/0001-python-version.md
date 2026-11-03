# 0001. Python version

## Status

Accepted

## Date

2026-11-03

## Context

Code runs on Databricks serverless compute. Serverless environment version 6, the newest (released
2026-09-03), uses Python 3.12.3; versions 3, 4 and 5 also use Python 3.12.3. Source:
https://docs.databricks.com/aws/en/release-notes/serverless/environment-version/

Python 3.15 is available, but a newer local Python could allow syntax or libraries that fail on
Databricks.

## Decision

The project uses Python 3.12: `requires-python = ">=3.12,<3.13"` in `pyproject.toml`.

## Consequences

- Revisit this decision when the newest serverless environment moves to a newer Python.
- Local patch versions (3.12.x) may differ from Databricks; only the minor version must match.
