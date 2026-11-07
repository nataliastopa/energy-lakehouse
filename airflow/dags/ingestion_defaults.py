import logging
from datetime import UTC, datetime, timedelta

from airflow.sdk import Context

logger = logging.getLogger(__name__)

# The package has its own venv and Airflow's interpreter cannot import it (ADR 0007, decision 2).
INGESTION_CLI = "/opt/energy-lakehouse/venv/bin/python -m energy_lakehouse.ingestion"


def log_failure(context: Context) -> None:
    ti = context["ti"]
    logger.error("task failed: dag_id=%s task_id=%s run_id=%s", ti.dag_id, ti.task_id, ti.run_id)


# In 3.3.2 retry_exponential_backoff is the multiplier; True would mean 1.0, a constant delay.
DEFAULT_ARGS: dict[str, object] = {
    "retries": 3,
    "retry_delay": timedelta(minutes=5),
    "retry_exponential_backoff": 2.0,
    "max_retry_delay": timedelta(minutes=30),
    "execution_timeout": timedelta(minutes=20),
    "on_failure_callback": log_failure,
}


# Extended ISO 8601 in UTC, the run time every package CLI accepts (parse_iso_utc_datetime).
def format_run_time(data_interval_end: datetime) -> str:
    if data_interval_end.tzinfo is None:
        msg = f"data_interval_end must be timezone-aware, got {data_interval_end!r}"
        raise ValueError(msg)
    return data_interval_end.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def scheduled_command(command: str, data_interval_end: datetime) -> str:
    return f"{INGESTION_CLI} scheduled {command} {format_run_time(data_interval_end)}"
