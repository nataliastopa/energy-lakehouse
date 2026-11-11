import logging
import os
from datetime import UTC, datetime, timedelta
from urllib.parse import quote

# Airflow's own environment, not the package venv; apache-airflow-core requires it (ADR 0020).
import requests
from airflow.sdk import Context

logger = logging.getLogger(__name__)

# The package has its own venv and Airflow's interpreter cannot import it (ADR 0007, decision 2).
INGESTION_CLI = "/opt/energy-lakehouse/venv/bin/python -m energy_lakehouse.ingestion"

# Set only in airflow-scheduler, where LocalExecutor runs tasks and their callbacks (ADR 0020).
NTFY_TOPIC_VARIABLE = "ENERGY_LAKEHOUSE_NTFY_TOPIC"
NTFY_HEADERS = {"X-Title": "Airflow task failed", "X-Priority": "4"}


def format_alert(
    dag_id: str, task_id: str, run_id: str, try_number: int, log_url: str | None
) -> str:
    lines = [
        f"dag_id={dag_id}",
        f"task_id={task_id}",
        f"run_id={run_id}",
        f"try_number={try_number}",
    ]
    if log_url:
        lines.append(f"log_url={log_url}")
    return "\n".join(lines)


def send_alert(message: str) -> None:
    topic = os.environ.get(NTFY_TOPIC_VARIABLE, "")
    if not topic:
        logger.warning("%s is empty; no failure alert sent", NTFY_TOPIC_VARIABLE)
        return
    try:
        response = requests.post(
            f"https://ntfy.sh/{quote(topic, safe='')}",
            data=message.encode(),
            headers=NTFY_HEADERS,
            timeout=10,
        )
        response.raise_for_status()
    # A failed alert must not change the task's outcome. Only the type is logged: the error text
    # carries the URL, and the URL carries the topic.
    except requests.RequestException as err:
        logger.warning("failure alert not sent: %s", type(err).__name__)


def log_failure(context: Context) -> None:
    ti = context["ti"]
    logger.error("task failed: dag_id=%s task_id=%s run_id=%s", ti.dag_id, ti.task_id, ti.run_id)
    send_alert(
        format_alert(ti.dag_id, ti.task_id, ti.run_id, ti.try_number, getattr(ti, "log_url", None))
    )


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
