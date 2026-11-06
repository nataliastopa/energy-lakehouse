from datetime import timedelta

from airflow.sdk import CronTriggerTimetable, dag, task
from ingestion_defaults import DEFAULT_ARGS, INGESTION_CLI


# Two attempts and the retry delay must end before the next run is due 15 minutes later.
@dag(
    schedule=CronTriggerTimetable("*/15 * * * *", timezone="UTC"),
    catchup=False,
    max_active_runs=1,
    default_args={
        **DEFAULT_ARGS,
        "retries": 1,
        "retry_delay": timedelta(minutes=2),
        "execution_timeout": timedelta(minutes=3),
    },
)
def ingest_imgw() -> None:
    # No run time: the API serves only the newest hour, which the response names (ADR 0005).
    @task.bash(skip_on_exit_code=None)
    def synop() -> str:
        return f"{INGESTION_CLI} imgw"

    synop()


ingest_imgw()
