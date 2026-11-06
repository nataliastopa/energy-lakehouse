from datetime import datetime

from airflow.sdk import CronTriggerTimetable, dag, task
from ingestion_defaults import DEFAULT_ARGS, scheduled_command


@dag(
    schedule=CronTriggerTimetable("0 16 * * *", timezone="Europe/Warsaw"),
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
)
def ingest_imgw_archive() -> None:
    @task.bash(skip_on_exit_code=None)
    def archive(data_interval_end: datetime) -> str:
        return scheduled_command("imgw-archive", data_interval_end)

    archive()


ingest_imgw_archive()
