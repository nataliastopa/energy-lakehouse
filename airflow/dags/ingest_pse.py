from datetime import datetime
from zoneinfo import ZoneInfo

from airflow.sdk import CronTriggerTimetable, dag, task
from ingestion_defaults import DEFAULT_ARGS, scheduled_command

# Go-live date; catchup creates the runs missed while the laptop was off (ADR 0007, decision 5).
START_DATE = datetime(2026, 11, 9, tzinfo=ZoneInfo("Europe/Warsaw"))


@dag(
    schedule=CronTriggerTimetable("0 16 * * *", timezone="Europe/Warsaw"),
    start_date=START_DATE,
    catchup=True,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
)
def ingest_pse() -> None:
    @task.bash(skip_on_exit_code=None)
    def rce_pln(data_interval_end: datetime) -> str:
        return scheduled_command("rce-pln", data_interval_end)

    @task.bash(skip_on_exit_code=None)
    def his_wlk_cal(data_interval_end: datetime) -> str:
        return scheduled_command("his-wlk-cal", data_interval_end)

    rce_pln()
    his_wlk_cal()


ingest_pse()
