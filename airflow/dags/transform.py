from datetime import datetime

from airflow.sdk import CronTriggerTimetable, dag, task
from ingestion_defaults import DEFAULT_ARGS, INGESTION_CLI, format_run_time

# Same venv as the ingestion CLI (ADR 0007, decision 2).
TRANSFORM_CLI = "/opt/energy-lakehouse/venv/bin/python -m energy_lakehouse.transform"


def transform_command(source: str, report: str, data_interval_end: datetime) -> str:
    return f"{TRANSFORM_CLI} scheduled {source} {report} {format_run_time(data_interval_end)}"


# 30 minutes after ingest_pse and ingest_imgw_archive, whose partitions it loads (ADR 0013).
@dag(
    schedule=CronTriggerTimetable("30 16 * * *", timezone="Europe/Warsaw"),
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=True,
    default_args=DEFAULT_ARGS,
)
def transform() -> None:
    # Before any Databricks job: the ingest may still be retrying at 16:30 (ADR 0013).
    @task.bash(skip_on_exit_code=None)
    def check_ingest(data_interval_end: datetime) -> str:
        return f"{INGESTION_CLI} check-pse {format_run_time(data_interval_end)}"

    @task.bash(skip_on_exit_code=None)
    def rce_pln(data_interval_end: datetime) -> str:
        return transform_command("pse", "rce-pln", data_interval_end)

    # Right after rce_pln, over the business dates it loaded; one job at a time for the quota.
    @task.bash(skip_on_exit_code=None)
    def silver_energy_price(data_interval_end: datetime) -> str:
        return f"{transform_command('pse', 'rce-pln', data_interval_end)} --layer silver"

    @task.bash(skip_on_exit_code=None)
    def his_wlk_cal(data_interval_end: datetime) -> str:
        return transform_command("pse", "his-wlk-cal", data_interval_end)

    # Right after his_wlk_cal, over the business dates it loaded.
    @task.bash(skip_on_exit_code=None)
    def silver_grid_generation(data_interval_end: datetime) -> str:
        return f"{transform_command('pse', 'his-wlk-cal', data_interval_end)} --layer silver"

    @task.bash(skip_on_exit_code=None)
    def synop(data_interval_end: datetime) -> str:
        return transform_command("imgw", "synop", data_interval_end)

    @task.bash(skip_on_exit_code=None)
    def synop_archive(data_interval_end: datetime) -> str:
        return transform_command("imgw", "synop_archive", data_interval_end)

    # After both bronze IMGW tasks: weather_hourly merges current hours and archive files.
    @task.bash(skip_on_exit_code=None)
    def silver_weather(data_interval_end: datetime) -> str:
        return f"{transform_command('imgw', 'synop', data_interval_end)} --layer silver"

    # Last, so gold reads every refreshed silver table; gold takes no dates.
    @task.bash(skip_on_exit_code=None)
    def gold(data_interval_end: datetime) -> str:
        return f"{transform_command('pse', 'rce-pln', data_interval_end)} --layer gold"

    (
        check_ingest()
        >> rce_pln()
        >> silver_energy_price()
        >> his_wlk_cal()
        >> silver_grid_generation()
        >> synop()
        >> synop_archive()
        >> silver_weather()
        >> gold()
    )


transform()
