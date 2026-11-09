import logging
import unittest
from datetime import UTC, datetime, timedelta
from itertools import pairwise
from pathlib import Path
from types import SimpleNamespace
from zoneinfo import ZoneInfo

import pendulum
from airflow import settings
from airflow.dag_processing.dagbag import BundleDagBag
from airflow.sdk import DAG
from airflow.serialization.serialized_objects import DagSerialization
from airflow.timetables.base import TimeRestriction, Timetable

# BundleDagBag, as the DAG processor and the task runner use, puts the folder on sys.path, so the
# DAG files can import their shared module.
DAGS_FOLDER = Path(settings.DAGS_FOLDER)
BAG = BundleDagBag(dag_folder=DAGS_FOLDER, bundle_path=DAGS_FOLDER)
CLI = "/opt/energy-lakehouse/venv/bin/python -m energy_lakehouse.ingestion"
TRANSFORM_CLI = "/opt/energy-lakehouse/venv/bin/python -m energy_lakehouse.transform"
WARSAW = ZoneInfo("Europe/Warsaw")


def get_dag(dag_id: str) -> DAG:
    return BAG.dags[dag_id]


def scheduler_timetable(dag_id: str) -> Timetable:
    # The SDK timetable only describes the schedule; the scheduler works on the core timetable it
    # gets back from the serialized DAG.
    return DagSerialization.from_dict(DagSerialization.to_dict(get_dag(dag_id))).timetable


def next_run_end(dag_id: str, earliest: datetime) -> datetime:
    info = scheduler_timetable(dag_id).next_dagrun_info(
        last_automated_data_interval=None,
        restriction=TimeRestriction(
            earliest=pendulum.instance(earliest), latest=None, catchup=True
        ),
    )
    assert info is not None
    return info.data_interval.end


def render(dag_id: str, task_id: str, data_interval_end: datetime) -> str:
    return get_dag(dag_id).get_task(task_id).python_callable(data_interval_end=data_interval_end)


class TestDagBag(unittest.TestCase):
    def test_loads_four_dags_without_import_errors(self):
        assert BAG.import_errors == {}
        assert set(BAG.dag_ids) == {"ingest_pse", "ingest_imgw", "ingest_imgw_archive", "transform"}

    def test_dag_id_equals_file_name(self):
        for dag_id, dag in BAG.dags.items():
            assert Path(dag.fileloc).stem == dag_id

    def test_tasks(self):
        expected = {
            "ingest_pse": {"rce_pln", "his_wlk_cal"},
            "ingest_imgw": {"synop"},
            "ingest_imgw_archive": {"archive"},
        }
        for dag_id, task_ids in expected.items():
            dag = get_dag(dag_id)
            assert set(dag.task_ids) == task_ids
            for task in dag.tasks:
                assert task.upstream_task_ids == set()
                # BashOperator would otherwise skip the task on exit code 99 instead of failing it.
                assert task.skip_on_exit_code == []

    def test_runs(self):
        assert get_dag("ingest_pse").catchup is True
        assert get_dag("ingest_imgw").catchup is False
        assert get_dag("ingest_imgw_archive").catchup is False
        assert get_dag("transform").catchup is False
        for dag_id, dag in BAG.dags.items():
            assert dag.max_active_runs == 1
            if dag_id == "transform":
                # Paused even if the setting changes: dags/ is mounted live into the running stack.
                assert dag.is_paused_upon_creation is True
            else:
                # None leaves it to [core] dags_are_paused_at_creation, which compose sets to true.
                assert dag.is_paused_upon_creation is None

    def test_transform_tasks_run_in_sequence(self):
        dag = get_dag("transform")
        order = [
            "rce_pln",
            "silver_energy_price",
            "his_wlk_cal",
            "silver_grid_generation",
            "gold",
            "synop",
            "synop_archive",
        ]
        assert set(dag.task_ids) == set(order)
        assert dag.get_task(order[0]).upstream_task_ids == set()
        for upstream, downstream in pairwise(order):
            assert dag.get_task(downstream).upstream_task_ids == {upstream}
        for task in dag.tasks:
            assert task.skip_on_exit_code == []

    def test_pse_starts_on_go_live_date_in_warsaw(self):
        dag = get_dag("ingest_pse")
        assert dag.start_date == datetime(2026, 11, 8, 23, tzinfo=UTC)
        assert next_run_end("ingest_pse", dag.start_date) == datetime(2026, 11, 9, 15, tzinfo=UTC)


class TestSchedules(unittest.TestCase):
    def test_timetables(self):
        expected = {
            "ingest_pse": ("0 16 * * *", "Europe/Warsaw"),
            "ingest_imgw": ("*/15 * * * *", "UTC"),
            "ingest_imgw_archive": ("0 16 * * *", "Europe/Warsaw"),
            "transform": ("30 16 * * *", "Europe/Warsaw"),
        }
        for dag_id, (cron, timezone) in expected.items():
            timetable = scheduler_timetable(dag_id)
            assert type(timetable).__name__ == "CronTriggerTimetable"
            serialized = timetable.serialize()
            assert serialized["expression"] == cron
            assert serialized["timezone"] == timezone
            assert serialized["interval"] == 0.0

    def test_daily_runs_follow_warsaw_across_dst(self):
        cases = [
            (datetime(2026, 3, 28, 16, tzinfo=UTC), datetime(2026, 3, 29, 14, tzinfo=UTC)),
            (datetime(2026, 10, 24, 15, tzinfo=UTC), datetime(2026, 10, 25, 15, tzinfo=UTC)),
            (datetime(2026, 11, 6, 14, 59, tzinfo=UTC), datetime(2026, 11, 6, 15, tzinfo=UTC)),
        ]
        for dag_id in ("ingest_pse", "ingest_imgw_archive"):
            for earliest, expected in cases:
                assert next_run_end(dag_id, earliest) == expected

    def test_transform_runs_after_ingest_in_warsaw_across_dst(self):
        cases = [
            (datetime(2026, 3, 28, 16, tzinfo=UTC), datetime(2026, 3, 29, 14, 30, tzinfo=UTC)),
            (datetime(2026, 10, 24, 15, tzinfo=UTC), datetime(2026, 10, 25, 15, 30, tzinfo=UTC)),
            (datetime(2026, 11, 6, 15, 29, tzinfo=UTC), datetime(2026, 11, 6, 15, 30, tzinfo=UTC)),
        ]
        for earliest, expected in cases:
            assert next_run_end("transform", earliest) == expected

    def test_imgw_runs_every_quarter_hour_in_utc_across_dst(self):
        earliest = datetime(2026, 10, 25, 0, 50, tzinfo=UTC)
        first = next_run_end("ingest_imgw", earliest)
        second = next_run_end("ingest_imgw", first + timedelta(seconds=1))
        third = next_run_end("ingest_imgw", second + timedelta(seconds=1))
        assert [first, second, third] == [
            datetime(2026, 10, 25, 1, 0, tzinfo=UTC),
            datetime(2026, 10, 25, 1, 15, tzinfo=UTC),
            datetime(2026, 10, 25, 1, 30, tzinfo=UTC),
        ]


class TestCommands(unittest.TestCase):
    def test_scheduled_commands_get_data_interval_end_in_utc(self):
        end = datetime(2026, 11, 6, 15, tzinfo=UTC)
        assert render("ingest_pse", "rce_pln", end) == (
            f"{CLI} scheduled rce-pln 2026-11-06T15:00:00Z"
        )
        assert render("ingest_pse", "his_wlk_cal", end) == (
            f"{CLI} scheduled his-wlk-cal 2026-11-06T15:00:00Z"
        )
        assert render("ingest_imgw_archive", "archive", end) == (
            f"{CLI} scheduled imgw-archive 2026-11-06T15:00:00Z"
        )

    def test_non_utc_time_is_converted_and_fractions_dropped(self):
        # 16:00 CET on the day the clocks go back.
        end = datetime(2026, 10, 25, 16, 0, 0, 123456, tzinfo=WARSAW)
        assert render("ingest_pse", "rce_pln", end) == (
            f"{CLI} scheduled rce-pln 2026-10-25T15:00:00Z"
        )

    def test_naive_time_is_rejected(self):
        with self.assertRaisesRegex(ValueError, "timezone-aware"):
            render("ingest_pse", "rce_pln", datetime(2026, 11, 6, 15))  # noqa: DTZ001

    def test_transform_commands_get_data_interval_end_in_utc(self):
        # 16:30 CET on the day the clocks go back, with a fraction that must be dropped.
        end = datetime(2026, 10, 25, 16, 30, 0, 123456, tzinfo=WARSAW)
        expected = {
            "rce_pln": "pse rce-pln",
            "his_wlk_cal": "pse his-wlk-cal",
            "synop": "imgw synop",
            "synop_archive": "imgw synop_archive",
        }
        for task_id, report in expected.items():
            assert render("transform", task_id, end) == (
                f"{TRANSFORM_CLI} scheduled {report} 2026-10-25T15:30:00Z"
            )
        assert render("transform", "silver_energy_price", end) == (
            f"{TRANSFORM_CLI} scheduled pse rce-pln 2026-10-25T15:30:00Z --layer silver"
        )
        assert render("transform", "silver_grid_generation", end) == (
            f"{TRANSFORM_CLI} scheduled pse his-wlk-cal 2026-10-25T15:30:00Z --layer silver"
        )
        assert render("transform", "gold", end) == (
            f"{TRANSFORM_CLI} scheduled pse rce-pln 2026-10-25T15:30:00Z --layer gold"
        )

    def test_transform_rejects_naive_time(self):
        with self.assertRaisesRegex(ValueError, "timezone-aware"):
            render("transform", "synop", datetime(2026, 11, 6, 15, 30))  # noqa: DTZ001

    def test_imgw_takes_no_time_argument(self):
        assert get_dag("ingest_imgw").get_task("synop").python_callable() == f"{CLI} imgw"


class TestDefaultArgs(unittest.TestCase):
    def test_daily_dags(self):
        for dag_id in ("ingest_pse", "ingest_imgw_archive", "transform"):
            for task in get_dag(dag_id).tasks:
                assert task.retries == 3
                assert task.retry_delay == timedelta(minutes=5)
                assert task.retry_exponential_backoff == 2.0
                assert task.max_retry_delay == timedelta(minutes=30)
                assert task.execution_timeout == timedelta(minutes=20)

    def test_imgw_fits_in_its_quarter_hour(self):
        task = get_dag("ingest_imgw").get_task("synop")
        assert task.retries == 1
        assert task.retry_delay == timedelta(minutes=2)
        assert task.execution_timeout == timedelta(minutes=3)
        # Two attempts plus the longest first retry delay (backoff adds up to one more delay).
        worst_case = 2 * task.execution_timeout + 2 * task.retry_delay
        assert worst_case < timedelta(minutes=15)

    def test_failure_callback_logs_only_run_identity(self):
        task = get_dag("ingest_imgw").get_task("synop")
        callbacks = task.on_failure_callback
        assert isinstance(callbacks, list)
        assert len(callbacks) == 1
        ti = SimpleNamespace(dag_id="ingest_imgw", task_id="synop", run_id="scheduled__x")
        with self.assertLogs(level=logging.ERROR) as logs:
            callbacks[0]({"ti": ti})
        assert len(logs.records) == 1
        assert logs.records[0].getMessage() == (
            "task failed: dag_id=ingest_imgw task_id=synop run_id=scheduled__x"
        )
        for dag in BAG.dags.values():
            for other in dag.tasks:
                assert other.on_failure_callback == callbacks


if __name__ == "__main__":
    unittest.main()
