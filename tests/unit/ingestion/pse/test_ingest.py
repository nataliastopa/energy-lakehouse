import json
import re
from datetime import date
from pathlib import Path
from uuid import UUID

import pytest

from energy_lakehouse.errors import SourceIncompleteError, SourceSchemaError
from energy_lakehouse.ingestion.http import HttpClient
from energy_lakehouse.ingestion.pse.client import build_report_url
from energy_lakehouse.ingestion.pse.ingest import REPORTS, ingest_business_date
from energy_lakehouse.ingestion.pse.models import HisWlkCalRow, RcePlnRow
from energy_lakehouse.ingestion.pse.schedule import compute_business_date
from energy_lakehouse.ingestion.storage import RawRun
from energy_lakehouse.raw_layout import Environment
from energy_lakehouse.timeutils import parse_iso_utc_datetime

PSE_FIXTURES = Path(__file__).parents[3] / "fixtures" / "pse"
PAGE_1 = (PSE_FIXTURES / "rce-pln_2026-10-14_2026-10-15_page1.json").read_bytes()
PAGE_2 = (PSE_FIXTURES / "rce-pln_2026-10-14_2026-10-15_page2.json").read_bytes()
NEXT_LINK = json.loads(PAGE_1)["nextLink"]
RUN_ID = UUID("6f1c2b9e-3d4a-4f5b-8c7d-0e1f2a3b4c5d")
OTHER_RUN_ID = UUID("0b8a7c6d-5e4f-4a3b-9c2d-1e0f9a8b7c6d")


def read_fixture(name: str) -> bytes:
    return (PSE_FIXTURES / name).read_bytes()


def run_dir(report: str, business_date: str, run_id: UUID) -> str:
    return (
        f"/Volumes/workspace/dev_raw/landing/pse/{report}/business_date={business_date}/"
        f"run_id={run_id}"
    )


@pytest.fixture
def http(session, sleep) -> HttpClient:
    return HttpClient(session, sleep=sleep)


def test_stores_validated_day_unchanged(http, session, files) -> None:
    # 2026-10-25 is the 25-hour day: 100 rows, exactly one full page.
    business_date = date(2026, 10, 25)
    body = read_fixture("his-wlk-cal_2026-10-25.json")
    session.add(build_report_url(HisWlkCalRow, business_date), body)

    paths = ingest_business_date(http, files, RawRun("dev", RUN_ID), "his-wlk-cal", business_date)

    expected_dir = run_dir("his-wlk-cal", "2026-10-25", RUN_ID)
    assert paths == (f"{expected_dir}/page-1.json", f"{expected_dir}/_SUCCESS")
    assert files.files[f"{expected_dir}/page-1.json"] == body


def test_incomplete_day_stores_nothing(http, session, files) -> None:
    # Both pages pass the contract, but together they hold two business dates.
    business_date = date(2026, 10, 15)
    session.add(build_report_url(RcePlnRow, business_date), PAGE_1)
    session.add(NEXT_LINK, PAGE_2)

    with pytest.raises(SourceIncompleteError):
        ingest_business_date(http, files, RawRun("dev", RUN_ID), "rce-pln", business_date)

    assert session.urls == [build_report_url(RcePlnRow, business_date), NEXT_LINK]
    assert files.calls == []


def test_contract_break_stores_nothing(http, session, files) -> None:
    business_date = date(2026, 10, 15)
    payload = json.loads(read_fixture("rce-pln_2026-10-15.json"))
    payload["value"][95]["rce_pln"] = "816.59"
    session.add(build_report_url(RcePlnRow, business_date), json.dumps(payload).encode())

    with pytest.raises(SourceSchemaError):
        ingest_business_date(http, files, RawRun("dev", RUN_ID), "rce-pln", business_date)

    assert files.calls == []


def test_runs_with_different_run_ids_do_not_collide(http, session, files) -> None:
    business_date = date(2026, 10, 15)
    body = read_fixture("rce-pln_2026-10-15.json")
    session.add(build_report_url(RcePlnRow, business_date), body, body)

    first = ingest_business_date(http, files, RawRun("dev", RUN_ID), "rce-pln", business_date)
    second = ingest_business_date(
        http, files, RawRun("dev", OTHER_RUN_ID), "rce-pln", business_date
    )

    assert set(first).isdisjoint(second)
    assert len(files.files) == 4


@pytest.mark.parametrize(
    ("report", "row_model"), [("rce-pln", RcePlnRow), ("his-wlk-cal", HisWlkCalRow)]
)
def test_bad_record_names_itself_and_a_rerun_after_the_fix_stores_the_day(
    http, session, files, report, row_model
) -> None:
    business_date = date(2026, 10, 15)
    body = read_fixture(f"{report}_2026-10-15.json")
    payload = json.loads(body)
    payload["value"][40]["publication_ts_utc"] = "2026-10-14 11:43:14"
    session.add(build_report_url(row_model, business_date), json.dumps(payload).encode(), body)

    with pytest.raises(SourceSchemaError) as excinfo:
        ingest_business_date(http, files, RawRun("dev", RUN_ID), report, business_date)

    message = str(excinfo.value)
    for part in (report, "2026-10-15", "row 40", "publication_ts_utc", "'2026-10-14 11:43:14'"):
        assert part in message
    assert files.files == {}

    ingest_business_date(http, files, RawRun("dev", OTHER_RUN_ID), report, business_date)

    expected_dir = run_dir(report, "2026-10-15", OTHER_RUN_ID)
    assert files.files == {f"{expected_dir}/page-1.json": body, f"{expected_dir}/_SUCCESS": b""}


@pytest.mark.parametrize("report", ["rce-pln", "his-wlk-cal"])
@pytest.mark.parametrize(
    "business_date",
    [
        date(2026, 10, 15),
        # The run date is the day before or after, so the neighbours put it on the DST day itself.
        *(date(2026, 3, day) for day in (28, 29, 30)),
        *(date(2026, 10, day) for day in (24, 25, 26)),
        date(2026, 12, 31),
        date(2027, 1, 1),
    ],
    ids=str,
)
def test_next_step_fetches_the_rejected_business_date(
    http, session, files, report, business_date
) -> None:
    session.add(build_report_url(REPORTS[report], business_date), *[b'{"value":[]}'] * 2)

    targets: dict[Environment, str] = {"dev": "airflow-ingest-pse", "prod": "prod-ingest"}
    for environment, target in targets.items():
        with pytest.raises(SourceIncompleteError) as excinfo:
            ingest_business_date(http, files, RawRun(environment, RUN_ID), report, business_date)

        command = re.search(r"'make (\S+) RUN_TIME=(\S+)'", str(excinfo.value))
        assert command is not None
        assert command[1] == target
        assert command[2].endswith("T15:00:00Z")
        assert compute_business_date(report, parse_iso_utc_datetime(command[2])) == business_date
    assert files.files == {}
