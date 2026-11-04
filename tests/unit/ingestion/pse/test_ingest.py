import json
from datetime import date
from pathlib import Path
from uuid import UUID

import pytest

from energy_lakehouse.errors import SourceIncompleteError, SourceSchemaError
from energy_lakehouse.ingestion.http import HttpClient
from energy_lakehouse.ingestion.pse.client import build_report_url
from energy_lakehouse.ingestion.pse.ingest import ingest_business_date
from energy_lakehouse.ingestion.pse.models import HisWlkCalRow, RcePlnRow
from energy_lakehouse.ingestion.storage import RawLocation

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


def location(row_model, business_date: date, run_id: UUID) -> RawLocation:
    report = "rce-pln" if row_model is RcePlnRow else "his-wlk-cal"
    return RawLocation("dev", "pse", report, business_date, run_id)


@pytest.fixture
def http(session, sleep) -> HttpClient:
    return HttpClient(session, sleep=sleep)


def test_stores_validated_day_unchanged(http, session, files) -> None:
    # 2026-10-25 is the 25-hour day: 100 rows, exactly one full page.
    business_date = date(2026, 10, 25)
    body = read_fixture("his-wlk-cal_2026-10-25.json")
    session.add(build_report_url(HisWlkCalRow, business_date), body)

    paths = ingest_business_date(http, files, location(HisWlkCalRow, business_date, RUN_ID))

    expected_dir = run_dir("his-wlk-cal", "2026-10-25", RUN_ID)
    assert paths == (f"{expected_dir}/page-1.json", f"{expected_dir}/_SUCCESS")
    assert files.files[f"{expected_dir}/page-1.json"] == body


def test_incomplete_day_stores_nothing(http, session, files) -> None:
    # Both pages pass the contract, but together they hold two business dates.
    business_date = date(2026, 10, 15)
    session.add(build_report_url(RcePlnRow, business_date), PAGE_1)
    session.add(NEXT_LINK, PAGE_2)

    with pytest.raises(SourceIncompleteError):
        ingest_business_date(http, files, location(RcePlnRow, business_date, RUN_ID))

    assert session.urls == [build_report_url(RcePlnRow, business_date), NEXT_LINK]
    assert files.calls == []


def test_contract_break_stores_nothing(http, session, files) -> None:
    business_date = date(2026, 10, 15)
    payload = json.loads(read_fixture("rce-pln_2026-10-15.json"))
    payload["value"][95]["rce_pln"] = "816.59"
    session.add(build_report_url(RcePlnRow, business_date), json.dumps(payload).encode())

    with pytest.raises(SourceSchemaError):
        ingest_business_date(http, files, location(RcePlnRow, business_date, RUN_ID))

    assert files.calls == []


def test_runs_with_different_run_ids_do_not_collide(http, session, files) -> None:
    business_date = date(2026, 10, 15)
    body = read_fixture("rce-pln_2026-10-15.json")
    session.add(build_report_url(RcePlnRow, business_date), body, body)

    first = ingest_business_date(http, files, location(RcePlnRow, business_date, RUN_ID))
    second = ingest_business_date(http, files, location(RcePlnRow, business_date, OTHER_RUN_ID))

    assert set(first).isdisjoint(second)
    assert len(files.files) == 4


def test_other_source_is_rejected_before_fetching(http, session, files) -> None:
    imgw = RawLocation("dev", "imgw", "rce-pln", date(2026, 10, 15), RUN_ID)

    with pytest.raises(ValueError, match="imgw"):
        ingest_business_date(http, files, imgw)

    assert session.urls == []
    assert files.calls == []
