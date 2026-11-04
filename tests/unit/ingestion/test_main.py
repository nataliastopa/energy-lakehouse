import json
import re
from datetime import date
from pathlib import Path
from uuid import UUID

import pytest

from energy_lakehouse.ingestion.__main__ import main
from energy_lakehouse.ingestion.http import HttpClient
from energy_lakehouse.ingestion.imgw.client import SYNOP_URL
from energy_lakehouse.ingestion.pse.client import build_report_url
from energy_lakehouse.ingestion.pse.models import RcePlnRow

PSE_FIXTURES = Path(__file__).parents[2] / "fixtures" / "pse"
BODY = (PSE_FIXTURES / "rce-pln_2026-10-15.json").read_bytes()
URL = build_report_url(RcePlnRow, date(2026, 10, 15))
PAGE_PATH = re.compile(
    r"/Volumes/workspace/prod_raw/landing/pse/rce-pln/business_date=2026-10-15/"
    r"run_id=(?P<run_id>[0-9a-f-]{36})/page-1\.json"
)
IMGW_BODY = (Path(__file__).parents[2] / "fixtures" / "imgw" / "synop_2026-11-03.json").read_bytes()
IMGW_PAGE_PATH = re.compile(
    r"/Volumes/workspace/prod_raw/landing/imgw/synop/measured_at=2026-11-03T17/"
    r"run_id=(?P<run_id>[0-9a-f-]{36})/page-1\.json"
)


@pytest.fixture(autouse=True)
def settings_environment(monkeypatch) -> None:
    monkeypatch.setenv("ENERGY_LAKEHOUSE_ENVIRONMENT", "prod")
    monkeypatch.setenv("ENERGY_LAKEHOUSE_DATABRICKS_PROFILE", "energy-lakehouse")


@pytest.fixture
def http(session, sleep) -> HttpClient:
    return HttpClient(session, sleep=sleep)


def test_success_returns_zero_and_stores_under_settings_environment(http, session, files) -> None:
    session.add(URL, BODY)

    assert main(["rce-pln", "2026-10-15"], files=files, http=http) == 0

    page_paths = [path for path in files.files if path.endswith(".json")]
    assert len(page_paths) == 1
    match = PAGE_PATH.fullmatch(page_paths[0])
    assert match is not None
    assert UUID(match["run_id"]).version == 4
    assert files.files[page_paths[0]] == BODY
    assert page_paths[0].replace("page-1.json", "_SUCCESS") in files.files


def test_each_run_gets_a_new_run_id(http, session, files) -> None:
    session.add(URL, BODY, BODY)

    assert main(["rce-pln", "2026-10-15"], files=files, http=http) == 0
    assert main(["rce-pln", "2026-10-15"], files=files, http=http) == 0

    assert len(files.files) == 4


@pytest.mark.parametrize(
    "argv",
    [
        ["rce-plz", "2026-10-15"],
        ["rce-pln", "2026-02-30"],
        # date.fromisoformat accepts the basic format; the CLI must not.
        ["rce-pln", "20261015"],
        ["rce-pln"],
        # The API only serves the current hour, so imgw takes no date.
        ["imgw", "2026-11-03"],
        [],
    ],
)
def test_invalid_arguments_exit_with_usage_error(argv, files, http) -> None:
    with pytest.raises(SystemExit) as excinfo:
        main(argv, files=files, http=http)

    assert excinfo.value.code == 2
    assert files.calls == []


def test_project_error_returns_one_with_one_line_message(http, session, files, capsys) -> None:
    payload = json.loads(BODY)
    payload["value"][0]["rce_pln"] = "816.59"
    session.add(URL, json.dumps(payload).encode())

    assert main(["rce-pln", "2026-10-15"], files=files, http=http) == 1

    stderr = capsys.readouterr().err
    assert stderr.startswith("error: ")
    assert stderr.endswith("\n")
    assert stderr.count("\n") == 1
    assert "row 0" in stderr
    assert files.calls == []


def test_missing_settings_return_one(monkeypatch, files, http, capsys) -> None:
    monkeypatch.delenv("ENERGY_LAKEHOUSE_ENVIRONMENT")

    assert main(["rce-pln", "2026-10-15"], files=files, http=http) == 1

    assert "ENERGY_LAKEHOUSE_ENVIRONMENT" in capsys.readouterr().err
    assert files.calls == []


def test_unexpected_error_propagates(http, session, files) -> None:
    session.add(URL, BODY)
    files.fail_when("page-1.json", RuntimeError("boom"))

    with pytest.raises(RuntimeError, match="boom"):
        main(["rce-pln", "2026-10-15"], files=files, http=http)


def test_imgw_stores_current_hour_under_settings_environment(http, session, files) -> None:
    session.add(SYNOP_URL, IMGW_BODY)

    assert main(["imgw"], files=files, http=http) == 0

    page_paths = [path for path in files.files if path.endswith(".json")]
    assert len(page_paths) == 1
    match = IMGW_PAGE_PATH.fullmatch(page_paths[0])
    assert match is not None
    assert UUID(match["run_id"]).version == 4
    assert files.files[page_paths[0]] == IMGW_BODY
    assert page_paths[0].replace("page-1.json", "_SUCCESS") in files.files


def test_imgw_project_error_returns_one_with_one_line_message(http, session, files, capsys) -> None:
    payload = json.loads(IMGW_BODY)
    payload[0]["temperatura"] = 7.2
    session.add(SYNOP_URL, json.dumps(payload).encode())

    assert main(["imgw"], files=files, http=http) == 1

    stderr = capsys.readouterr().err
    assert stderr.startswith("error: ")
    assert stderr.count("\n") == 1
    assert "row 0" in stderr
    assert files.calls == []
