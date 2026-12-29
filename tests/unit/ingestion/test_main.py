import io
import json
import re
import zipfile
from datetime import date
from pathlib import Path
from uuid import UUID

import pytest

from energy_lakehouse.ingestion.__main__ import main
from energy_lakehouse.ingestion.http import HttpClient
from energy_lakehouse.ingestion.imgw.archive.catalog import (
    MonthlyFile,
    StationYearFile,
    build_archive_url,
)
from energy_lakehouse.ingestion.imgw.client import SYNOP_URL
from energy_lakehouse.ingestion.pse.client import build_report_url
from energy_lakehouse.ingestion.pse.models import HisWlkCalRow, RcePlnRow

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

ARCHIVE_BODY = (
    Path(__file__).parents[2] / "fixtures" / "imgw" / "terminowe-synop-2025-295_2026-11-03.zip"
).read_bytes()
# The headers recorded for the fixture in tests/fixtures/README.md.
ARCHIVE_HEADERS = {"last-modified": "Tue, 17 Feb 2026 07:52:42 GMT", "content-length": "338453"}
ARCHIVE_URL = build_archive_url(StationYearFile(2025, "295"))
ARCHIVE_ZIP_PATH = re.compile(
    r"/Volumes/workspace/prod_raw/landing/imgw/synop_archive/file=2025_295_s/"
    r"last_modified=20260217T075242Z/sha256=[0-9a-f]{64}/"
    r"run_id=(?P<run_id>[0-9a-f-]{36})/2025_295_s\.zip"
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
        ["imgw-archive"],
        ["imgw-archive", "month"],
        ["imgw-archive", "month", "2026-13"],
        ["imgw-archive", "month", "2026-2"],
        ["imgw-archive", "month", "2026-02-01"],
        ["imgw-archive", "station-year", "2025"],
        ["imgw-archive", "station-year", "2025", "29"],
        ["imgw-archive", "station-year", "25", "295"],
        ["imgw-archive", "year", "2025", "295"],
        ["scheduled"],
        ["scheduled", "rce-pln"],
        ["scheduled", "rce-pln", "2026-10-14"],
        ["scheduled", "rce-pln", "2026-10-14T14:00:00"],
        ["scheduled", "rce-pln", "2026-10-14T16:00:00+02:00"],
        ["scheduled", "rce-pln", "20261014T140000Z"],
        ["scheduled", "imgw-archive"],
        ["scheduled", "imgw-archive", "2026-11-06T15:00:00+01:00"],
        # The current hour needs no run time, so it has no scheduled command.
        ["scheduled", "imgw", "2026-11-06T15:00:00Z"],
        ["check-pse"],
        ["check-pse", "2026-12-28"],
        ["check-pse", "2026-12-28T15:30:00"],
        ["check-pse", "2026-12-28T16:30:00+01:00"],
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
    assert "make prod-ingest RUN_TIME=2026-10-14T15:00:00Z" in stderr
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


def test_imgw_archive_station_year_stores_zip_under_settings_environment(
    http, session, files
) -> None:
    session.add_response(ARCHIVE_URL, ARCHIVE_BODY, ARCHIVE_HEADERS)

    assert main(["imgw-archive", "station-year", "2025", "295"], files=files, http=http) == 0

    zip_paths = [path for path in files.files if path.endswith(".zip")]
    assert len(zip_paths) == 1
    match = ARCHIVE_ZIP_PATH.fullmatch(zip_paths[0])
    assert match is not None
    assert UUID(match["run_id"]).version == 4
    assert files.files[zip_paths[0]] == ARCHIVE_BODY
    assert zip_paths[0].replace("2025_295_s.zip", "_SUCCESS") in files.files


def test_imgw_archive_bad_record_returns_one_with_one_line_message(
    http, session, files, capsys
) -> None:
    with zipfile.ZipFile(io.BytesIO(ARCHIVE_BODY)) as archive:
        (member,) = archive.namelist()
        first_line = archive.read(member).splitlines(keepends=True)[0]
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w") as archive:
        archive.writestr(member, first_line.replace(b'"01","01","00"', b'"01","01","24"', 1))
    body = buffer.getvalue()
    session.add_response(ARCHIVE_URL, body, {**ARCHIVE_HEADERS, "content-length": str(len(body))})

    assert main(["imgw-archive", "station-year", "2025", "295"], files=files, http=http) == 1

    stderr = capsys.readouterr().err
    assert stderr.startswith("error: ")
    assert stderr.endswith("\n")
    assert stderr.count("\n") == 1
    for part in ("2025_295_s.zip", "row 0", "GG", "01 01 24", "run the same command again"):
        assert part in stderr
    assert files.calls == []


def test_imgw_archive_month_requests_the_monthly_file(http, session, files, capsys) -> None:
    # No fixture body needed: a 404 shows which URL the CLI asked for.
    session.add(build_archive_url(MonthlyFile(2026, 10)), 404)

    assert main(["imgw-archive", "month", "2026-10"], files=files, http=http) == 1

    assert session.urls == [build_archive_url(MonthlyFile(2026, 10))]
    stderr = capsys.readouterr().err
    assert stderr.count("\n") == 1
    assert "2026_10_s.zip" in stderr
    assert "404" in stderr
    assert files.calls == []


def test_imgw_archive_same_version_twice_succeeds_and_stores_once(http, session, files) -> None:
    session.add_response(ARCHIVE_URL, ARCHIVE_BODY, ARCHIVE_HEADERS)
    session.add_response(ARCHIVE_URL, ARCHIVE_BODY, ARCHIVE_HEADERS)
    argv = ["imgw-archive", "station-year", "2025", "295"]

    assert main(argv, files=files, http=http) == 0
    assert main(argv, files=files, http=http) == 0

    assert len(files.files) == 2


MONTHLY_BODY = (
    Path(__file__).parents[2] / "fixtures" / "imgw" / "terminowe-synop-2026-02_2026-11-04.zip"
).read_bytes()
# The headers recorded for the fixture in tests/fixtures/README.md.
MONTHLY_HEADERS = {"last-modified": "Tue, 31 Mar 2026 06:41:59 GMT", "content-length": "1407644"}


def test_scheduled_rce_pln_fetches_the_day_after_the_warsaw_run_date(http, session, files) -> None:
    session.add(URL, BODY)

    assert main(["scheduled", "rce-pln", "2026-10-14T14:00:00+00:00"], files=files, http=http) == 0

    assert session.urls == [URL]
    page_paths = [path for path in files.files if path.endswith(".json")]
    assert len(page_paths) == 1
    assert PAGE_PATH.fullmatch(page_paths[0]) is not None


def test_scheduled_his_wlk_cal_fetches_the_day_before_the_warsaw_run_date(
    http, session, files
) -> None:
    url = build_report_url(HisWlkCalRow, date(2026, 10, 15))
    session.add(url, (PSE_FIXTURES / "his-wlk-cal_2026-10-15.json").read_bytes())

    assert main(["scheduled", "his-wlk-cal", "2026-10-16T14:00:00Z"], files=files, http=http) == 0

    assert session.urls == [url]
    assert any("/his-wlk-cal/business_date=2026-10-15/" in path for path in files.files)


def test_scheduled_imgw_archive_stored_and_tolerated_returns_zero(http, session, files) -> None:
    for month in range(1, 13):
        url = build_archive_url(MonthlyFile(2026, month))
        if month == 2:
            session.add_response(url, MONTHLY_BODY, MONTHLY_HEADERS)
        else:
            session.add(url, 404)

    assert main(["scheduled", "imgw-archive", "2027-01-06T15:00:00Z"], files=files, http=http) == 0

    assert [path for path in files.files if path.endswith(".zip")] != []


def test_scheduled_imgw_archive_untolerated_404_returns_one_after_later_months(
    http, session, files, capsys
) -> None:
    session.add(build_archive_url(MonthlyFile(2026, 1)), 404)
    session.add_response(build_archive_url(MonthlyFile(2026, 2)), MONTHLY_BODY, MONTHLY_HEADERS)

    assert main(["scheduled", "imgw-archive", "2026-03-05T15:00:00Z"], files=files, http=http) == 1

    assert any(path.endswith("2026_02_s.zip") for path in files.files)
    stderr = capsys.readouterr().err
    assert stderr.startswith("error: ")
    assert stderr.count("\n") == 1
    assert "2026_01_s" in stderr
    assert "404" in stderr


CHECK_PSE_ARGV = ["check-pse", "2026-12-28T15:30:00Z"]
LANDING_PSE = "/Volumes/workspace/prod_raw/landing/pse"
RCE_PLN_RUN = f"{LANDING_PSE}/rce-pln/business_date=2026-12-29/run_id=a"
HIS_WLK_CAL_RUN = f"{LANDING_PSE}/his-wlk-cal/business_date=2026-12-27/run_id=a"


def test_check_pse_returns_zero_when_both_reports_are_complete(http, session, files) -> None:
    files.files = {f"{RCE_PLN_RUN}/_SUCCESS": b"", f"{HIS_WLK_CAL_RUN}/_SUCCESS": b""}

    assert main(CHECK_PSE_ARGV, files=files, http=http) == 0

    assert session.urls == []
    assert files.calls == []


@pytest.mark.parametrize(
    ("stored", "missing"),
    [
        ([], ["rce-pln 2026-12-29", "his-wlk-cal 2026-12-27"]),
        ([f"{HIS_WLK_CAL_RUN}/_SUCCESS"], ["rce-pln 2026-12-29"]),
        ([f"{RCE_PLN_RUN}/_SUCCESS"], ["his-wlk-cal 2026-12-27"]),
        (
            [f"{HIS_WLK_CAL_RUN}/_SUCCESS", f"{RCE_PLN_RUN}/page-1.json"],
            ["rce-pln 2026-12-29"],
        ),
    ],
    ids=["both-missing", "rce-pln-missing", "his-wlk-cal-missing", "rce-pln-without-marker"],
)
def test_check_pse_returns_one_and_names_only_the_missing_dates(
    session, files, capsys, stored, missing
) -> None:
    files.files = dict.fromkeys(stored, b"")

    assert main(CHECK_PSE_ARGV, files=files, http=HttpClient(session)) == 1

    stderr = capsys.readouterr().err
    assert stderr.startswith("error: ")
    assert stderr.endswith("\n")
    assert stderr.count("\n") == 1
    named = re.findall(r"(?:rce-pln|his-wlk-cal) \d{4}-\d{2}-\d{2}", stderr)
    assert sorted(named) == sorted(missing)
    assert session.urls == []
    assert files.calls == []
