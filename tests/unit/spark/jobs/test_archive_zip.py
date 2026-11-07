import shutil
import zipfile
from pathlib import Path

import pytest

from energy_lakehouse.errors import RawLayoutError
from energy_lakehouse.spark.jobs.archive_zip import RawFile, check_member_names, read_csv_members

FIXTURE = (
    Path(__file__).parents[3] / "fixtures" / "imgw" / "terminowe-synop-2025-295_2026-11-03.zip"
)
VERSION = "file=2025_295_s/last_modified=20260217T075242Z/sha256=" + "ab" * 32
RUN_ID = "run_id=0f8b2c4e-5d6a-4b7c-8d9e-0a1b2c3d4e5f"


def _write_run(tmp_path: Path) -> Path:
    run_dir = tmp_path / "imgw" / "synop_archive" / VERSION / RUN_ID
    run_dir.mkdir(parents=True)
    shutil.copyfile(FIXTURE, run_dir / "2025_295_s.zip")
    (run_dir / "_SUCCESS").touch()
    return run_dir


def test_reads_each_csv_member_decoded_from_cp1250(tmp_path: Path) -> None:
    run_dir = _write_run(tmp_path)
    with zipfile.ZipFile(FIXTURE) as archive:
        expected_body = archive.read("s_t_295_2025.csv").decode("cp1250")

    actual = read_csv_members(str(run_dir))

    assert actual == (RawFile(file_path=f"{run_dir}/s_t_295_2025.csv", body=expected_body),)
    # 0xa3 is Ł in cp1250; a UTF-8 or Latin-1 read would not give this.
    assert "BIAŁYSTOK" in actual[0].body


def test_a_run_file_that_is_not_a_zip_fails(tmp_path: Path) -> None:
    run_dir = _write_run(tmp_path)
    (run_dir / "notes.txt").touch()

    with pytest.raises(zipfile.BadZipFile):
        read_csv_members(str(run_dir))


def test_member_names_of_the_fixture_pass() -> None:
    with zipfile.ZipFile(FIXTURE) as archive:
        check_member_names("2025_295_s.zip", archive.namelist())


@pytest.mark.parametrize(
    "names",
    [
        pytest.param(["s_t_295_2025.csv", "Opis.txt"], id="non-csv-member"),
        pytest.param(["s_t_295_2025.CSV"], id="upper-case-extension"),
        pytest.param(["data/"], id="directory-member"),
        pytest.param([], id="no-members"),
    ],
)
def test_member_names_reject(names: list[str]) -> None:
    with pytest.raises(RawLayoutError, match=r"2025_295_s\.zip"):
        check_member_names("2025_295_s.zip", names)
