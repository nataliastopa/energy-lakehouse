import hashlib
from dataclasses import dataclass
from datetime import datetime

from energy_lakehouse.ingestion.http import HttpClient
from energy_lakehouse.ingestion.imgw.archive.catalog import ArchiveFile, build_archive_url
from energy_lakehouse.ingestion.imgw.archive.contract import (
    check_content_length,
    check_rows,
    parse_last_modified,
    read_member,
)


@dataclass(frozen=True)
class ArchiveFetchResult:
    file: ArchiveFile
    body: bytes
    last_modified_utc: datetime
    sha256: str


def fetch_archive_file(http: HttpClient, file: ArchiveFile) -> ArchiveFetchResult:
    # One GET, no separate HEAD: the version label must come from the response that is stored.
    response = http.get_response(build_archive_url(file))
    last_modified_utc = parse_last_modified(response.headers)
    # Before opening the zip, so a truncated download is reported as such.
    check_content_length(response.body, response.headers)
    check_rows(read_member(response.body, file), file)
    sha256 = hashlib.sha256(response.body).hexdigest()
    return ArchiveFetchResult(file, response.body, last_modified_utc, sha256)
