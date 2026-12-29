import re
from datetime import UTC, date, datetime, time, timedelta
from zoneinfo import ZoneInfo

WARSAW = ZoneInfo("Europe/Warsaw")
# datetime.fromisoformat also accepts the basic format, a space separator and -00:00, and it
# silently drops fraction digits after the sixth; the shape is checked first so none slips through.
# [0-9], not \d, which matches non-ASCII digits too.
_ISO_UTC_DATETIME = re.compile(
    r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(?:\.[0-9]{1,6})?(?:Z|\+00:00)"
)
PERIOD_LENGTH = timedelta(minutes=15)
DTIME_UTC_FORMAT = "%Y-%m-%d %H:%M:%S"
# PSE sent 6 fraction digits up to business date 2024-10-23 and 3 since (ADR 0014). strptime also
# accepts unpadded fields, so the shape is checked first.
_PUBLICATION_TS_UTC = re.compile(
    r"[0-9]{4}-[0-9]{2}-[0-9]{2} [0-9]{2}:[0-9]{2}:[0-9]{2}\.[0-9]{1,6}"
)


def count_expected_periods(business_date: date) -> int:
    # Warsaw DST changes happen at 02:00/03:00, so local midnight is never skipped or repeated.
    start = datetime.combine(business_date, time(0), tzinfo=WARSAW)
    end = datetime.combine(business_date + timedelta(days=1), time(0), tzinfo=WARSAW)
    # Subtracting datetimes that share a tzinfo ignores the offset, so compare in UTC.
    periods, remainder = divmod(end.astimezone(UTC) - start.astimezone(UTC), PERIOD_LENGTH)
    # Guards against tz database anomalies; unreachable for any business date we ingest.
    if remainder:  # pragma: no cover
        msg = f"length of {business_date} in {WARSAW} is not a multiple of {PERIOD_LENGTH}"
        raise ValueError(msg)
    return periods


def parse_dtime_utc(value: str) -> datetime:
    msg = f"invalid PSE dtime_utc {value!r}: expected 'YYYY-MM-DD HH:MM:SS' in UTC"
    try:
        parsed = datetime.strptime(value, DTIME_UTC_FORMAT).replace(tzinfo=UTC)
    except ValueError as err:
        raise ValueError(msg) from err
    # strptime also accepts unpadded fields such as "1:15:00".
    if parsed.strftime(DTIME_UTC_FORMAT) != value:
        raise ValueError(msg)
    return parsed


def parse_publication_ts_utc(value: str) -> datetime:
    msg = (
        f"invalid PSE publication_ts_utc {value!r}: expected 'YYYY-MM-DD HH:MM:SS.fff' in UTC, "
        "with 1 to 6 fraction digits"
    )
    if not _PUBLICATION_TS_UTC.fullmatch(value):
        raise ValueError(msg)
    try:
        return datetime.strptime(value, f"{DTIME_UTC_FORMAT}.%f").replace(tzinfo=UTC)
    except ValueError as err:
        raise ValueError(msg) from err


def parse_iso_date(value: str) -> date:
    msg = f"invalid date {value!r}: expected 'YYYY-MM-DD'"
    try:
        parsed = date.fromisoformat(value)
    except ValueError as err:
        raise ValueError(msg) from err
    # fromisoformat also accepts the basic format "20261015" and week dates.
    if parsed.isoformat() != value:
        raise ValueError(msg)
    return parsed


def parse_iso_utc_datetime(value: str) -> datetime:
    msg = f"invalid run time {value!r}: expected 'YYYY-MM-DDTHH:MM:SS[.ffffff]' with Z or +00:00"
    if not _ISO_UTC_DATETIME.fullmatch(value):
        raise ValueError(msg)
    try:
        return datetime.fromisoformat(value)
    except ValueError as err:
        raise ValueError(msg) from err


def to_warsaw_date(moment: datetime) -> date:
    # astimezone on a naive datetime would silently assume the process time zone.
    if moment.tzinfo is None:
        msg = f"expected a timezone-aware datetime, got {moment!r}"
        raise ValueError(msg)
    return moment.astimezone(WARSAW).date()


def compute_period_start_utc(dtime_utc: datetime) -> datetime:
    if dtime_utc.utcoffset() != timedelta(0):
        msg = f"dtime_utc must be timezone-aware UTC, got {dtime_utc!r}"
        raise ValueError(msg)
    # PSE dtime_utc marks the end of the 15-minute period (ADR 0002).
    return dtime_utc - PERIOD_LENGTH
