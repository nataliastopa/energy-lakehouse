from collections import Counter
from collections.abc import Sequence
from datetime import UTC, date, datetime, time, timedelta

from energy_lakehouse.errors import SourceIncompleteError, SourceSchemaError
from energy_lakehouse.ingestion.contract import validate_items
from energy_lakehouse.ingestion.pse.models import PseRow
from energy_lakehouse.timeutils import (
    PERIOD_LENGTH,
    WARSAW,
    compute_period_start_utc,
    count_expected_periods,
)


def read_next_link(payload: object) -> str | None:
    if not isinstance(payload, dict) or "nextLink" not in payload:
        return None
    next_link = payload["nextLink"]
    # The OpenAPI spec declares a string; no sample shows null, so null is a contract break.
    if not isinstance(next_link, str):
        msg = f"PSE nextLink must be a string, got {type(next_link).__name__}"
        raise SourceSchemaError(msg)
    return next_link


def validate_rows[RowT: PseRow](payload: object, row_model: type[RowT]) -> list[RowT]:
    if not isinstance(payload, dict) or not isinstance(payload.get("value"), list):
        msg = "PSE response must be a JSON object with a 'value' array"
        raise SourceSchemaError(msg)

    return validate_items(payload["value"], row_model, "PSE")


def check_completeness(rows: Sequence[PseRow], business_date: date) -> None:
    other_dates = {row.business_date for row in rows} - {business_date}
    if other_dates:
        found = ", ".join(str(d) for d in sorted(other_dates))
        msg = f"PSE rows for {business_date} contain other business_date values: {found}"
        raise SourceIncompleteError(msg)

    # A dropped row plus a duplicated one would still match the expected count.
    counts = Counter(row.dtime_utc for row in rows)
    duplicates = sorted(dtime_utc for dtime_utc, count in counts.items() if count > 1)
    if duplicates:
        found = ", ".join(d.isoformat() for d in duplicates)
        msg = f"PSE rows for {business_date} have duplicate dtime_utc values: {found}"
        raise SourceIncompleteError(msg)

    expected = count_expected_periods(business_date)
    # Silver quarantines a day with such a period, with nothing but a warning in its log.
    day_start_utc = datetime.combine(business_date, time(0), tzinfo=WARSAW).astimezone(UTC)
    day_length = expected * PERIOD_LENGTH
    for dtime_utc in sorted(counts):
        offset = compute_period_start_utc(dtime_utc) - day_start_utc
        if not timedelta(0) <= offset < day_length or offset % PERIOD_LENGTH:
            msg = (
                f"PSE rows for {business_date} have dtime_utc {dtime_utc.isoformat()}, which does "
                "not end a 15-minute period of that day"
            )
            raise SourceIncompleteError(msg)

    if len(rows) != expected:
        msg = f"PSE rows for {business_date}: expected {expected} periods, got {len(rows)}"
        raise SourceIncompleteError(msg)
