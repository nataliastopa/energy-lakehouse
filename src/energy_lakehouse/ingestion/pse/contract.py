import json
import logging
from collections import Counter
from collections.abc import Sequence
from datetime import date
from decimal import Decimal

from pydantic import ValidationError

from energy_lakehouse.errors import SourceIncompleteError, SourceSchemaError
from energy_lakehouse.ingestion.pse.models import PseRow
from energy_lakehouse.timeutils import count_expected_periods

logger = logging.getLogger(__name__)


def decode_body(body: str) -> object:
    try:
        # Integers too: a value sent without a fraction is still a number, and must stay a Decimal.
        payload: object = json.loads(body, parse_float=Decimal, parse_int=Decimal)
    except json.JSONDecodeError as err:
        msg = f"PSE response is not valid JSON: {err}"
        raise SourceSchemaError(msg) from err
    return payload


def validate_rows[RowT: PseRow](payload: object, row_model: type[RowT]) -> list[RowT]:
    if not isinstance(payload, dict) or not isinstance(payload.get("value"), list):
        msg = "PSE response must be a JSON object with a 'value' array"
        raise SourceSchemaError(msg)

    known_fields = row_model.model_fields.keys() | row_model.KNOWN_UNUSED_FIELDS
    unknown_fields: set[str] = set()
    rows: list[RowT] = []
    for index, raw_row in enumerate(payload["value"]):
        try:
            rows.append(row_model.model_validate(raw_row))
        except ValidationError as err:
            msg = f"PSE {row_model.__name__} row {index} breaks the data contract: {err}"
            raise SourceSchemaError(msg) from err
        unknown_fields |= raw_row.keys() - known_fields

    # A new field is not a contract break (ADR 0002), but someone should decide whether to use it.
    if unknown_fields:
        logger.warning(
            "PSE %s rows have unknown fields: %s",
            row_model.__name__,
            ", ".join(sorted(unknown_fields)),
        )
    return rows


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
    if len(rows) != expected:
        msg = f"PSE rows for {business_date}: expected {expected} periods, got {len(rows)}"
        raise SourceIncompleteError(msg)
