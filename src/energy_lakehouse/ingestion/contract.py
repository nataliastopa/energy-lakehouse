import json
import logging
from collections.abc import Sequence
from decimal import Decimal

from pydantic import ValidationError

from energy_lakehouse.errors import SourceSchemaError
from energy_lakehouse.ingestion.models import SourceRow

logger = logging.getLogger(__name__)


def decode_json(body: bytes, source: str) -> object:
    # Both sources declare charset=utf-8; json.loads on bytes would also accept UTF-16 and UTF-32.
    try:
        text = body.decode("utf-8")
    except UnicodeDecodeError as err:
        msg = f"{source} response is not valid UTF-8: {err}"
        raise SourceSchemaError(msg) from err
    try:
        # Integers too: a value sent without a fraction is still a number, and must stay a Decimal.
        payload: object = json.loads(text, parse_float=Decimal, parse_int=Decimal)
    except json.JSONDecodeError as err:
        msg = f"{source} response is not valid JSON: {err}"
        raise SourceSchemaError(msg) from err
    return payload


def validate_items[RowT: SourceRow](
    items: Sequence[object], row_model: type[RowT], source: str
) -> list[RowT]:
    known_fields = row_model.model_fields.keys() | row_model.KNOWN_UNUSED_FIELDS
    unknown_fields: set[str] = set()
    rows: list[RowT] = []
    for index, raw_row in enumerate(items):
        try:
            rows.append(row_model.model_validate(raw_row))
        except ValidationError as err:
            msg = f"{source} {row_model.__name__} row {index} breaks the data contract: {err}"
            raise SourceSchemaError(msg) from err
        # model_validate in strict mode accepts only a dict here.
        if isinstance(raw_row, dict):
            unknown_fields |= raw_row.keys() - known_fields

    # A new field is not a contract break (ADR 0002), but someone should decide whether to use it.
    if unknown_fields:
        logger.warning(
            "%s %s rows have unknown fields: %s",
            source,
            row_model.__name__,
            ", ".join(sorted(unknown_fields)),
        )
    return rows
