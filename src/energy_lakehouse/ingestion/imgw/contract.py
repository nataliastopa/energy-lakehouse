from collections import Counter
from collections.abc import Sequence
from datetime import datetime

from energy_lakehouse.errors import SourceIncompleteError, SourceSchemaError
from energy_lakehouse.ingestion.contract import validate_items
from energy_lakehouse.ingestion.imgw.models import ImgwSynopRow


def validate_synop(payload: object) -> list[ImgwSynopRow]:
    if not isinstance(payload, list):
        msg = "IMGW synop response must be a JSON array of station objects"
        raise SourceSchemaError(msg)
    return validate_items(payload, ImgwSynopRow, "IMGW")


def check_consistency(rows: Sequence[ImgwSynopRow]) -> datetime:
    # No row count: the number of stations is not fixed, so a missing station is not an error
    # (ADR 0005).
    if not rows:
        msg = "IMGW synop response has no rows"
        raise SourceIncompleteError(msg)

    # The raw partition is taken from the rows, so they must all describe the same hour.
    hours = sorted({row.measured_at_utc for row in rows})
    if len(hours) > 1:
        found = ", ".join(hour.isoformat() for hour in hours)
        msg = f"IMGW synop rows have more than one measurement hour: {found}"
        raise SourceIncompleteError(msg)

    counts = Counter(row.id_stacji for row in rows)
    duplicates = sorted(id_stacji for id_stacji, count in counts.items() if count > 1)
    if duplicates:
        msg = f"IMGW synop rows have duplicate id_stacji values: {', '.join(duplicates)}"
        raise SourceIncompleteError(msg)
    return hours[0]
