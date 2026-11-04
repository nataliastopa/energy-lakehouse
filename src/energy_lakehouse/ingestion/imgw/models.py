import re
from datetime import UTC, date, datetime, time
from decimal import Decimal
from typing import Annotated

from pydantic import BeforeValidator, Field

from energy_lakehouse.ingestion.models import SourceRow, require_str
from energy_lakehouse.timeutils import parse_iso_date

# Every number seen is a plain decimal string ("0", "0.01", "-5.5"); Decimal() alone would also
# accept "NaN", "1e3" and " 7.2". [0-9], not \d, which matches non-ASCII digits too.
_DECIMAL = re.compile(r"-?[0-9]+(\.[0-9]+)?")
# Only "17" has been seen, so whether early hours are zero-padded is unknown; both are accepted.
_HOUR = re.compile(r"[0-9]{1,2}")
_LAST_HOUR = 23


def _parse_measurement(value: object) -> Decimal | None:
    # null is the only form of a missing value seen in the API (tests/fixtures/README.md).
    if value is None:
        return None
    text = require_str(value)
    if not _DECIMAL.fullmatch(text):
        msg = f"invalid IMGW number {text!r}: expected a decimal string such as '-5.5'"
        raise ValueError(msg)
    return Decimal(text)


def _parse_hour(value: object) -> int:
    text = require_str(value)
    if not _HOUR.fullmatch(text) or int(text) > _LAST_HOUR:
        msg = f"invalid IMGW hour {text!r}: expected '0' to '23'"
        raise ValueError(msg)
    return int(text)


def _parse_date(value: object) -> date:
    return parse_iso_date(require_str(value))


type Measurement = Annotated[Decimal | None, BeforeValidator(_parse_measurement)]


class ImgwSynopRow(SourceRow):
    KNOWN_UNUSED_FIELDS = frozenset(
        {"stacja", "kierunek_wiatru", "wilgotnosc_wzgledna", "suma_opadu", "cisnienie"}
    )

    id_stacji: Annotated[str, Field(min_length=1)]
    data_pomiaru: Annotated[date, BeforeValidator(_parse_date)]
    godzina_pomiaru: Annotated[int, BeforeValidator(_parse_hour)]
    temperatura: Measurement
    predkosc_wiatru: Measurement

    @property
    def measured_at_utc(self) -> datetime:
        # An inference, not documented by IMGW: the evidence that the date and hour are UTC is in
        # tests/fixtures/README.md, "Timezone of measurement times" (ADR 0005).
        return datetime.combine(self.data_pomiaru, time(self.godzina_pomiaru), tzinfo=UTC)
