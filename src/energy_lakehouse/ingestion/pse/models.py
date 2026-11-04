from datetime import date, datetime
from decimal import Decimal
from typing import Annotated, ClassVar

from pydantic import BaseModel, BeforeValidator, ConfigDict

from energy_lakehouse.timeutils import parse_dtime_utc


def _require_str(value: object) -> str:
    # Pydantic reports only ValueError as a validation error; a TypeError would escape as a crash.
    if not isinstance(value, str):
        msg = f"expected a JSON string, got {type(value).__name__}"
        raise ValueError(msg)
    return value


def _parse_dtime_utc(value: object) -> datetime:
    return parse_dtime_utc(_require_str(value))


def _parse_business_date(value: object) -> date:
    text = _require_str(value)
    parsed = date.fromisoformat(text)
    # fromisoformat also accepts the basic format "20261015", which PSE does not send.
    if parsed.isoformat() != text:
        msg = f"invalid PSE business_date {text!r}: expected 'YYYY-MM-DD'"
        raise ValueError(msg)
    return parsed


class PseRow(BaseModel):
    # Strict: a string or float where a Decimal is expected is a contract break, not something to
    # coerce (ADR 0002).
    model_config = ConfigDict(strict=True, frozen=True, extra="ignore")

    # Fields seen in tests/fixtures/README.md that we do not use; anything else is unknown.
    KNOWN_UNUSED_FIELDS: ClassVar[frozenset[str]]

    dtime_utc: Annotated[datetime, BeforeValidator(_parse_dtime_utc)]
    business_date: Annotated[date, BeforeValidator(_parse_business_date)]


class RcePlnRow(PseRow):
    KNOWN_UNUSED_FIELDS = frozenset(
        {"dtime", "period", "period_utc", "publication_ts", "publication_ts_utc"}
    )

    rce_pln: Decimal


class HisWlkCalRow(PseRow):
    KNOWN_UNUSED_FIELDS = frozenset(
        {
            "jg",
            "jga",
            "jgm",
            "jgo",
            "jgm1",
            "jgm2",
            "jgw1",
            "jgw2",
            "jgz1",
            "jgz2",
            "jgz3",
            "dtime",
            "jnwrb",
            "swm_p",
            "period",
            "swm_np",
            "period_utc",
            "publication_ts",
            "publication_ts_utc",
        }
    )

    pv: Decimal
    wi: Decimal
    demand: Decimal
