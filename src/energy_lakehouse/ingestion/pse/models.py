from datetime import date, datetime
from decimal import Decimal
from typing import Annotated

from pydantic import BeforeValidator, Field

from energy_lakehouse.ingestion.models import SourceRow, require_str
from energy_lakehouse.timeutils import parse_dtime_utc, parse_iso_date


def _parse_dtime_utc(value: object) -> datetime:
    return parse_dtime_utc(require_str(value))


def _parse_business_date(value: object) -> date:
    return parse_iso_date(require_str(value))


class PseRow(SourceRow):
    dtime_utc: Annotated[datetime, BeforeValidator(_parse_dtime_utc)]
    business_date: Annotated[date, BeforeValidator(_parse_business_date)]


class RcePlnRow(PseRow):
    KNOWN_UNUSED_FIELDS = frozenset(
        {"dtime", "period", "period_utc", "publication_ts", "publication_ts_utc"}
    )

    # Silver stores decimal(12,5) and Spark would round extra decimals silently (ADR 0014).
    rce_pln: Annotated[Decimal, Field(max_digits=12, decimal_places=5)]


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

    # Silver stores decimal(12,5) and Spark would round extra decimals silently (ADR 0018).
    pv: Annotated[Decimal, Field(max_digits=12, decimal_places=5)]
    wi: Annotated[Decimal, Field(max_digits=12, decimal_places=5)]
    demand: Annotated[Decimal, Field(max_digits=12, decimal_places=5)]
