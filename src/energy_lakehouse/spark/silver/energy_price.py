from pyspark.sql import DataFrame

from energy_lakehouse.spark.schemas import (
    ENERGY_PRICE_QUARANTINE_SCHEMA,
    ENERGY_PRICE_SCHEMA,
    RCE_PLN_PAGE_SCHEMA,
)
from energy_lakehouse.spark.silver.pse_days import (
    count_expected_periods,
    parse_pse_pages,
    split_complete_days,
)

# count_expected_periods was defined here before the shared module existed (ADR 0018).
__all__ = ["count_expected_periods", "parse_rce_pln_pages", "split_energy_price"]

_REPORT = "rce-pln"
_VALUES = {"rce_pln": "price_pln_per_mwh"}


def parse_rce_pln_pages(bronze: DataFrame) -> DataFrame:
    return parse_pse_pages(bronze, RCE_PLN_PAGE_SCHEMA, _REPORT, _VALUES)


def split_energy_price(bronze: DataFrame) -> tuple[DataFrame, DataFrame]:
    """Silver rows of complete days and quarantine rows of incomplete ones, from bronze pages."""
    return split_complete_days(
        parse_rce_pln_pages(bronze), ENERGY_PRICE_SCHEMA, ENERGY_PRICE_QUARANTINE_SCHEMA
    )
