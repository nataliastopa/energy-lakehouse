from pyspark.sql import DataFrame

from energy_lakehouse.spark.schemas import (
    GRID_GENERATION_QUARANTINE_SCHEMA,
    GRID_GENERATION_SCHEMA,
    HIS_WLK_CAL_PAGE_SCHEMA,
)
from energy_lakehouse.spark.silver.pse_days import parse_pse_pages, split_complete_days

_REPORT = "his-wlk-cal"
# Units: MW is inferred from PSE UI labels, no PSE source states it (ADR 0002, ADR 0018).
_VALUES = {"pv": "pv_generation_mw", "wi": "wind_generation_mw", "demand": "demand_mw"}


def parse_his_wlk_cal_pages(bronze: DataFrame) -> DataFrame:
    return parse_pse_pages(bronze, HIS_WLK_CAL_PAGE_SCHEMA, _REPORT, _VALUES)


def split_grid_generation(bronze: DataFrame) -> tuple[DataFrame, DataFrame]:
    """Silver rows of complete days and quarantine rows of incomplete ones, from bronze pages."""
    return split_complete_days(
        parse_his_wlk_cal_pages(bronze), GRID_GENERATION_SCHEMA, GRID_GENERATION_QUARANTINE_SCHEMA
    )
