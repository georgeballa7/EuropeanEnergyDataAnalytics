"""Registry of the five quarter-hour SMARD reporting marts."""

from dataclasses import dataclass

from src.analytics.mart_config import PROJECT_ROOT
from src.analytics.sql_loader import read_reporting_sql


@dataclass(frozen=True)
class SmardMart:
    filename: str
    grain: tuple[str, ...]
    rows_per_interval: int
    required_measures: tuple[str, ...]


SMARD_MARTS = {
    "generation_demand": SmardMart(
        "01_generation_demand.sql", ("interval_key", "area_code"), 1,
        ("renewable_generation_mwh", "load_mwh"),
    ),
    "market_prices": SmardMart(
        "02_market_prices.sql", ("interval_key", "price_zone"), 1,
        ("price_eur_per_mwh", "is_negative_price"),
    ),
    "market_value": SmardMart(
        "03_market_value.sql", ("interval_key", "area_code", "technology_code"), 6,
        ("price_zone", "generation_mwh", "price_eur_per_mwh", "market_value_eur"),
    ),
    "forecast_accuracy": SmardMart(
        "04_forecast_accuracy.sql", ("interval_key", "area_code", "series_code"), 5,
        ("forecast_type", "forecast_source_sha256", "actual_mwh", "forecast_mwh",
         "error_mwh", "absolute_error_mwh", "squared_error_mwh2", "absolute_actual_mwh"),
    ),
    "residual_load": SmardMart(
        "05_residual_load.sql", ("interval_key", "area_code"), 1,
        ("price_zone", "price_eur_per_mwh", "residual_load_mwh", "residual_load_mw"),
    ),
}


def load_smard_mart_sql(mart_name: str) -> str:
    """Load a single read-only SQL file from the SMARD registry."""
    return read_reporting_sql(PROJECT_ROOT / "sql" / "smard" / SMARD_MARTS[mart_name].filename)
