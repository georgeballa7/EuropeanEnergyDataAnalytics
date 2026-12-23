"""Build and validate the SMARD star schema for one Berlin delivery day."""

from datetime import date, timedelta
from typing import NamedTuple
from zoneinfo import ZoneInfo

import pyarrow as pa

from src.ingestion.smard_client import EXPORTS, SmardDataError, delivery_utc_bounds
from src.transformation.smard_silver import smard_silver_schema


_BERLIN = ZoneInfo("Europe/Berlin")
_QUARTER = timedelta(minutes=15)
_TIME_FORMAT = "%d.%m.%Y %H:%M"
_DE_LU_FROM = date(2018, 10, 1)


class _Technology(NamedTuple):
    key: int
    code: str
    name: str
    renewable: bool
    variable_renewable: bool
    has_forecast: bool
    aggregate: bool


# Keys are stable across delivery days and revisions.
_AREAS = [
    (1, "DE", "Deutschland", "country", 2, _DE_LU_FROM),
    (2, "DE-LU", "Deutschland/Luxemburg", "bidding_zone", None, None),
]
_TECHNOLOGIES = [
    _Technology(1, "biomass", "Biomasse", True, False, False, False),
    _Technology(2, "hydro", "Wasserkraft", True, False, False, False),
    _Technology(3, "wind_offshore", "Wind Offshore", True, True, True, False),
    _Technology(4, "wind_onshore", "Wind Onshore", True, True, True, False),
    _Technology(5, "solar_pv", "Photovoltaik", True, True, True, False),
    _Technology(6, "other_renewables", "Sonstige Erneuerbare", True, False, False, False),
    _Technology(7, "total", "Gesamt", False, False, True, True),
    _Technology(8, "solar_and_wind", "Photovoltaik und Wind", True, True, True, True),
    _Technology(9, "other", "Sonstige", False, False, True, True),
]
_FACT_MEASURES = {
    "generation_actual": ("generation_mwh",),
    "generation_forecast": ("forecast_mwh",),
    "consumption_actual": ("load_mwh", "load_including_pumps_mwh", "pumping_mwh", "residual_load_mwh"),
    "consumption_forecast": ("forecast_load_mwh", "forecast_residual_load_mwh"),
    "day_ahead_price": ("price_eur_per_mwh",),
}
_TIME_FIELDS = (
    "interval_key", "interval_start_utc", "interval_end_utc", "delivery_date",
    "utc_offset_minutes", "source_start_local", "source_end_local",
)


def _column_table(rows, schema):
    return pa.Table.from_arrays(list(zip(*rows)), schema=schema)


_AREA_SCHEMA = pa.schema([
    pa.field("area_key", pa.int16(), nullable=False),
    pa.field("area_code", pa.string(), nullable=False),
    pa.field("area_name", pa.string(), nullable=False),
    pa.field("area_type", pa.string(), nullable=False),
    ("price_area_key", pa.int16()), ("price_area_valid_from", pa.date32()),
])
_TECHNOLOGY_SCHEMA = pa.schema([
    pa.field(name, kind, nullable=False) for name, kind in [
        ("technology_key", pa.int16()), ("technology_code", pa.string()),
        ("technology_name", pa.string()), ("is_renewable", pa.bool_()),
        ("is_variable_renewable", pa.bool_()), ("has_day_ahead_forecast", pa.bool_()),
        ("is_aggregate", pa.bool_()),
    ]
])


def _expected_intervals(delivery_date):
    start, stop = delivery_utc_bounds(delivery_date, delivery_date + timedelta(days=1))
    expected = {}
    while start < stop:
        local = start.astimezone(_BERLIN)
        printed_end = local.replace(tzinfo=None) + _QUARTER
        end = start + _QUARTER
        key = int(start.strftime("%Y%m%d%H%M"))
        expected[key] = dict(zip(_TIME_FIELDS, (
            key, start, end, delivery_date, local.utcoffset() // timedelta(minutes=1),
            local.strftime(_TIME_FORMAT), printed_end.strftime(_TIME_FORMAT),
        )))
        start = end
    return expected


def _interval_schema():
    silver_schema = smard_silver_schema("day_ahead_price")
    return pa.schema([silver_schema.field(name) for name in _TIME_FIELDS] + [
        pa.field("duration_minutes", pa.int16(), nullable=False),
        pa.field("iso_weekday", pa.int8(), nullable=False),
        pa.field("is_weekend", pa.bool_(), nullable=False),
        pa.field("season", pa.string(), nullable=False),
        pa.field("is_dst", pa.bool_(), nullable=False),
    ])


def _interval_dimension(expected, delivery_date):
    season = ("winter", "spring", "summer", "autumn")[(delivery_date.month % 12) // 3]
    weekday = delivery_date.isoweekday()
    return pa.Table.from_pylist([
        dict(row, duration_minutes=15, iso_weekday=weekday, is_weekend=weekday >= 6,
             season=season, is_dst=bool(row["interval_start_utc"].astimezone(_BERLIN).dst()))
        for row in expected.values()
    ], schema=_interval_schema())


def _fact_value_columns(dataset):
    columns = ["source_sha256", "retrieved_at_utc", *_FACT_MEASURES[dataset]]
    if dataset.endswith("_forecast"):
        columns.extend(["forecast_type", "forecast_issued_at_utc"])
    return columns


def _fact_schema(dataset):
    silver_schema = smard_silver_schema(dataset)
    fields = [silver_schema.field("interval_key"), pa.field("area_key", pa.int16(), nullable=False)]
    if dataset.startswith("generation_"):
        fields.append(pa.field("technology_key", pa.int16(), nullable=False))
    return pa.schema(fields + [silver_schema.field(name) for name in _fact_value_columns(dataset)])


def smard_gold_schemas() -> dict[str, pa.Schema]:
    """Return the Parquet schemas used by the Gold builder and Glue catalog."""
    return {
        "smard_dim_market_interval": _interval_schema(),
        "smard_dim_market_area": _AREA_SCHEMA,
        "smard_dim_market_technology": _TECHNOLOGY_SCHEMA,
        **{f"smard_fact_{dataset}": _fact_schema(dataset) for dataset in EXPORTS},
    }


def _build_fact(dataset, table, expected):
    silver_schema = smard_silver_schema(dataset)
    if not table.schema.equals(silver_schema):
        raise SmardDataError(f"{dataset}: unexpected Silver schema")
    for field in silver_schema:
        if not field.nullable and table[field.name].null_count:
            raise SmardDataError(f"{dataset}: null in required field {field.name}")

    tech_column = {"generation_actual": "technology_code", "generation_forecast": "forecast_series"}.get(dataset)
    technologies = {item.code: item for item in _TECHNOLOGIES}
    if tech_column == "technology_code":
        allowed = {item.code for item in _TECHNOLOGIES if not item.aggregate}
    elif tech_column == "forecast_series":
        allowed = {item.code for item in _TECHNOLOGIES if item.has_forecast}
    else:
        allowed = {None}
    area_code = EXPORTS[dataset].area
    area_key = next(row[0] for row in _AREAS if row[1] == area_code)
    columns = _fact_value_columns(dataset)

    keys = set()
    rows = []
    for row in table.to_pylist():
        interval = row["interval_key"]
        if interval not in expected or any(row[field] != expected[interval][field] for field in _TIME_FIELDS):
            raise SmardDataError(f"{dataset}: invalid interval metadata for {interval}")
        if row["area_code"] != area_code:
            raise SmardDataError(f"{dataset}: unexpected area {row['area_code']}")
        tech = row[tech_column] if tech_column else None
        if tech not in allowed:
            raise SmardDataError(f"{dataset}: unexpected technology or forecast series {tech}")
        key = (interval, tech)
        if key in keys:
            raise SmardDataError(f"{dataset}: duplicate key {key}")
        keys.add(key)
        fact = dict(interval_key=interval, area_key=area_key, **{name: row[name] for name in columns})
        if tech_column:
            technology = technologies[tech]
            if tech_column == "forecast_series" and row["is_aggregate"] != technology.aggregate:
                raise SmardDataError(f"{dataset}: incorrect aggregate flag for {tech}")
            fact["technology_key"] = technology.key
        if dataset.endswith("_forecast") and row["forecast_type"] != "day_ahead":
            raise SmardDataError(f"{dataset}: unexpected forecast type {row['forecast_type']}")
        rows.append(fact)

    if len(keys) != len(expected) * len(allowed):
        raise SmardDataError(f"{dataset}: incomplete intervals or series")
    return pa.Table.from_pylist(rows, schema=_fact_schema(dataset))


def build_smard_gold_model(delivery_date: date, silver: dict[str, pa.Table]) -> dict[str, pa.Table]:
    """Build three dimensions and five validated fact tables for one delivery day."""
    if silver.keys() != EXPORTS.keys():
        raise SmardDataError("Expected five SMARD Silver datasets")
    if delivery_date < _DE_LU_FROM:
        raise SmardDataError("DE to DE-LU price-zone mapping is unavailable for this delivery date")
    expected = _expected_intervals(delivery_date)
    gold = {
        "smard_dim_market_interval": _interval_dimension(expected, delivery_date),
        "smard_dim_market_area": _column_table(_AREAS, _AREA_SCHEMA),
        "smard_dim_market_technology": _column_table(_TECHNOLOGIES, _TECHNOLOGY_SCHEMA),
    }
    gold.update({
        f"smard_fact_{dataset}": _build_fact(dataset, silver[dataset], expected)
        for dataset in EXPORTS
    })
    return gold
