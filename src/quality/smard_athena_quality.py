"""Verify an explicitly selected SMARD Gold snapshot through Athena."""

from datetime import date, timedelta

from src.catalog.glue_catalog import DATABASE_NAME
from src.ingestion.smard_client import delivery_utc_bounds
from src.quality.athena_quality import run_athena_validation_query
from src.transformation.build_smard_gold_model import smard_gold_schemas


_INTERVAL = "smard_dim_market_interval"
_AREA = "smard_dim_market_area"
_TECH = "smard_dim_market_technology"
_DIMENSIONS = {_INTERVAL: "interval_key", _AREA: "area_key", _TECH: "technology_key"}
_METRICS = ("total_records", "null_required_fields", "duplicate_key_groups", "invalid_rows")


def _table(name):
    return f"{DATABASE_NAME}.{name}"


def _table_query(name, schema):
    required = " OR ".join(f"f.{field.name} IS NULL" for field in schema if not field.nullable)
    invalid_groups = ""
    if name in _DIMENSIONS:
        grain = _DIMENSIONS[name]
        joins = ""
        invalid = {
            _INTERVAL: """f.duration_minutes <> 15
                OR f.interval_end_utc <> f.interval_start_utc + INTERVAL '15' MINUTE
                OR DATE_TRUNC('minute', f.interval_start_utc) <> f.interval_start_utc
                OR MOD(MINUTE(f.interval_start_utc), 15) <> 0
                OR f.interval_key <> CAST(YEAR(f.interval_start_utc) AS BIGINT) * 100000000
                    + MONTH(f.interval_start_utc) * 1000000 + DAY(f.interval_start_utc) * 10000
                    + HOUR(f.interval_start_utc) * 100 + MINUTE(f.interval_start_utc)""",
            _AREA: """NOT (
                (f.area_key = 1 AND f.area_code = 'DE' AND f.area_type = 'country'
                    AND COALESCE(f.price_area_key = 2 AND f.price_area_valid_from = DATE '2018-10-01', FALSE))
                OR (f.area_key = 2 AND f.area_code = 'DE-LU' AND f.area_type = 'bidding_zone'
                    AND f.price_area_key IS NULL AND f.price_area_valid_from IS NULL))""",
            _TECH: "f.technology_key NOT BETWEEN 1 AND 9",
        }[name]
        if name == _TECH:
            invalid_groups = " + CASE WHEN COUNT(DISTINCT f.technology_code) <> 9 THEN 1 ELSE 0 END"
    else:
        grain = "interval_key, area_key"
        joins = f"""
LEFT JOIN {_table(_INTERVAL)} i ON i.interval_key = f.interval_key
LEFT JOIN {_table(_AREA)} a ON a.area_key = f.area_key"""
        area = "DE-LU" if name.endswith("_price") else "DE"
        invalid = f"i.interval_key IS NULL OR a.area_key IS NULL OR a.area_code <> '{area}'"
        if "technology_key" in schema.names:
            grain += ", technology_key"
            joins += f"\nLEFT JOIN {_table(_TECH)} t ON t.technology_key = f.technology_key"
            invalid += " OR t.technology_key IS NULL"
            invalid += " OR NOT t.has_day_ahead_forecast" if name.endswith("_forecast") else " OR t.is_aggregate"
        if name.endswith("_forecast"):
            invalid += " OR f.forecast_type <> 'day_ahead'"
    return f"""
SELECT COUNT(*) AS total_records,
       COUNT_IF({required}) AS null_required_fields,
       (SELECT COUNT(*) FROM (
            SELECT {grain} FROM {_table(name)}
            GROUP BY {grain} HAVING COUNT(*) > 1
        ) duplicates) AS duplicate_key_groups,
       COUNT_IF({invalid}){invalid_groups} AS invalid_rows
FROM {_table(name)} f {joins}
"""


def build_smard_validation_queries(delivery_dates) -> dict[str, tuple[str, dict[str, int]]]:
    """Build persisted table, coverage and balance checks for the selected days."""
    dates = tuple(delivery_dates)
    if not dates or any(type(day) is not date for day in dates):
        raise ValueError("Expected at least one SMARD delivery date")
    days = sorted(set(dates))
    values = []
    interval_count = 0
    for day in days:
        start, stop = delivery_utc_bounds(day, day + timedelta(days=1))
        count = (stop - start) // timedelta(minutes=15)
        interval_count += count
        values.append(
            f"(DATE '{day}', {count}, TIMESTAMP '{start:%Y-%m-%d %H:%M:%S}', "
            f"TIMESTAMP '{stop:%Y-%m-%d %H:%M:%S}')"
        )

    schemas = smard_gold_schemas()
    facts = {name: 6 if "technology_key" in fields.names else 1
             for name, fields in schemas.items() if name not in _DIMENSIONS}
    sizes = {_INTERVAL: interval_count, _AREA: 2, _TECH: 9,
             **{name: interval_count * multiplier for name, multiplier in facts.items()}}
    queries = {
        name: (_table_query(name, schema), dict(zip(_METRICS, (sizes[name], 0, 0, 0))))
        for name, schema in schemas.items()
    }

    day_values = ",\n        ".join(values)
    coverage_parts = []
    for name, multiplier in facts.items():
        coverage_parts.append(f"""
SELECT COUNT(*) AS gaps FROM {_table(_INTERVAL)} i
LEFT JOIN (
    SELECT interval_key, COUNT(*) AS records FROM {_table(name)} GROUP BY interval_key
) f ON f.interval_key = i.interval_key
WHERE COALESCE(f.records, 0) <> {multiplier}""")
    coverage_sql = "\nUNION ALL\n".join(coverage_parts)
    queries["interval_coverage"] = (f"""
WITH expected(delivery_date, records, utc_start, utc_end) AS (
    VALUES {day_values}
), observed AS (
    SELECT delivery_date, COUNT(*) AS records, MIN(interval_start_utc) AS utc_start,
           MAX(interval_end_utc) AS utc_end, COUNT(DISTINCT interval_start_utc) AS unique_intervals
    FROM {_table(_INTERVAL)} GROUP BY delivery_date
), fact_gaps AS ({coverage_sql}
)
SELECT COUNT_IF(e.delivery_date IS NULL OR o.delivery_date IS NULL OR e.records <> o.records
    OR e.utc_start <> o.utc_start OR e.utc_end <> o.utc_end OR e.records <> o.unique_intervals) AS invalid_days,
    (SELECT SUM(gaps) FROM fact_gaps) AS invalid_fact_intervals
FROM expected e FULL OUTER JOIN observed o ON e.delivery_date = o.delivery_date
""", {"invalid_days": 0, "invalid_fact_intervals": 0})

    # Apply the same 0.02 MWh rounding tolerance to every delivery interval.
    queries["load_balances"] = (f"""
WITH variable_generation AS (
    SELECT g.interval_key, g.area_key, SUM(g.generation_mwh) AS generation_mwh
    FROM {_table('smard_fact_generation_actual')} g
    JOIN {_table(_TECH)} t ON t.technology_key = g.technology_key
    WHERE t.technology_code IN ('wind_onshore', 'wind_offshore', 'solar_pv')
    GROUP BY g.interval_key, g.area_key
)
SELECT COUNT_IF(g.interval_key IS NULL OR
    ABS(c.residual_load_mwh - (c.load_mwh - g.generation_mwh)) > CAST('0.02' AS DECIMAL(20,6))) AS invalid_residual,
    COUNT_IF(ABS(c.load_including_pumps_mwh - c.load_mwh - c.pumping_mwh)
        > CAST('0.02' AS DECIMAL(20,6))) AS invalid_pumping,
    COUNT_IF(p.interval_key IS NULL) AS missing_zone_prices
FROM {_table('smard_fact_consumption_actual')} c
JOIN {_table(_INTERVAL)} i ON i.interval_key = c.interval_key
LEFT JOIN variable_generation g ON g.interval_key = c.interval_key AND g.area_key = c.area_key
LEFT JOIN {_table(_AREA)} a ON a.area_key = c.area_key AND i.delivery_date >= a.price_area_valid_from
LEFT JOIN {_table('smard_fact_day_ahead_price')} p
    ON p.interval_key = c.interval_key AND p.area_key = a.price_area_key
""", {"invalid_residual": 0, "invalid_pumping": 0, "missing_zone_prices": 0})
    return queries


def validate_smard_athena_gold(client, delivery_dates):
    """Fail closed on failed queries, unexpected results or violated expectations."""
    results = {}
    for label, (query, expected) in build_smard_validation_queries(delivery_dates).items():
        rows = run_athena_validation_query(client, query, label)
        try:
            header = [cell["VarCharValue"] for cell in rows[0]["Data"]]
            values = [int(cell["VarCharValue"]) for cell in rows[1]["Data"]]
            if len(rows) != 2 or header != list(expected) or len(values) != len(expected):
                raise ValueError("Unexpected columns or number of rows")
        except (IndexError, KeyError, TypeError, ValueError) as exc:
            raise ValueError(f"Unexpected SMARD Athena result for {label}") from exc
        result = dict(zip(header, values))
        if result != expected:
            raise ValueError(f"SMARD Athena validation failed for {label}: {result}; expected {expected}")
        results[label] = result
    return results
