WITH comparisons AS (
    SELECT f.interval_key, f.area_key, t.technology_code AS series_code,
           f.forecast_type, f.forecast_issued_at_utc, f.source_sha256 AS forecast_source_sha256,
           g.generation_mwh AS actual_mwh, f.forecast_mwh
    FROM european_energy_analytics.smard_fact_generation_forecast f
    JOIN european_energy_analytics.smard_fact_generation_actual g
        ON g.interval_key = f.interval_key AND g.area_key = f.area_key
        AND g.technology_key = f.technology_key
    JOIN european_energy_analytics.smard_dim_market_technology t
        ON t.technology_key = f.technology_key
    WHERE t.has_day_ahead_forecast AND NOT t.is_aggregate
    UNION ALL
    SELECT f.interval_key, f.area_key, 'load', f.forecast_type, f.forecast_issued_at_utc,
           f.source_sha256, c.load_mwh, f.forecast_load_mwh
    FROM european_energy_analytics.smard_fact_consumption_forecast f
    JOIN european_energy_analytics.smard_fact_consumption_actual c
        ON c.interval_key = f.interval_key AND c.area_key = f.area_key
    UNION ALL
    SELECT f.interval_key, f.area_key, 'residual_load', f.forecast_type, f.forecast_issued_at_utc,
           f.source_sha256, c.residual_load_mwh, f.forecast_residual_load_mwh
    FROM european_energy_analytics.smard_fact_consumption_forecast f
    JOIN european_energy_analytics.smard_fact_consumption_actual c
        ON c.interval_key = f.interval_key AND c.area_key = f.area_key
), errors AS (
    SELECT *, actual_mwh - forecast_mwh AS error_mwh FROM comparisons
)
SELECT i.interval_key, i.delivery_date, i.interval_start_utc, a.area_code, e.series_code,
       e.forecast_type, e.forecast_issued_at_utc, e.forecast_source_sha256,
       e.actual_mwh, e.forecast_mwh, e.error_mwh,
       ABS(e.error_mwh) AS absolute_error_mwh,
       e.error_mwh * e.error_mwh AS squared_error_mwh2,
       ABS(e.actual_mwh) AS absolute_actual_mwh
FROM errors e
JOIN european_energy_analytics.smard_dim_market_interval i ON i.interval_key = e.interval_key
JOIN european_energy_analytics.smard_dim_market_area a ON a.area_key = e.area_key
