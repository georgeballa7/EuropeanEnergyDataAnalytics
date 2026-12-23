WITH intervals AS (
    SELECT i.interval_key, i.delivery_date, i.interval_start_utc, a.area_code,
           pa.area_code AS price_zone, p.price_eur_per_mwh, c.residual_load_mwh,
           c.residual_load_mwh * 4 AS residual_load_mw
    FROM european_energy_analytics.smard_fact_consumption_actual c
    JOIN european_energy_analytics.smard_dim_market_interval i ON i.interval_key = c.interval_key
    JOIN european_energy_analytics.smard_dim_market_area a ON a.area_key = c.area_key
    JOIN european_energy_analytics.smard_dim_market_area pa ON pa.area_key = a.price_area_key
    JOIN european_energy_analytics.smard_fact_day_ahead_price p
        ON p.interval_key = c.interval_key AND p.area_key = pa.area_key
        AND i.delivery_date >= a.price_area_valid_from
), previous AS (
    SELECT *,
           LAG(interval_start_utc) OVER (PARTITION BY area_code ORDER BY interval_start_utc) AS previous_start_utc,
           LAG(residual_load_mw) OVER (PARTITION BY area_code ORDER BY interval_start_utc) AS previous_load_mw
    FROM intervals
)
SELECT interval_key, delivery_date, interval_start_utc, area_code, price_zone, price_eur_per_mwh,
       residual_load_mwh, residual_load_mw,
       CASE WHEN interval_start_utc = previous_start_utc + INTERVAL '15' MINUTE
            THEN residual_load_mw - previous_load_mw END AS residual_ramp_mw
FROM previous
