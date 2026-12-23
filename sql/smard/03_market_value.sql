SELECT i.interval_key, i.delivery_date, i.interval_start_utc, a.area_code,
       pa.area_code AS price_zone, t.technology_code, t.technology_name,
       g.generation_mwh, p.price_eur_per_mwh,
       g.generation_mwh * p.price_eur_per_mwh AS market_value_eur
FROM european_energy_analytics.smard_fact_generation_actual g
JOIN european_energy_analytics.smard_dim_market_interval i ON i.interval_key = g.interval_key
JOIN european_energy_analytics.smard_dim_market_area a ON a.area_key = g.area_key
JOIN european_energy_analytics.smard_dim_market_area pa ON pa.area_key = a.price_area_key
JOIN european_energy_analytics.smard_fact_day_ahead_price p
    ON p.interval_key = g.interval_key AND p.area_key = pa.area_key
    AND i.delivery_date >= a.price_area_valid_from
JOIN european_energy_analytics.smard_dim_market_technology t
    ON t.technology_key = g.technology_key
WHERE t.is_renewable AND NOT t.is_aggregate
