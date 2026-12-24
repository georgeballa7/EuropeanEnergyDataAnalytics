SELECT i.interval_key, i.delivery_date, i.interval_start_utc, i.source_start_local,
       i.utc_offset_minutes, i.iso_weekday, i.is_weekend, i.season,
       a.area_code AS price_zone, p.price_eur_per_mwh,
       p.price_eur_per_mwh < 0 AS is_negative_price
FROM european_energy_analytics.smard_fact_day_ahead_price p
JOIN european_energy_analytics.smard_dim_market_interval i ON i.interval_key = p.interval_key
JOIN european_energy_analytics.smard_dim_market_area a ON a.area_key = p.area_key
