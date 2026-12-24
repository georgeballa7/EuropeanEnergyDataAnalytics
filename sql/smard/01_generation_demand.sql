WITH renewable AS (
    SELECT g.interval_key, g.area_key, SUM(g.generation_mwh) AS renewable_generation_mwh
    FROM european_energy_analytics.smard_fact_generation_actual g
    JOIN european_energy_analytics.smard_dim_market_technology t
        ON t.technology_key = g.technology_key
    WHERE t.is_renewable AND NOT t.is_aggregate
    GROUP BY g.interval_key, g.area_key
)
SELECT i.interval_key, i.delivery_date, i.interval_start_utc, a.area_code,
       r.renewable_generation_mwh, c.load_mwh,
       CAST(r.renewable_generation_mwh AS DOUBLE) / NULLIF(c.load_mwh, 0) AS renewable_share_of_load
FROM european_energy_analytics.smard_fact_consumption_actual c
JOIN renewable r ON r.interval_key = c.interval_key AND r.area_key = c.area_key
JOIN european_energy_analytics.smard_dim_market_interval i ON i.interval_key = c.interval_key
JOIN european_energy_analytics.smard_dim_market_area a ON a.area_key = c.area_key
