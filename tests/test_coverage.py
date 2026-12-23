import sqlite3

import pandas as pd
import pytest

from src.quality.coverage import assert_observations_preserved, describe_coverage
from src.transformation.run_silver_transformation import merge_silver_snapshot
from src.quality.athena_quality import build_coverage_query


def observations(months, values=None):
    return pd.DataFrame({
        "entity_code": ["GBR"] * len(months),
        "date": pd.to_datetime(months),
        "demand_twh": values if values is not None else [1.0] * len(months),
    })


def test_late_month_and_revision_survive_merge_and_repeat():
    current = observations(["2026-07-01", "2026-09-01"], [10, 20])
    received = observations(["2026-08-01", "2026-09-01"], [15, 21])
    merged = merge_silver_snapshot(current, received, "demand")
    assert assert_observations_preserved(received, merged, "demand") == 2
    assert merged.demand_twh.tolist() == [10, 15, 21]
    pd.testing.assert_frame_equal(merged, merge_silver_snapshot(merged, received, "demand"))


def test_coverage_fails_when_cleaning_or_merge_loses_available_month():
    source = observations(["2026-08-01", "2026-09-01"])
    with pytest.raises(ValueError, match="missing"):
        assert_observations_preserved(source, source.iloc[1:], "demand")


def test_same_count_different_month_fails():
    with pytest.raises(ValueError, match="missing"):
        assert_observations_preserved(observations(["2026-08-01"]), observations(["2026-09-01"]), "demand")


def test_stale_revision_fails_even_when_keys_match():
    with pytest.raises(ValueError, match="values differ"):
        assert_observations_preserved(observations(["2026-08-01"], [12]), observations(["2026-08-01"], [11]), "demand")


def test_duplicate_target_keys_fail():
    frame = observations(["2026-08-01"])
    with pytest.raises(ValueError, match="duplicate"):
        assert_observations_preserved(frame, pd.concat([frame, frame]), "demand")


def test_latest_raw_revision_wins_and_numeric_strings_are_normalized():
    raw = observations(["2026-08-01", "2026-08-01"], ["10", "11.5"])
    assert assert_observations_preserved(raw, observations(["2026-08-01"], [11.5]), "demand") == 1


def test_source_absent_month_is_reported_but_not_invented_or_failed():
    frame = observations(["2026-07-01", "2026-09-01"])
    assert_observations_preserved(frame, frame, "demand")
    report = describe_coverage(frame, "demand", ["GBR", "DEU"])
    assert report["series"][0]["internal_unobserved_months"] == ["2026-08"]
    assert report["countries_without_observations"] == ["DEU"]
    assert report["series"][0]["first_month"] == "2026-07"
    assert report["country_counts_by_month"] == {"2026-07": 1, "2026-09": 1}


def test_series_gap_not_hidden_by_other_series_same_country_month():
    frame = observations(["2026-07-01", "2026-09-01", "2026-08-01"])
    frame["series"] = ["Solar", "Solar", "Wind"]
    report = describe_coverage(frame, "capacity", ["GBR"])
    solar = next(r for r in report["series"] if r["series"] == "Solar")
    wind = next(r for r in report["series"] if r["series"] == "Wind")
    assert solar["internal_unobserved_months"] == ["2026-08"]
    assert wind["months_behind_dataset"] == 1


@pytest.mark.parametrize("table,measure", [
    ("fact_demand", "demand_twh"),
    ("fact_carbon_intensity", "emissions_intensity_gco2_per_kwh"),
    ("fact_generation", "generation_twh"),
    ("fact_emissions", "emissions_mtco2"),
    ("fact_capacity", "capacity_gw"),
])
def test_sql_detects_missing_extra_and_changed_observations(table, measure):
    # Execute the generated relational coverage query (EXCEPT/joins) with an
    # in-memory SQL engine. No AWS credentials or network calls are needed.
    from src.quality.gold_quality import FACT_MEASURES
    db = sqlite3.connect(":memory:")
    db.execute("ATTACH DATABASE ':memory:' AS european_energy_analytics")
    series = table in ("fact_generation", "fact_emissions", "fact_capacity")
    key = "capacity_series_key" if table == "fact_capacity" else "series_key"
    dim = "dim_capacity_series" if table == "fact_capacity" else "dim_energy_series"
    measures = FACT_MEASURES[table]
    common = "date TEXT, entity_code TEXT"
    metric_schema = ', '.join(f'{m} REAL' for m in measures)
    db.execute(f"CREATE TABLE european_energy_analytics.{table[5:]} ({common}, {'series TEXT, ' if series else ''}{metric_schema})")
    db.execute(f"CREATE TABLE european_energy_analytics.{table} ({common}, {key + ' INTEGER, ' if series else ''}{metric_schema})")
    if series:
        db.execute(f"CREATE TABLE european_energy_analytics.{dim} ({key} INTEGER, series_name TEXT)")
        db.execute(f"INSERT INTO european_energy_analytics.{dim} VALUES (1, 'Solar')")
    raw = ["2026-08-01", "GBR"] + (["Solar"] if series else []) + [1.0] * len(measures)
    gold = ["2026-08-01", "GBR"] + ([1] if series else []) + [1.0] * len(measures)
    placeholders = ','.join('?' for _ in raw)
    db.execute(f"INSERT INTO european_energy_analytics.{table[5:]} VALUES ({placeholders})", raw)
    query = build_coverage_query(table)
    assert db.execute(query).fetchone()[0] == 1  # available Silver month lost
    db.execute(f"INSERT INTO european_energy_analytics.{table} VALUES ({placeholders})", gold)
    assert db.execute(query).fetchone()[0] == 0
    db.execute(f"UPDATE european_energy_analytics.{table} SET {measure}=2")
    assert db.execute(query).fetchone()[0] == 2  # stale value, equal row counts
    db.execute(f"DELETE FROM european_energy_analytics.{table[5:]}")
    assert db.execute(query).fetchone()[0] == 1  # extra Gold observation
    db.close()


def test_nullable_metric_cannot_mask_value_loss():
    source = observations(["2026-08-01"], [12.0])
    target = source.copy()
    target["demand_twh"] = pd.array([pd.NA], dtype="Float64")
    with pytest.raises(ValueError, match="values differ"):
        assert_observations_preserved(source, target, "demand")


def test_documented_pre_2010_scope_exclusion_is_allowed():
    raw = observations(["2009-12-01", "2010-01-01"])
    assert assert_observations_preserved(raw, raw.iloc[1:], "demand") == 1
