from copy import deepcopy
from datetime import date
from unittest.mock import Mock

import pytest

from src.analytics import publish_smard_marts as publisher
from src.analytics.publish_marts import get_columns
from src.analytics.smard_mart_config import SMARD_MARTS, load_smard_mart_sql
from src.catalog.smard_catalog import build_smard_table_inputs
from test_core_gold_publishing import FakeGlue
from test_smard_catalog import _BUCKET, _SNAPSHOT, _uris


DAY = date(2026, 3, 29)


def _simulate_clients(monkeypatch, *, broken_mart=None, fail_on=None):
    uris = _uris()
    initial = {item["Name"]: item for item in build_smard_table_inputs(uris, _BUCKET)}
    initial["analytics_generation_demand_summary"] = {"Name": "analytics_generation_demand_summary"}
    glue = FakeGlue(initial, fail_on=fail_on)
    athena = Mock()
    statements = []

    def columns(client, sql):
        name = next(name for name in SMARD_MARTS if load_smard_mart_sql(name) == sql)
        spec = SMARD_MARTS[name]
        fields = (*spec.grain, "delivery_date", "interval_start_utc", *spec.required_measures)
        return [{"Name": field, "Type": "string"} for field in fields]

    def execute(client, sql):
        statements.append(sql)
        if sql.startswith("UNLOAD"):
            return "unload"
        return next(name for name in SMARD_MARTS if f'"_staging_analytics_smard_{name}_' in sql)

    def results(QueryExecutionId):
        values = (92 * SMARD_MARTS[QueryExecutionId].rows_per_interval, 0,
                  int(QueryExecutionId == broken_mart), 0)
        return {"ResultSet": {"Rows": [
            {"Data": [{"VarCharValue": key} for key in publisher._METRICS]},
            {"Data": [{"VarCharValue": str(value)} for value in values]},
        ]}}

    monkeypatch.setattr(publisher, "execute", execute)
    monkeypatch.setattr(publisher, "get_columns", columns)
    athena.get_query_results.side_effect = results
    return uris, initial, glue, athena, statements


def test_five_marts_stage_and_validate_before_glue_switch_and_skip_repeats(monkeypatch):
    uris, initial, glue, athena, statements = _simulate_clients(monkeypatch)
    result = publisher.publish_smard_marts(uris, [DAY], _BUCKET, athena, glue)
    assert {name: item["rows"] for name, item in result.items()} == {
        f"analytics_smard_{name}": 92 * spec.rows_per_interval for name, spec in SMARD_MARTS.items()
    }
    assert len(statements) == 10
    assert "DATE '2026-03-29', 92" in statements[1]
    assert all(name.startswith("_staging_analytics_smard_") for _, name in glue.events[:10])
    assert all(glue.tables[name]["Parameters"]["smard_gold_snapshot_id"] == _SNAPSHOT for name in result)
    assert all(glue.tables[name] == item for name, item in initial.items())
    assert not any(name.startswith("_staging_") for name in glue.tables)

    repeated = publisher.publish_smard_marts(uris, [DAY], _BUCKET, athena, glue)
    assert all(item["skipped"] for item in repeated.values())
    assert len(statements) == 10
    assert len(glue.events) == 15


@pytest.mark.parametrize("failure", ["stage", "publication", "wrong gold snapshot"])
def test_failure_leaves_previous_glue_definitions_in_place(monkeypatch, failure):
    uris, initial, glue, athena, statements = _simulate_clients(
        monkeypatch, broken_mart="market_value" if failure == "stage" else None,
        fail_on="analytics_smard_market_value" if failure == "publication" else None,
    )
    existing_name = "analytics_smard_generation_demand"
    initial[existing_name] = {"Name": existing_name, "Parameters": {"prior": "true"}}
    glue.tables[existing_name] = deepcopy(initial[existing_name])
    if failure == "wrong gold snapshot":
        initial["smard_fact_day_ahead_price"]["Parameters"]["smard_gold_snapshot_id"] = "stale"
        glue.tables = deepcopy(initial)
    with pytest.raises((ValueError, RuntimeError), match="invalid Parquet|Glue publish failed|requested SMARD Gold"):
        publisher.publish_smard_marts(uris, [DAY], _BUCKET, athena, glue)
    assert glue.tables == initial
    if failure == "wrong gold snapshot":
        assert not statements
    if failure == "stage":
        assert all(name.startswith("_staging_") for _, name in glue.events)


def test_athena_metadata_retains_decimal_scale_and_glue_timestamp(monkeypatch):
    monkeypatch.setattr("src.analytics.publish_marts.execute", lambda client, sql: "query")
    client = Mock()
    client.get_query_results.return_value = {"ResultSet": {"ResultSetMetadata": {"ColumnInfo": [
        {"Name": "market_value_eur", "Type": "decimal", "Precision": 38, "Scale": 12},
        {"Name": "interval_start_utc", "Type": "timestamp(3)"},
    ]}}}
    assert get_columns(client, "SELECT 1") == [
        {"Name": "market_value_eur", "Type": "decimal(38,12)"},
        {"Name": "interval_start_utc", "Type": "timestamp"},
    ]
