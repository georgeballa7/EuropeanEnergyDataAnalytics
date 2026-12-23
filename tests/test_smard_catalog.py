from copy import deepcopy
from datetime import date
from unittest.mock import Mock

import pytest

from src.catalog.glue_catalog import DATABASE_NAME, GOLD_TABLE_SCHEMAS
from src.catalog.smard_catalog import build_smard_table_inputs, publish_smard_gold
from src.quality.athena_quality import WORKGROUP
from src.quality.smard_athena_quality import build_smard_validation_queries, validate_smard_athena_gold
from src.transformation.build_smard_gold_model import smard_gold_schemas
from test_core_gold_publishing import FakeGlue


_DAYS = (date(2026, 3, 29), date(2026, 10, 25))
_BUCKET = "test-bucket"
_SNAPSHOT = "a" * 64


def _uris():
    return {name: f"s3://{_BUCKET}/gold_snapshots/{name}/{_SNAPSHOT}/{name}.parquet"
            for name in smard_gold_schemas()}


def _athena_client(failure=None):
    client = Mock()
    queries = build_smard_validation_queries(_DAYS)
    labels = {query: label for label, (query, _) in queries.items()}
    client.start_query_execution.side_effect = lambda **args: {
        "QueryExecutionId": labels[args["QueryString"]],
    }
    client.get_query_execution.return_value = {"QueryExecution": {"Status": {"State": "SUCCEEDED"}}}

    def results(QueryExecutionId):
        counts = queries[QueryExecutionId][1].copy()
        if QueryExecutionId == failure:
            counts[list(counts)[-1]] = 1
        return {"ResultSet": {"Rows": [
            {"Data": [{"VarCharValue": key} for key in counts]},
            {"Data": [{"VarCharValue": str(value)} for value in counts.values()]},
        ]}}

    client.get_query_results.side_effect = results
    return client


def test_glue_definitions_match_parquet_types_and_isolate_smard():
    tables = {item["Name"]: item for item in build_smard_table_inputs(_uris(), _BUCKET)}
    assert len(tables) == 8
    assert not tables.keys() & GOLD_TABLE_SCHEMAS.keys()
    for name, table in tables.items():
        assert table["StorageDescriptor"]["Location"] == f"s3://{_BUCKET}/gold_snapshots/{name}/{_SNAPSHOT}/"
        assert table["Parameters"]["smard_gold_snapshot_id"] == _SNAPSHOT
    price = {col["Name"]: col["Type"] for col in tables["smard_fact_day_ahead_price"]["StorageDescriptor"]["Columns"]}
    assert price == {
        "interval_key": "bigint", "area_key": "smallint", "source_sha256": "string",
        "retrieved_at_utc": "timestamp", "price_eur_per_mwh": "decimal(20,6)",
    }


@pytest.mark.parametrize("problem", ["missing", "different snapshot", "wrong bucket"])
def test_invalid_snapshot_is_rejected_before_glue_writes(problem):
    locations = _uris()
    name = "smard_fact_day_ahead_price"
    if problem == "missing":
        del locations[name]
    elif problem == "different snapshot":
        locations[name] = locations[name].replace(_SNAPSHOT, "b" * 64)
    else:
        locations[name] = locations[name].replace(_BUCKET, "other")
    glue, athena = Mock(), _athena_client()
    with pytest.raises(ValueError):
        publish_smard_gold(locations, _DAYS, _BUCKET, glue, athena)
    assert glue.mock_calls == []
    athena.start_query_execution.assert_not_called()


def test_publish_switches_eight_smard_tables_before_athena_checks():
    original = {"dim_date": {"Name": "dim_date"}}
    glue, athena = FakeGlue(original), _athena_client()
    start = athena.start_query_execution.side_effect

    def start_after_glue(**params):
        assert set(glue.tables) == _uris().keys() | original.keys()
        assert params["WorkGroup"] == WORKGROUP
        assert params["QueryExecutionContext"] == {"Database": DATABASE_NAME}
        return start(**params)

    athena.start_query_execution.side_effect = start_after_glue
    results = publish_smard_gold(_uris(), _DAYS, _BUCKET, glue, athena)
    assert len(results) == 10
    assert results["smard_fact_generation_actual"]["total_records"] == 1152
    assert results["smard_fact_consumption_actual"]["total_records"] == 192
    assert glue.tables["dim_date"] == original["dim_date"]
    coverage, _ = build_smard_validation_queries(_DAYS)["interval_coverage"]
    assert "(DATE '2026-03-29', 92," in coverage
    assert "(DATE '2026-10-25', 100," in coverage


@pytest.mark.parametrize("failure", ["athena", "glue"])
def test_publication_rolls_back_existing_and_new_tables(failure):
    original = {
        "dim_date": {"Name": "dim_date"},
        "smard_dim_market_interval": {"Name": "smard_dim_market_interval", "Parameters": {"prior": "true"}},
    }
    glue = FakeGlue(deepcopy(original), fail_on="smard_dim_market_technology" if failure == "glue" else None)
    client = _athena_client(failure="load_balances" if failure == "athena" else None)
    with pytest.raises((ValueError, RuntimeError), match="load_balances|Glue publish failed"):
        publish_smard_gold(_uris(), _DAYS, _BUCKET, glue, client)
    assert glue.tables == original


def test_missing_athena_result_fails_closed():
    client = _athena_client()
    client.get_query_results.side_effect = None
    client.get_query_results.return_value = {"ResultSet": {"Rows": []}}
    with pytest.raises(ValueError, match="Unexpected SMARD Athena result"):
        validate_smard_athena_gold(client, _DAYS)
