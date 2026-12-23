import io
import json
from datetime import date, datetime, timezone
from unittest.mock import MagicMock

import pytest
from botocore.exceptions import ClientError

from src.ingestion.ingestion_state import IngestionState
from src.ingestion import run_ingestion as ingestion
from src.ingestion.s3_writer import S3Writer


def make_state():
    state = IngestionState.__new__(IngestionState)
    state.bucket_name = "test-bucket"
    state.s3 = MagicMock()
    return state


def test_legacy_state_read_and_access_errors():
    state = make_state()
    state.s3.get_object.return_value = {"Body": io.BytesIO(b'{"last_source_date":"2026-10-01"}')}
    assert state.get_state("generation") == {"last_source_date": "2026-10-01"}
    state.s3.get_object.side_effect = ClientError({"Error": {"Code": "NoSuchKey"}}, "GetObject")
    assert state.get_last_source_date("generation") is None
    state.s3.get_object.side_effect = ClientError({"Error": {"Code": "AccessDenied"}}, "GetObject")
    with pytest.raises(ClientError):
        state.get_state("generation")


def test_state_roundtrip_records_historical_refresh():
    state = make_state()
    state.update("generation", "2026-11-01", "2026-12-23T00:00:00+00:00")
    args = state.s3.put_object.call_args.kwargs
    assert args["Key"] == "control/ember/generation.json"
    state.s3.get_object.return_value = {"Body": io.BytesIO(args["Body"])}
    assert state.get_state("generation")["last_full_refresh_at"] == "2026-12-23T00:00:00+00:00"


@pytest.mark.parametrize("saved,today,expected,full", [
    ({}, date(2026, 12, 23), date(2010, 1, 1), True),
    ({"last_source_date": "2026-11-01"}, date(2026, 12, 23), date(2010, 1, 1), True),
    ({"last_source_date": "2026-11-01", "last_full_refresh_at": "2026-12-01"}, date(2026, 12, 23), date(2025, 12, 1), False),
    # Exactly 90 elapsed days; source max need not change.
    ({"last_source_date": "2026-11-01", "last_full_refresh_at": "2026-09-24"}, date(2026, 12, 23), date(2010, 1, 1), True),
    # Preserve outage catch-up: window is anchored to the last received month.
    ({"last_source_date": "2025-11-01", "last_full_refresh_at": "2026-12-01"}, date(2026, 12, 23), date(2024, 12, 1), False),
    ({"last_source_date": "2010-03-01", "last_full_refresh_at": "2026-12-01"}, date(2026, 12, 23), date(2010, 1, 1), False),
])
def test_request_windows(saved, today, expected, full):
    assert ingestion.plan_request(saved, date(2010, 1, 1), today, 12, 90) == (expected, full)


@pytest.mark.parametrize("lookback,days", [(0, 90), (12, 0), (True, 90), (1.5, 90)])
def test_invalid_policy_rejected(lookback, days):
    with pytest.raises(ValueError):
        ingestion.plan_request({}, date(2010, 1, 1), date(2026, 12, 23), lookback, days)


@pytest.fixture
def deps(monkeypatch):
    config = {
        "countries": ["DEU", "GBR"],
        "datasets": {"generation": {"endpoint": "generation"}},
        "source": {"start_date": "2010-01"},
        "project": {"bucket": "test-bucket", "region": "eu-central-1"},
        "storage": {"bronze_prefix": "bronze/ember"},
    }
    client, writer, state = MagicMock(), MagicMock(), MagicMock()
    state.get_state.return_value = {"last_source_date": "2026-11-01", "last_full_refresh_at": "2026-12-01"}
    client.fetch_dataset.return_value = {"data": [
        {"entity_code": "DEU", "date": "2026-11-01"},
        {"entity_code": "GBR", "date": "2026-08-01"},
    ]}
    clock = MagicMock(wraps=datetime)
    clock.now.return_value = datetime(2026, 12, 23, tzinfo=timezone.utc)
    monkeypatch.setattr(ingestion, "datetime", clock)
    monkeypatch.setattr(ingestion, "load_config", lambda: config)
    monkeypatch.setattr(ingestion, "EmberClient", lambda: client)
    monkeypatch.setattr(ingestion, "S3Writer", lambda **kw: writer)
    monkeypatch.setattr(ingestion, "IngestionState", lambda **kw: state)
    return config, client, writer, state


def test_unchanged_global_max_still_fetches_late_country_month(deps):
    _, client, writer, state = deps
    ingestion.run_ingestion()
    client.get_latest_available_date.assert_not_called()
    assert client.fetch_dataset.call_args.kwargs["start_date"] == "2025-12-01"
    assert writer.upload_raw_json.call_args.kwargs["data"]["data"][1]["date"] == "2026-08-01"
    assert state.update.call_args.kwargs["last_source_date"] == "2026-11-01"


def test_upload_precedes_state_and_keeps_refresh_timestamp(deps):
    _, _, writer, state = deps
    calls = []
    writer.upload_raw_json.side_effect = lambda **kw: calls.append("upload")
    state.update.side_effect = lambda **kw: calls.append("state")
    ingestion.run_ingestion()
    assert calls == ["upload", "state"]
    assert state.update.call_args.kwargs["last_full_refresh_at"] == "2026-12-01"


def test_failed_upload_does_not_checkpoint_historical_refresh(deps):
    _, _, writer, state = deps
    state.get_state.return_value = {"last_source_date": "2026-11-01"}
    writer.upload_raw_json.side_effect = RuntimeError("write failed")
    with pytest.raises(RuntimeError):
        ingestion.run_ingestion()
    state.update.assert_not_called()


def test_old_revision_outside_window_is_requested_on_full_refresh(deps):
    _, client, _, state = deps
    state.get_state.return_value = {"last_source_date": "2026-11-01"}
    client.fetch_dataset.return_value = {"data": [{"entity_code": "DEU", "date": "2020-04-01"}]}
    ingestion.run_ingestion()
    assert client.fetch_dataset.call_args.kwargs["start_date"] == "2010-01-01"
    # Source response moving backwards cannot regress the saved watermark.
    assert state.update.call_args.kwargs["last_source_date"] == "2026-11-01"
    assert state.update.call_args.kwargs["last_full_refresh_at"].startswith("2026-12-23")


def test_empty_response_fails_without_writes(deps):
    _, client, writer, state = deps
    client.fetch_dataset.return_value = {"data": []}
    with pytest.raises(ValueError, match="Empty source"):
        ingestion.run_ingestion()
    writer.upload_raw_json.assert_not_called()
    state.update.assert_not_called()


def test_metadata_max_must_match_rows(deps):
    _, client, writer, _ = deps
    client.fetch_dataset.return_value["stats"] = {"query_value_range": {"date": {"max": "2026-12-01"}}}
    with pytest.raises(ValueError, match="maximum"):
        ingestion.run_ingestion()
    writer.upload_raw_json.assert_not_called()


def test_dataset_country_scope_is_used(deps):
    config, client, _, _ = deps
    config["datasets"]["generation"]["countries"] = ["DEU"]
    client.fetch_dataset.return_value["data"] = [{"entity_code": "DEU", "date": "2026-11-01"}]
    ingestion.run_ingestion()
    assert client.fetch_dataset.call_args.kwargs["countries"] == ["DEU"]


def test_back_to_back_bronze_writes_do_not_overwrite():
    writer = S3Writer.__new__(S3Writer)
    writer.bucket_name = "test"
    writer.bronze_prefix = "bronze/ember"
    writer.s3 = MagicMock()
    first = writer.upload_raw_json({"data": []}, "generation")
    second = writer.upload_raw_json({"data": []}, "generation")
    assert first != second


def test_failed_state_write_retries_same_historical_range(deps):
    _, client, writer, state = deps
    state.get_state.return_value = {"last_source_date": "2026-11-01"}
    state.update.side_effect = RuntimeError("state failed")
    with pytest.raises(RuntimeError):
        ingestion.run_ingestion()
    state.update.side_effect = None
    ingestion.run_ingestion()
    assert writer.upload_raw_json.call_count == 2
    assert [c.kwargs["start_date"] for c in client.fetch_dataset.call_args_list] == ["2010-01-01"] * 2


@pytest.mark.parametrize("row", [
    {"entity_code": "USA", "date": "2026-11-01"},
    {"entity_code": "DEU", "date": "2027-01-01"},
    {"entity_code": "DEU", "date": "2026-11-02"},
    {"entity_code": "DEU", "date": "2025-11-01"},
])
def test_out_of_scope_response_does_not_checkpoint(deps, row):
    _, client, writer, state = deps
    client.fetch_dataset.return_value = {"data": [row]}
    with pytest.raises(ValueError):
        ingestion.run_ingestion()
    writer.upload_raw_json.assert_not_called()
    state.update.assert_not_called()
