import io
import json
from datetime import date, datetime, timedelta, timezone
from unittest.mock import Mock

import pytest
from botocore.exceptions import ClientError

from src.ingestion.smard_client import EXPORTS, SmardDataError, SmardMissingDataError
from src.transformation import run_smard_pipeline as pipeline


START = date(2025, 10, 1)
BUCKET = "test-bucket"
PUBLISHED = "control/smard/published.json"


class MemoryS3:
    def __init__(self):
        self.files = {}

    def get_object(self, *, Bucket, Key):
        if Key not in self.files:
            raise ClientError({"Error": {"Code": "NoSuchKey"}}, "GetObject")
        return {"Body": io.BytesIO(self.files[Key])}

    def put_object(self, *, Bucket, Key, Body, IfNoneMatch=None, **params):
        if IfNoneMatch == "*" and Key in self.files:
            raise ClientError({"Error": {"Code": "PreconditionFailed"}}, "PutObject")
        self.files[Key] = Body

    def read(self, key):
        return json.loads(self.files[key])


def _clock(day):
    return datetime(day.year, day.month, day.day, 15, tzinfo=timezone.utc)


@pytest.fixture
def dependencies(monkeypatch):
    revision = {"value": "a"}
    fail = set()
    reads = []
    events = []
    s3 = MemoryS3()

    def ingest(day, source, writer):
        reads.append(day)
        if day in fail:
            raise SmardMissingDataError("missing price")
        return {"rev": revision["value"]}

    def silver(day, bronze, bucket, client):
        return {dataset: f"s3://{bucket}/{dataset}/{day}/{bronze['rev']}" for dataset in EXPORTS}

    def gold(selected, bucket, client):
        events.append("gold")
        return {"snapshot": "gold"}

    def catalog(snapshot, days, bucket, glue, athena):
        events.append("catalog")

    def marts(snapshot, days, bucket, athena, glue):
        events.append("marts")
        return {"analytics_smard_market_value": {"rows": 1}}

    monkeypatch.setattr(pipeline, "ingest_smard_day", ingest)
    monkeypatch.setattr(pipeline, "transform_smard_day", silver)
    monkeypatch.setattr(pipeline, "transform_smard_gold", Mock(side_effect=gold))
    monkeypatch.setattr(pipeline, "publish_smard_gold", Mock(side_effect=catalog))
    monkeypatch.setattr(pipeline, "publish_smard_marts", Mock(side_effect=marts))
    return s3, revision, fail, reads, events


def test_initial_load_uses_berlin_midnight_and_publishes_all_stages(dependencies):
    s3, _, _, reads, events = dependencies
    berlin_after_midnight = datetime(2025, 10, 2, 22, 30, tzinfo=timezone.utc)
    key = pipeline.prepare_smard_run(berlin_after_midnight, "initial", BUCKET, s3)
    assert reads == [START, date(2025, 10, 2)]
    assert PUBLISHED not in s3.files
    pipeline.publish_smard_run(key, BUCKET, s3, None, None)
    assert events == ["gold", "catalog", "marts"]
    assert list(s3.read(PUBLISHED)["silver"]) == ["2025-10-01", "2025-10-02"]
    pipeline.publish_smard_run(key, BUCKET, s3, None, None)
    assert events == ["gold", "catalog", "marts", "catalog", "marts"]


def test_full_first_import_selects_every_day_until_yesterday(dependencies):
    s3, _, _, reads, _ = dependencies
    today = date(2026, 12, 24)
    key = pipeline.prepare_smard_run(_clock(today), "full-history", BUCKET, s3)
    expected = [START + timedelta(days=index) for index in range((today - START).days)]
    assert reads == expected
    pipeline.publish_smard_run(key, BUCKET, s3, None, None)
    selected = pipeline.transform_smard_gold.call_args.args[0]
    assert list(selected) == expected
    assert set(s3.read(PUBLISHED)["silver"]) == {day.isoformat() for day in expected}


def test_refreshes_exactly_seven_days_and_keeps_history(dependencies):
    s3, revision, _, reads, _ = dependencies
    initial = pipeline.prepare_smard_run(_clock(date(2025, 10, 11)), "initial", BUCKET, s3)
    pipeline.publish_smard_run(initial, BUCKET, s3, None, None)
    original = s3.read(PUBLISHED)["silver"]
    reads.clear()
    revision["value"] = "b"
    key = pipeline.prepare_smard_run(_clock(date(2025, 10, 12)), "daily", BUCKET, s3)
    assert reads == [date(2025, 10, 5) + timedelta(days=index) for index in range(7)]
    plan = s3.read(key)["silver"]
    assert len(plan) == 11
    assert {day: plan[day] for day in list(original)[:4]} == dict(list(original.items())[:4])
    assert plan["2025-10-05"] != original["2025-10-05"]


def test_recovers_all_days_after_long_outage_and_skips_stale_runs(dependencies):
    s3, _, _, reads, _ = dependencies
    key = pipeline.prepare_smard_run(_clock(date(2025, 10, 4)), "initial", BUCKET, s3)
    pipeline.publish_smard_run(key, BUCKET, s3, None, None)
    reads.clear()
    key = pipeline.prepare_smard_run(_clock(date(2025, 10, 20)), "after-outage", BUCKET, s3)
    assert reads == [date(2025, 10, 4) + timedelta(days=index) for index in range(16)]
    pipeline.publish_smard_run(key, BUCKET, s3, None, None)
    assert len(s3.read(PUBLISHED)["silver"]) == 19
    assert pipeline.prepare_smard_run(_clock(date(2025, 10, 19)), "stale", BUCKET, s3) is None


def test_source_gap_allows_publication_and_is_backfilled_outside_lookback(dependencies):
    s3, _, fail, reads, _ = dependencies
    missing = date(2025, 10, 4)
    fail.add(missing)
    cutoff = _clock(date(2025, 10, 15))
    key = pipeline.prepare_smard_run(cutoff, "initial", BUCKET, s3)
    assert len(reads) == 14
    assert PUBLISHED not in s3.files
    pipeline.publish_smard_run(key, BUCKET, s3, None, None)
    partial = s3.read(PUBLISHED)
    assert partial["through"] == "2025-10-14"
    assert len(partial["silver"]) == 13
    assert partial["missing_delivery_dates"] == ["2025-10-04"]
    assert missing not in pipeline.transform_smard_gold.call_args.args[0]

    reads.clear()
    fail.clear()
    key = pipeline.prepare_smard_run(cutoff, "backfill", BUCKET, s3)
    assert reads == [missing, *[date(2025, 10, 8) + timedelta(days=index) for index in range(7)]]
    pipeline.publish_smard_run(key, BUCKET, s3, None, None)
    complete = s3.read(PUBLISHED)
    assert len(complete["silver"]) == 14
    assert complete["missing_delivery_dates"] == []


def test_incomplete_refresh_preserves_previously_published_day(dependencies):
    s3, revision, fail, _, _ = dependencies
    key = pipeline.prepare_smard_run(_clock(date(2025, 10, 3)), "initial", BUCKET, s3)
    pipeline.publish_smard_run(key, BUCKET, s3, None, None)
    initial = s3.read(PUBLISHED)
    fail.update({START, date(2025, 10, 3)})
    revision["value"] = "b"
    key = pipeline.prepare_smard_run(_clock(date(2025, 10, 4)), "refresh", BUCKET, s3)
    pipeline.publish_smard_run(key, BUCKET, s3, None, None)
    refreshed = s3.read(PUBLISHED)
    assert refreshed["silver"]["2025-10-01"] == initial["silver"]["2025-10-01"]
    assert refreshed["missing_delivery_dates"] == ["2025-10-03"]
    assert pipeline.prepare_smard_run(_clock(date(2025, 10, 3)), "stale", BUCKET, s3) is None


def test_invalid_schema_still_fails_without_publication(dependencies, monkeypatch):
    s3, _, _, _, _ = dependencies
    monkeypatch.setattr(pipeline, "ingest_smard_day", Mock(side_effect=SmardDataError("unexpected CSV header")))
    with pytest.raises(SmardDataError, match="unexpected CSV header"):
        pipeline.prepare_smard_run(_clock(date(2025, 10, 2)), "initial", BUCKET, s3)
    assert not s3.files


def test_mart_failure_keeps_watermark_and_allows_publish_retry(dependencies):
    s3, _, _, _, events = dependencies
    key = pipeline.prepare_smard_run(_clock(date(2025, 10, 3)), "initial", BUCKET, s3)
    pipeline.publish_smard_run(key, BUCKET, s3, None, None)
    old = s3.files[PUBLISHED]
    key = pipeline.prepare_smard_run(_clock(date(2025, 10, 4)), "next", BUCKET, s3)
    original = pipeline.publish_smard_marts.side_effect
    pipeline.publish_smard_marts.side_effect = RuntimeError("marts failed")
    with pytest.raises(RuntimeError, match="marts failed"):
        pipeline.publish_smard_run(key, BUCKET, s3, None, None)
    assert s3.files[PUBLISHED] == old
    pipeline.publish_smard_marts.side_effect = original
    pipeline.publish_smard_run(key, BUCKET, s3, None, None)
    assert events[-3:] == ["gold", "catalog", "marts"]
    assert len(s3.read(PUBLISHED)["silver"]) == 3
