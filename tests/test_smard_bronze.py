import csv
import hashlib
import io
from datetime import date, datetime, timedelta, timezone
from unittest.mock import Mock

import boto3
import pytest
from botocore.exceptions import ClientError
from botocore.stub import Stubber

from src.ingestion.smard_bronze import SmardBronzeWriter, ingest_smard_day
from src.ingestion.smard_client import EXPORTS, SmardClient, SmardDataError


DAY = date(2026, 1, 5)
RETRIEVED_AT = datetime(2026, 1, 6, 1, tzinfo=timezone.utc)


def _csv_exports():
    exports = {}
    for dataset, source in EXPORTS.items():
        buffer = io.StringIO(newline="")
        writer = csv.writer(buffer, delimiter=";")
        writer.writerow(["Datum von", "Datum bis"] + [
            f"{label} [{source.unit}] Originalauflösungen" for _, label in source.columns
        ])
        for quarter in range(96):
            start = datetime(2026, 1, 5) + timedelta(minutes=quarter * 15)
            end = start + timedelta(minutes=15)
            writer.writerow([
                start.strftime("%d.%m.%Y %H:%M"),
                end.strftime("%d.%m.%Y %H:%M"),
                *(["1,23"] * len(source.columns)),
            ])
        exports[dataset] = buffer.getvalue().encode("utf-8-sig")
    return exports


class InMemoryS3:
    def __init__(self):
        self.objects = {}
        self.fail_key = None

    def put_object(self, **params):
        key = params["Key"]
        if self.fail_key and self.fail_key in key:
            raise ClientError({"Error": {"Code": "AccessDenied"}}, "PutObject")
        assert params["IfNoneMatch"] == "*"
        if key in self.objects:
            raise ClientError({"Error": {"Code": "PreconditionFailed"}}, "PutObject")
        self.objects[key] = params


def _client(exports):
    client = Mock(spec=SmardClient)
    client.fetch_csv.side_effect = lambda dataset, start, end: exports[dataset]
    return client


def test_repeated_day_reuses_keys_and_price_correction_preserves_original():
    s3 = InMemoryS3()
    writer = SmardBronzeWriter("test-bucket", s3)
    exports = _csv_exports()
    client = _client(exports)
    initial = ingest_smard_day(DAY, client, writer)
    assert set(initial) == set(EXPORTS)
    assert len(s3.objects) == 5
    before = dict(s3.objects)
    assert ingest_smard_day(DAY, client, writer) == initial
    assert s3.objects == before

    exports["day_ahead_price"] = exports["day_ahead_price"].replace(b"1,23", b"1,24", 1)
    corrected = ingest_smard_day(DAY, client, writer)
    assert len(s3.objects) == 6
    assert {name for name in initial if initial[name] != corrected[name]} == {"day_ahead_price"}
    assert all(s3.objects[key] == params for key, params in before.items())


def test_incomplete_export_prevents_all_writes():
    s3 = InMemoryS3()
    exports = _csv_exports()
    exports["day_ahead_price"] = b"\r\n".join(exports["day_ahead_price"].splitlines()[:-1])
    with pytest.raises(SmardDataError, match="incomplete period"):
        ingest_smard_day(DAY, _client(exports), SmardBronzeWriter("test-bucket", s3))
    assert s3.objects == {}


def test_failed_write_is_reported_and_retry_reuses_completed_writes():
    s3 = InMemoryS3()
    s3.fail_key = "/consumption_actual/"
    writer = SmardBronzeWriter("test-bucket", s3)
    client = _client(_csv_exports())
    with pytest.raises(ClientError, match="AccessDenied"):
        ingest_smard_day(DAY, client, writer)
    saved = dict(s3.objects)
    assert len(saved) == 2
    s3.fail_key = None
    assert set(ingest_smard_day(DAY, client, writer)) == set(EXPORTS)
    assert len(s3.objects) == 5
    assert all(s3.objects[key] == params for key, params in saved.items())


def test_s3_request_preserves_bytes_and_checksums_and_retries_conflict():
    client = boto3.client(
        "s3", region_name="eu-central-1",
        aws_access_key_id="test", aws_secret_access_key="test",
    )
    content = b"abc"
    digest = hashlib.sha256(content).hexdigest()
    key = f"bronze/smard/day_ahead_price/delivery_date=2026-01-05/{digest}.csv"
    expected = {
        "Bucket": "test-bucket",
        "Key": key,
        "Body": content,
        "ContentType": "text/csv; charset=utf-8",
        "IfNoneMatch": "*",
        "ChecksumSHA256": "ungWv48Bz+pBQUDeXa4iI7ADYaOWF3qctBD/YfIAFa0=",
        "Metadata": {
            "source": "smard",
            "dataset": "day_ahead_price",
            "area": "DE-LU",
            "sha256": digest,
            "retrieved-at-utc": "2026-01-06T01:00:00+00:00",
        },
    }
    with Stubber(client) as stub:
        stub.add_client_error("put_object", "ConditionalRequestConflict", http_status_code=409, expected_params=expected)
        stub.add_response("put_object", {}, expected)
        uri = SmardBronzeWriter("test-bucket", client).store("day_ahead_price", DAY, content, RETRIEVED_AT)
        stub.assert_no_pending_responses()
    assert uri == f"s3://test-bucket/{key}"
