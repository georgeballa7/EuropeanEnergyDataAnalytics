import csv
import hashlib
import io
from datetime import date, datetime, time, timedelta, timezone
from decimal import Decimal
from zoneinfo import ZoneInfo

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from botocore.exceptions import ClientError

from src.ingestion.smard_bronze import SmardBronzeWriter
from src.ingestion.smard_client import EXPORTS, SmardDataError
from src.transformation.smard_silver import build_smard_silver_table, transform_smard_day


DAY = date(2026, 1, 5)
RETRIEVED = datetime(2026, 1, 6, tzinfo=timezone.utc)
BERLIN = ZoneInfo("Europe/Berlin")
QUARTER = timedelta(minutes=15)


def export_csv(dataset, day=DAY, value="-1.234,567891"):
    source = EXPORTS[dataset]
    stream = io.StringIO(newline="")
    writer = csv.writer(stream, delimiter=";")
    writer.writerow(["Datum von", "Datum bis"] + [
        f"{label} [{source.unit}] Originalauflösungen" for _, label in source.columns
    ])
    cursor = datetime.combine(day, time.min, tzinfo=BERLIN).astimezone(timezone.utc)
    end = datetime.combine(day + timedelta(days=1), time.min, tzinfo=BERLIN).astimezone(timezone.utc)
    while cursor < end:
        local = cursor.astimezone(BERLIN).replace(tzinfo=None)
        writer.writerow([
            local.strftime("%d.%m.%Y %H:%M"),
            (local + QUARTER).strftime("%d.%m.%Y %H:%M"),
            *([value] * len(source.columns)),
        ])
        cursor += QUARTER
    return stream.getvalue().encode("utf-8-sig")


class MemoryS3:
    def __init__(self):
        self.objects = {}

    def get_object(self, *, Bucket, Key):
        stored = self.objects[Bucket, Key]
        return {"Body": io.BytesIO(stored["Body"]), "Metadata": stored.get("Metadata", {})}

    def put_object(self, *, Bucket, Key, IfNoneMatch, **params):
        assert IfNoneMatch == "*"
        if (Bucket, Key) in self.objects:
            raise ClientError({"Error": {"Code": "PreconditionFailed"}}, "PutObject")
        self.objects[Bucket, Key] = params


@pytest.fixture
def bronze_day():
    s3 = MemoryS3()
    writer = SmardBronzeWriter("test-bucket", s3)
    uris = {
        dataset: writer.store(dataset, DAY, export_csv(dataset), RETRIEVED)
        for dataset in EXPORTS
    }
    return s3, writer, uris


def test_silver_roundtrip_and_revision_use_explicit_bronze_versions(bronze_day):
    s3, writer, uris = bronze_day
    published = transform_smard_day(DAY, uris, "test-bucket", s3)
    keys = {name: uri.removeprefix("s3://test-bucket/") for name, uri in published.items()}
    tables = {
        name: pq.read_table(pa.BufferReader(s3.objects["test-bucket", key]["Body"]))
        for name, key in keys.items()
    }
    assert [tables[name].num_rows for name in EXPORTS] == [576, 576, 96, 96, 96]
    price = tables["day_ahead_price"]
    assert price["price_eur_per_mwh"].type == pa.decimal128(20, 6)
    assert price["interval_start_utc"].type == pa.timestamp("ms", tz="UTC")
    first = price.to_pylist()[0]
    assert first["price_eur_per_mwh"] == Decimal("-1234.567891")
    assert first["area_code"] == "DE-LU"
    assert first["delivery_date"] == DAY
    assert first["interval_key"] == 202601042300
    assert first["retrieved_at_utc"] == RETRIEVED
    assert first["source_sha256"] == hashlib.sha256(export_csv("day_ahead_price")).hexdigest()
    assert {"load_mwh", "load_including_pumps_mwh", "pumping_mwh", "residual_load_mwh"} <= set(
        tables["consumption_actual"].column_names
    )
    forecasts = tables["generation_forecast"].slice(0, 6).to_pylist()
    assert {row["forecast_series"] for row in forecasts if row["is_aggregate"]} == {
        "total", "solar_and_wind", "other",
    }
    assert all(row["forecast_issued_at_utc"] is None for row in forecasts)

    assert transform_smard_day(DAY, uris, "test-bucket", s3) == published
    assert len(s3.objects) == 10
    revised = writer.store("day_ahead_price", DAY, export_csv("day_ahead_price", value="1,00"), RETRIEVED)
    revised_outputs = transform_smard_day(DAY, dict(uris, day_ahead_price=revised), "test-bucket", s3)
    assert {dataset for dataset in published if published[dataset] != revised_outputs[dataset]} == {
        "day_ahead_price",
    }
    assert len(s3.objects) == 12
    assert transform_smard_day(DAY, uris, "test-bucket", s3) == published


def test_modified_bronze_content_prevents_silver_writes(bronze_day):
    s3, _, uris = bronze_day
    key = uris["day_ahead_price"].removeprefix("s3://test-bucket/")
    s3.objects["test-bucket", key]["Body"] = export_csv("day_ahead_price", value="0,00")
    with pytest.raises(SmardDataError, match="checksum"):
        transform_smard_day(DAY, uris, "test-bucket", s3)
    assert len(s3.objects) == 5


@pytest.mark.parametrize(("day", "intervals"), [(date(2026, 3, 29), 92), (date(2026, 10, 25), 100)])
def test_silver_utc_keys_keep_all_dst_intervals(day, intervals):
    table = build_smard_silver_table("day_ahead_price", day, export_csv("day_ahead_price", day), RETRIEVED)
    assert table.num_rows == intervals
    assert len(set(table["interval_key"].to_pylist())) == intervals
    starts = table["interval_start_utc"].to_pylist()
    assert all(b - a == QUARTER for a, b in zip(starts, starts[1:]))


def test_out_of_scale_measurements_are_rejected_without_rounding():
    with pytest.raises(SmardDataError, match="Silver schema"):
        build_smard_silver_table(
            "day_ahead_price", DAY, export_csv("day_ahead_price", value="1,1234567"), RETRIEVED,
        )
