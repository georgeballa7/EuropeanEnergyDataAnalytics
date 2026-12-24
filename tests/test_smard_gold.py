from datetime import date, timedelta
from decimal import Decimal

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from src.ingestion.smard_bronze import SmardBronzeWriter
from src.ingestion.smard_client import EXPORTS, SmardDataError
from src.transformation.build_smard_gold_model import build_smard_gold_model
from src.transformation.run_smard_gold import transform_smard_gold
from src.transformation.smard_silver import build_smard_silver_table, transform_smard_day
from test_smard_silver import DAY, RETRIEVED, MemoryS3, export_csv


def _silver_tables(day):
    return {
        dataset: build_smard_silver_table(dataset, day, export_csv(dataset, day), RETRIEVED)
        for dataset in EXPORTS
    }


def _silver_uris(s3, day, price="50,00"):
    writer = SmardBronzeWriter("test-bucket", s3)
    bronze = {
        dataset: writer.store(
            dataset, day, export_csv(dataset, day, price if dataset == "day_ahead_price" else "10,00"),
            RETRIEVED,
        )
        for dataset in EXPORTS
    }
    return transform_smard_day(day, bronze, "test-bucket", s3)


def test_fact_grains_dimensions_and_price_zone_mapping():
    gold = build_smard_gold_model(DAY, _silver_tables(DAY))
    assert {name: table.num_rows for name, table in gold.items()} == {
        "smard_dim_market_interval": 96,
        "smard_dim_market_area": 2,
        "smard_dim_market_technology": 9,
        "smard_fact_generation_actual": 576,
        "smard_fact_generation_forecast": 576,
        "smard_fact_consumption_actual": 96,
        "smard_fact_consumption_forecast": 96,
        "smard_fact_day_ahead_price": 96,
    }
    area = {row["area_code"]: row for row in gold["smard_dim_market_area"].to_pylist()}
    assert area["DE"]["area_key"] != area["DE-LU"]["area_key"]
    assert area["DE"]["price_area_key"] == area["DE-LU"]["area_key"]
    assert area["DE"]["price_area_valid_from"] <= DAY
    assert gold["smard_fact_day_ahead_price"]["area_key"][0].as_py() == area["DE-LU"]["area_key"]
    assert gold["smard_fact_consumption_actual"]["area_key"][0].as_py() == area["DE"]["area_key"]
    assert gold["smard_fact_day_ahead_price"]["price_eur_per_mwh"][0].as_py() == Decimal("-1234.567891")
    forecast = gold["smard_fact_generation_forecast"]
    assert forecast["forecast_issued_at_utc"].null_count == forecast.num_rows
    catalog = {row["technology_key"]: row for row in gold["smard_dim_market_technology"].to_pylist()}
    assert sum(catalog[key]["is_aggregate"] for key in forecast["technology_key"][:6].to_pylist()) == 3


@pytest.mark.parametrize(("day", "intervals"), [(date(2026, 3, 29), 92), (date(2026, 10, 25), 100)])
def test_gold_keeps_one_utc_key_per_dst_interval(day, intervals):
    gold = build_smard_gold_model(day, _silver_tables(day))
    table = gold["smard_dim_market_interval"]
    assert table.num_rows == len(set(table["interval_key"].to_pylist())) == intervals
    assert gold["smard_fact_generation_actual"].num_rows == intervals * 6
    assert gold["smard_fact_day_ahead_price"].num_rows == intervals
    local_starts = table["source_start_local"].to_pylist()
    assert len(set(local_starts)) == min(96, intervals)


@pytest.mark.parametrize("problem", ["duplicate", "incomplete", "area", "metadata", "null"])
def test_fact_validation_rejects_bad_silver_rows(problem):
    silver = _silver_tables(DAY)
    dataset = "generation_forecast"
    table = silver[dataset]
    rows = table.to_pylist()
    if problem == "duplicate":
        rows[-1] = rows[0]
    elif problem == "incomplete":
        rows.pop()
    elif problem == "area":
        rows[0]["area_code"] = "DE-LU"
    elif problem == "metadata":
        rows[0]["utc_offset_minutes"] = 0
    else:
        rows[0]["forecast_mwh"] = None
    silver[dataset] = pa.Table.from_pylist(rows, schema=table.schema)
    with pytest.raises(SmardDataError, match=problem):
        build_smard_gold_model(DAY, silver)


def test_gold_snapshot_reuses_exact_inputs_and_keeps_corrected_versions():
    s3 = MemoryS3()
    next_day = DAY + timedelta(days=1)
    days = {DAY: _silver_uris(s3, DAY), next_day: _silver_uris(s3, next_day)}
    initial = transform_smard_gold(days, "test-bucket", s3)
    assert len(initial) == 8
    assert len({uri.split("/")[-2] for uri in initial.values()}) == 1
    assert transform_smard_gold(dict(reversed(list(days.items()))), "test-bucket", s3) == initial
    assert len(s3.objects) == 28

    updated = transform_smard_gold({**days, DAY: _silver_uris(s3, DAY, "51,00")}, "test-bucket", s3)
    assert all(initial[name] != updated[name] for name in initial)
    assert len(s3.objects) == 38
    price_table = "smard_fact_day_ahead_price"
    keys = [uris[price_table].removeprefix("s3://test-bucket/") for uris in [initial, updated]]
    for key, price in zip(keys, [Decimal("50"), Decimal("51")]):
        table = pq.read_table(pa.BufferReader(s3.objects["test-bucket", key]["Body"]))
        assert table.num_rows == 192
        assert table["price_eur_per_mwh"][0].as_py() == price
        assert table["price_eur_per_mwh"][-1].as_py() == Decimal("50")


def test_invalid_silver_provenance_blocks_all_gold_writes():
    s3 = MemoryS3()
    uris = _silver_uris(s3, DAY)
    uri = uris["day_ahead_price"]
    invalid = uri.rsplit("/", 1)[0] + "/" + "f" * 64 + ".parquet"
    s3.objects["test-bucket", invalid.removeprefix("s3://test-bucket/")] = (
        s3.objects["test-bucket", uri.removeprefix("s3://test-bucket/")]
    )
    with pytest.raises(SmardDataError, match="checksum"):
        transform_smard_gold({DAY: dict(uris, day_ahead_price=invalid)}, "test-bucket", s3)
    assert not any(key.startswith("gold_snapshots/") for _, key in s3.objects)
