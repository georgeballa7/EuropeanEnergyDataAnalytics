"""Convert explicitly selected SMARD Bronze exports to typed Silver Parquet."""

import hashlib
import re
from contextlib import closing
from datetime import date, datetime, timedelta, timezone

import pyarrow as pa
import pyarrow.parquet as pq

from src.ingestion.smard_client import EXPORTS, SmardDataError, parse_smard_csv
from src.utils.s3_conditional_write import put_s3_object_once


SMARD_SILVER_SCHEMA_VERSION = 1
_MEASUREMENT = pa.decimal128(20, 6)
_UTC = pa.timestamp("ms", tz="UTC")
_COMMON_FIELDS = [
    ("interval_key", pa.int64()),
    ("interval_start_utc", _UTC),
    ("interval_end_utc", _UTC),
    ("delivery_date", pa.date32()),
    ("utc_offset_minutes", pa.int16()),
    ("source_start_local", pa.string()),
    ("source_end_local", pa.string()),
    ("area_code", pa.string()),
    ("source_sha256", pa.string()),
    ("retrieved_at_utc", _UTC),
]
_WIDE_COLUMNS = {
    "consumption_actual": {
        "Netzlast": "load_mwh",
        "Netzlast inkl. Pumpspeicher": "load_including_pumps_mwh",
        "Pumpspeicher": "pumping_mwh",
        "Residuallast": "residual_load_mwh",
    },
    "consumption_forecast": {
        "Netzlast": "forecast_load_mwh",
        "Residuallast": "forecast_residual_load_mwh",
    },
    "day_ahead_price": {"Deutschland/Luxemburg": "price_eur_per_mwh"},
}
_TECHNOLOGIES = {
    "Biomasse": "biomass",
    "Wasserkraft": "hydro",
    "Wind Offshore": "wind_offshore",
    "Wind Onshore": "wind_onshore",
    "Photovoltaik": "solar_pv",
    "Sonstige Erneuerbare": "other_renewables",
}
_FORECAST_AGGREGATES = {
    "Gesamt": "total",
    "Photovoltaik und Wind": "solar_and_wind",
    "Sonstige": "other",
}
_FORECAST_CODES = _TECHNOLOGIES | _FORECAST_AGGREGATES


def smard_silver_schema(dataset: str) -> pa.Schema:
    """The typed contract shared by the Silver writer and Gold reader."""
    fields = list(_COMMON_FIELDS)
    if dataset.endswith("_forecast"):
        fields.extend([
            ("forecast_type", pa.string()),
            # SMARD exposes the delivery interval, not the forecast issue time.
            pa.field("forecast_issued_at_utc", _UTC, nullable=True),
        ])
    if dataset == "generation_actual":
        fields.extend([("technology_code", pa.string()), ("generation_mwh", _MEASUREMENT)])
    elif dataset == "generation_forecast":
        fields.extend([
            ("forecast_series", pa.string()),
            ("is_aggregate", pa.bool_()),
            ("forecast_mwh", _MEASUREMENT),
        ])
    else:
        fields.extend((column, _MEASUREMENT) for column in _WIDE_COLUMNS[dataset].values())
    return pa.schema([
        field if isinstance(field, pa.Field) else pa.field(*field, nullable=False)
        for field in fields
    ])


def build_smard_silver_table(
    dataset: str, delivery_date: date, content: bytes, retrieved_at: datetime,
) -> pa.Table:
    """Validate a daily CSV and normalize its rows without rounding measurements."""
    intervals = parse_smard_csv(dataset, content, delivery_date, delivery_date + timedelta(days=1))
    if retrieved_at.utcoffset() is None:
        raise SmardDataError("Bronze retrieval time must include a time zone")
    retrieval_utc = retrieved_at.astimezone(timezone.utc)
    retrieval_utc = retrieval_utc.replace(microsecond=retrieval_utc.microsecond // 1000 * 1000)
    digest = hashlib.sha256(content).hexdigest()
    schema = smard_silver_schema(dataset)

    rows = []
    for interval in intervals:
        common = {
            "interval_key": int(interval.start_utc.strftime("%Y%m%d%H%M")),
            "interval_start_utc": interval.start_utc,
            "interval_end_utc": interval.end_utc,
            "delivery_date": interval.delivery_date,
            "utc_offset_minutes": interval.utc_offset_minutes,
            "source_start_local": interval.source_start,
            "source_end_local": interval.source_end,
            "area_code": EXPORTS[dataset].area,
            "source_sha256": digest,
            "retrieved_at_utc": retrieval_utc,
        }
        if dataset.endswith("_forecast"):
            common.update(forecast_type="day_ahead", forecast_issued_at_utc=None)
        if dataset == "generation_actual":
            rows.extend(
                dict(common, technology_code=_TECHNOLOGIES[label], generation_mwh=value)
                for label, value in interval.values.items()
            )
        elif dataset == "generation_forecast":
            rows.extend(
                dict(common, forecast_series=_FORECAST_CODES[label],
                     is_aggregate=label in _FORECAST_AGGREGATES, forecast_mwh=value)
                for label, value in interval.values.items()
            )
        else:
            rows.append(dict(common, **{
                column: interval.values[label] for label, column in _WIDE_COLUMNS[dataset].items()
            }))
    try:
        return pa.Table.from_pylist(rows, schema=schema)
    except pa.ArrowInvalid as exc:
        raise SmardDataError(
            f"{dataset}: values do not fit the Silver schema for {delivery_date}"
        ) from exc


def transform_smard_day(
    delivery_date: date, bronze_uris: dict[str, str], bucket_name: str, s3_client,
) -> dict[str, str]:
    """Publish five Silver objects using the Bronze URIs returned by ingestion."""
    if bronze_uris.keys() != EXPORTS.keys():
        raise SmardDataError("Expected one Bronze URI for each of the five SMARD exports")

    prepared = {}
    for dataset, uri in bronze_uris.items():
        prefix = f"s3://{bucket_name}/bronze/smard/{dataset}/delivery_date={delivery_date}/"
        match = re.fullmatch(re.escape(prefix) + r"([a-f0-9]{64})\.csv", uri)
        if not match:
            raise SmardDataError(f"{dataset}: Bronze URI does not match the bucket and delivery date")
        digest = match[1]
        response = s3_client.get_object(Bucket=bucket_name, Key=uri.removeprefix(f"s3://{bucket_name}/"))
        with closing(response["Body"]) as body:
            content = body.read()
        if hashlib.sha256(content).hexdigest() != digest:
            raise SmardDataError(f"{dataset}: Bronze content does not match the URI checksum")
        try:
            retrieved_at = datetime.fromisoformat(response["Metadata"]["retrieved-at-utc"])
        except (KeyError, ValueError) as exc:
            raise SmardDataError(f"{dataset}: invalid Bronze retrieval time") from exc
        table = build_smard_silver_table(dataset, delivery_date, content, retrieved_at)
        buffer = pa.BufferOutputStream()
        pq.write_table(table, buffer)
        key = f"silver/smard/{dataset}/schema_version={SMARD_SILVER_SCHEMA_VERSION}/delivery_date={delivery_date}/{digest}.parquet"
        prepared[dataset] = (key, buffer.getvalue().to_pybytes())

    for key, content in prepared.values():
        put_s3_object_once(
            s3_client, Bucket=bucket_name, Key=key, Body=content,
            ContentType="application/vnd.apache.parquet",
        )
    return {dataset: f"s3://{bucket_name}/{key}" for dataset, (key, _) in prepared.items()}
