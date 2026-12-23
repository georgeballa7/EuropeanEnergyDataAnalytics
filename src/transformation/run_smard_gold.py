"""Write a versioned Gold snapshot from explicitly selected Silver files."""

import hashlib
import json
import re
from contextlib import closing
from datetime import date

import pyarrow as pa
import pyarrow.parquet as pq

from src.ingestion.smard_client import EXPORTS, SmardDataError
from src.transformation.build_smard_gold_model import build_smard_gold_model
from src.transformation.smard_silver import SMARD_SILVER_SCHEMA_VERSION
from src.utils.s3_conditional_write import put_s3_object_once


_GOLD_SCHEMA_VERSION = 1
_STATIC_DIMENSIONS = {"smard_dim_market_area", "smard_dim_market_technology"}


def _read_silver_day(delivery_date, uris, bucket_name, s3_client):
    if uris.keys() != EXPORTS.keys():
        raise SmardDataError(f"{delivery_date}: expected five SMARD Silver URIs")
    tables = {}
    for dataset, uri in uris.items():
        prefix = (
            f"s3://{bucket_name}/silver/smard/{dataset}/"
            f"schema_version={SMARD_SILVER_SCHEMA_VERSION}/delivery_date={delivery_date}/"
        )
        match = re.fullmatch(re.escape(prefix) + r"([a-f0-9]{64})\.parquet", uri)
        if not match:
            raise SmardDataError(f"{dataset}: Silver URI does not match the bucket, schema or delivery date")
        key = uri.removeprefix(f"s3://{bucket_name}/")
        response = s3_client.get_object(Bucket=bucket_name, Key=key)
        with closing(response["Body"]) as stream:
            table = pq.read_table(pa.BufferReader(stream.read()))
        if "source_sha256" not in table.column_names or set(table["source_sha256"].to_pylist()) != {match[1]}:
            raise SmardDataError(f"{dataset}: Silver source checksum does not match its URI")
        tables[dataset] = table
    return tables


def transform_smard_gold(
    silver_uris_by_date: dict[date, dict[str, str]], bucket_name: str, s3_client,
) -> dict[str, str]:
    """Validate all requested days, then write eight immutable Parquet objects."""
    if not silver_uris_by_date:
        raise SmardDataError("At least one delivery day is required for a Gold snapshot")

    ordered = sorted(silver_uris_by_date.items())
    inputs = {day.isoformat(): uris for day, uris in ordered}
    identity = json.dumps([_GOLD_SCHEMA_VERSION, inputs], sort_keys=True).encode("utf-8")
    snapshot = hashlib.sha256(identity).hexdigest()

    parts = {}
    for day, uris in ordered:
        silver = _read_silver_day(day, uris, bucket_name, s3_client)
        for name, table in build_smard_gold_model(day, silver).items():
            if name in _STATIC_DIMENSIONS and name in parts:
                continue
            parts.setdefault(name, []).append(table)

    result = {}
    for name, tables in parts.items():
        key = f"gold_snapshots/{name}/{snapshot}/{name}.parquet"
        buffer = pa.BufferOutputStream()
        pq.write_table(pa.concat_tables(tables), buffer)
        put_s3_object_once(
            s3_client, Bucket=bucket_name, Key=key, Body=buffer.getvalue().to_pybytes(),
            ContentType="application/vnd.apache.parquet",
        )
        result[name] = f"s3://{bucket_name}/{key}"
    return result
