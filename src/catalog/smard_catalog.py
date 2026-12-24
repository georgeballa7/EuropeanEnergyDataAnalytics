"""Publish the eight SMARD Gold tables and verify them with Athena."""

import re
from datetime import date

import pyarrow as pa

from src.catalog.glue_catalog import build_table_input
from src.catalog.glue_publication import publish_glue_tables
from src.quality.smard_athena_quality import validate_smard_athena_gold
from src.transformation.build_smard_gold_model import smard_gold_schemas


_GLUE_TYPES = {
    pa.int8(): "tinyint",
    pa.int16(): "smallint",
    pa.int64(): "bigint",
    pa.string(): "string",
    pa.bool_(): "boolean",
    pa.date32(): "date",
    pa.timestamp("ms", tz="UTC"): "timestamp",
}


def _glue_type(kind):
    if pa.types.is_decimal(kind):
        return f"decimal({kind.precision},{kind.scale})"
    return _GLUE_TYPES[kind]


def build_smard_table_inputs(gold_uris: dict[str, str], bucket_name: str) -> list[dict]:
    """Build Glue definitions for one complete, explicitly selected snapshot."""
    schemas = smard_gold_schemas()
    if gold_uris.keys() != schemas.keys():
        raise ValueError("Expected eight SMARD Gold table URIs")
    definitions = []
    snapshot = None
    for name, schema in schemas.items():
        prefix = f"s3://{bucket_name}/gold_snapshots/{name}/"
        match = re.fullmatch(re.escape(prefix) + r"([a-f0-9]{64})/" + name + r"\.parquet", gold_uris[name])
        if not match:
            raise ValueError(f"{name}: invalid Gold snapshot URI")
        if snapshot is not None and snapshot != match[1]:
            raise ValueError("All SMARD Gold tables must use the same snapshot")
        snapshot = match[1]
        columns = [(field.name, _glue_type(field.type)) for field in schema]
        definition = build_table_input(name, columns, f"{prefix}{snapshot}/")
        definition["Parameters"]["smard_gold_snapshot_id"] = snapshot
        definitions.append(definition)
    return definitions


def publish_smard_gold(
    gold_uris: dict[str, str], delivery_dates, bucket_name: str, glue_client, athena_client,
) -> dict[str, dict[str, int]]:
    """Switch Glue to the Gold snapshot and roll back if Athena validation fails.

    The caller must serialize publications to this catalog. Glue changes the
    tables one at a time, so readers can see intermediate state during a switch.
    """
    days = tuple(delivery_dates)
    if not days or any(type(day) is not date for day in days):
        raise ValueError("Expected at least one SMARD delivery date")
    definitions = build_smard_table_inputs(gold_uris, bucket_name)
    return publish_glue_tables(
        glue_client, definitions, label="SMARD Gold",
        validate=lambda: validate_smard_athena_gold(athena_client, days),
    )
