"""Materialize and validate all five SMARD marts before switching Glue."""

import hashlib
import json
import re
import uuid
from datetime import date, timedelta

from src.analytics.publish_marts import execute, get_columns
from src.analytics.smard_mart_config import SMARD_MARTS, load_smard_mart_sql
from src.catalog.glue_catalog import DATABASE_NAME, build_table_input
from src.catalog.glue_publication import publish_glue_tables
from src.catalog.smard_catalog import build_smard_table_inputs
from src.ingestion.smard_client import delivery_utc_bounds


_METRICS = ("total_rows", "null_required_rows", "duplicate_groups", "invalid_days")


def build_smard_mart_validation_query(mart_name, staging_table, daily_counts):
    """Validate persisted Parquet by grain, required values and delivery day."""
    spec = SMARD_MARTS[mart_name]
    grain = ", ".join(spec.grain)
    required = (*spec.grain, "delivery_date", "interval_start_utc", *spec.required_measures)
    null_checks = " OR ".join(f"{name} IS NULL" for name in required)
    stage = f'"{DATABASE_NAME}"."{staging_table}"'
    values = ", ".join(
        f"(DATE '{day}', {count * spec.rows_per_interval})" for day, count in daily_counts.items()
    )
    return f"""
WITH expected(delivery_date, records) AS (VALUES {values}),
observed AS (SELECT delivery_date, COUNT(*) AS records FROM {stage} GROUP BY delivery_date)
SELECT COUNT(*) AS total_rows,
       COUNT_IF({null_checks}) AS null_required_rows,
       (SELECT COUNT(*) FROM (
            SELECT {grain} FROM {stage} GROUP BY {grain} HAVING COUNT(*) > 1
        ) duplicates) AS duplicate_groups,
       (SELECT COUNT(*) FROM expected e FULL OUTER JOIN observed o ON e.delivery_date = o.delivery_date
        WHERE e.delivery_date IS NULL OR o.delivery_date IS NULL OR e.records <> o.records) AS invalid_days
FROM {stage}
"""


def _validate_stage(athena, mart_name, staging_table, daily_counts):
    query = build_smard_mart_validation_query(mart_name, staging_table, daily_counts)
    query_id = execute(athena, query)
    rows = athena.get_query_results(QueryExecutionId=query_id)["ResultSet"]["Rows"]
    expected_count = sum(daily_counts.values()) * SMARD_MARTS[mart_name].rows_per_interval
    expected = dict(zip(_METRICS, (expected_count, 0, 0, 0)))
    try:
        header = [item["VarCharValue"] for item in rows[0]["Data"]]
        counts = [int(item["VarCharValue"]) for item in rows[1]["Data"]]
        if len(rows) != 2 or header != list(_METRICS) or len(counts) != len(_METRICS):
            raise ValueError("Unexpected columns or number of rows")
    except (IndexError, KeyError, TypeError, ValueError) as exc:
        raise ValueError(f"{mart_name}: unexpected Athena validation result") from exc
    result = dict(zip(header, counts))
    if result != expected:
        raise ValueError(f"{mart_name}: invalid Parquet snapshot {result}; expected {expected}")
    return expected_count


def _verify_gold_snapshot(glue, definitions, snapshot):
    for definition in definitions:
        name = definition["Name"]
        current = glue.get_table(DatabaseName=DATABASE_NAME, Name=name)["Table"]
        if (current.get("StorageDescriptor", {}).get("Location") != definition["StorageDescriptor"]["Location"]
                or current.get("Parameters", {}).get("smard_gold_snapshot_id") != snapshot):
            raise ValueError(f"{name}: Glue does not point to the requested SMARD Gold snapshot")


def _prepare_mart(mart_name, bucket_name, snapshot, daily_counts, athena, glue):
    spec = SMARD_MARTS[mart_name]
    name = f"analytics_smard_{mart_name}"
    sql = load_smard_mart_sql(mart_name)
    identity = json.dumps([snapshot, sql, [day.isoformat() for day in daily_counts]])
    fingerprint = hashlib.sha256(identity.encode("utf-8")).hexdigest()
    root = f"s3://{bucket_name}/gold/analytics/{name.removeprefix('analytics_')}/snapshots/"
    expected_count = sum(daily_counts.values()) * spec.rows_per_interval
    try:
        current = glue.get_table(DatabaseName=DATABASE_NAME, Name=name)["Table"]
    except glue.exceptions.EntityNotFoundException:
        current = {}
    params = current.get("Parameters", {})
    location = current.get("StorageDescriptor", {}).get("Location", "")
    if (params.get("analytics_fingerprint") == fingerprint
            and params.get("smard_gold_snapshot_id") == snapshot
            and params.get("analytics_row_count") == str(expected_count)
            and re.fullmatch(re.escape(root) + r"[a-f0-9]{32}/", location)):
        return None, {"table": name, "rows": expected_count, "location": location, "skipped": True}

    columns = get_columns(athena, sql)
    required = {*spec.grain, "delivery_date", "interval_start_utc", *spec.required_measures}
    if not required <= {column["Name"] for column in columns}:
        raise ValueError(f"{name}: missing required reporting columns")
    run_id = uuid.uuid4().hex
    location = f"{root}{run_id}/"
    execute(athena, f"UNLOAD ({sql}) TO '{location}' WITH (format = 'PARQUET', compression = 'SNAPPY')")
    staging_name = f"_staging_{name}_{run_id[:12]}"
    schema = [(column["Name"], column["Type"]) for column in columns]
    staging_input = build_table_input(staging_name, schema, location)
    glue.create_table(DatabaseName=DATABASE_NAME, TableInput=staging_input)
    try:
        count = _validate_stage(athena, mart_name, staging_name, daily_counts)
    finally:
        glue.delete_table(DatabaseName=DATABASE_NAME, Name=staging_name)

    definition = build_table_input(name, schema, location)
    definition["Parameters"].update(
        analytics_fingerprint=fingerprint, analytics_row_count=str(count), smard_gold_snapshot_id=snapshot,
    )
    return definition, {"table": name, "rows": count, "location": location, "skipped": False}


def publish_smard_marts(gold_uris, delivery_dates, bucket_name, athena, glue):
    """Materialize all changed marts, then switch Glue with best-effort rollback.

    Call only after Gold validation and serialize Gold and mart publication.
    """
    days = tuple(delivery_dates)
    if not days or any(type(day) is not date for day in days):
        raise ValueError("Expected at least one SMARD delivery date")
    if not re.fullmatch(r"[a-z0-9][a-z0-9.\-]{1,61}[a-z0-9]", bucket_name):
        raise ValueError("Invalid analytics bucket name")
    daily_counts = {}
    for day in sorted(set(days)):
        begin, end = delivery_utc_bounds(day, day + timedelta(days=1))
        daily_counts[day] = (end - begin) // timedelta(minutes=15)
    gold_tables = build_smard_table_inputs(gold_uris, bucket_name)
    snapshot = gold_tables[0]["Parameters"]["smard_gold_snapshot_id"]
    _verify_gold_snapshot(glue, gold_tables, snapshot)
    prepared = [
        _prepare_mart(mart, bucket_name, snapshot, daily_counts, athena, glue)
        for mart in SMARD_MARTS
    ]
    _verify_gold_snapshot(glue, gold_tables, snapshot)
    definitions = [definition for definition, _ in prepared if definition is not None]
    publish_glue_tables(glue, definitions, label="SMARD analytics")
    return {result["table"]: result for _, result in prepared}
