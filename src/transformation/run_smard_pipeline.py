"""Prepare and publish the complete SMARD history with a seven-day source refresh."""

import hashlib
import json
import logging
from contextlib import closing
from datetime import date, datetime, timedelta
from zoneinfo import ZoneInfo

from botocore.exceptions import ClientError

from src.analytics.publish_smard_marts import publish_smard_marts
from src.catalog.smard_catalog import publish_smard_gold
from src.ingestion.smard_bronze import SmardBronzeWriter, ingest_smard_day
from src.ingestion.smard_client import EXPORTS, SmardClient, SmardMissingDataError
from src.transformation.run_smard_gold import transform_smard_gold
from src.transformation.smard_silver import transform_smard_day
from src.utils.s3_conditional_write import put_s3_object_once


SMARD_START_DATE = date(2025, 10, 1)
SMARD_LOOKBACK_DAYS = 7
BERLIN = ZoneInfo("Europe/Berlin")
_ONE_DAY = timedelta(days=1)
_PUBLISHED_KEY = "control/smard/published.json"
_STATE_VERSION = 1
logger = logging.getLogger(__name__)


def _read_json(s3, bucket, key):
    try:
        response = s3.get_object(Bucket=bucket, Key=key)
    except ClientError as exc:
        if exc.response.get("Error", {}).get("Code") in {"NoSuchKey", "404"}:
            return None
        raise
    with closing(response["Body"]) as body:
        result = json.load(body)
    if not isinstance(result, dict):
        raise ValueError(f"Invalid SMARD control file: {key}")
    return result


def _json_bytes(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":")).encode("utf-8")


def _identity(selection):
    return hashlib.sha256(_json_bytes(selection)).hexdigest()


def _write_json(s3, bucket, key, value, *, put_once=False):
    params = {"Bucket": bucket, "Key": key, "Body": _json_bytes(value),
              "ContentType": "application/json"}
    if put_once:
        put_s3_object_once(s3, **params)
    else:
        s3.put_object(**params)


def _dates(start, end):
    return [start + timedelta(days=index) for index in range((end - start).days + 1)]


def _selection(control):
    if control is None:
        return {}
    if control.get("version") != _STATE_VERSION or not isinstance(control.get("silver"), dict):
        raise ValueError("Invalid SMARD control-file version or Silver selection")
    silver = control["silver"]
    days = sorted(date.fromisoformat(day) for day in silver)
    if not days or days[0] < SMARD_START_DATE:
        raise ValueError("SMARD control file must contain delivery days from 2025-10-01 onwards")
    if any(not isinstance(uris, dict) or uris.keys() != EXPORTS.keys() for uris in silver.values()):
        raise ValueError("Each day in the SMARD control file must have five Silver objects")
    return {day: silver[day.isoformat()] for day in days}


def _through(control, selection):
    """Read the scanned boundary, including any missing days at its end."""
    if control is None:
        return SMARD_START_DATE - _ONE_DAY
    boundary = date.fromisoformat(control["through"]) if "through" in control else max(selection)
    if boundary < max(selection):
        raise ValueError("SMARD delivery dates exceed the control-file boundary")
    return boundary


def prepare_smard_run(
    as_of: datetime, run_id: str, bucket_name: str, s3, source: SmardClient | None = None,
) -> str | None:
    """Fetch complete days and persist a run plan. Retry from the last prepared day."""
    if as_of.utcoffset() is None:
        raise ValueError("SMARD run time must include a time zone")
    last_complete = as_of.astimezone(BERLIN).date() - _ONE_DAY
    published = _read_json(s3, bucket_name, _PUBLISHED_KEY)
    selected = _selection(published)
    if last_complete < SMARD_START_DATE or last_complete < _through(published, selected):
        logger.info("Skipping SMARD run dated %s because the published history is newer", last_complete)
        return None

    run_key = hashlib.sha256(run_id.encode("utf-8")).hexdigest()
    prefix = f"control/smard/runs/{run_key}/"
    plan_key = f"{prefix}plan.json"
    if _read_json(s3, bucket_name, plan_key) is not None:
        return plan_key

    lookback_start = max(SMARD_START_DATE, last_complete - timedelta(days=SMARD_LOOKBACK_DAYS - 1))
    # Retry every unpublished day, including gaps outside the rolling window.
    refresh_days = [
        day for day in _dates(SMARD_START_DATE, last_complete)
        if day >= lookback_start or day not in selected
    ]
    source = source if source is not None else SmardClient()
    writer = SmardBronzeWriter(bucket_name, s3)
    logger.info("Refreshing %s SMARD delivery days through %s", len(refresh_days), last_complete)
    for day in refresh_days:
        key = f"{prefix}silver/{day}.json"
        cache_key = f"control/smard/prepared/v{_STATE_VERSION}/{day}.json"
        uris = _read_json(s3, bucket_name, key)
        if uris is None and day < lookback_start:
            uris = _read_json(s3, bucket_name, cache_key)
        if uris is None:
            try:
                bronze = ingest_smard_day(day, source, writer)
                uris = transform_smard_day(day, bronze, bucket_name, s3)
            except SmardMissingDataError as exc:
                status = "retaining the previous version" if day in selected else "retrying on a later run"
                logger.warning("SMARD delivery day %s is incomplete, %s: %s", day, status, exc)
                continue
            _write_json(s3, bucket_name, cache_key, uris)
            _write_json(s3, bucket_name, key, uris, put_once=True)
        selected[day] = uris

    if not selected:
        raise SmardMissingDataError("No complete SMARD delivery days are available for publication")
    plan = {
        "version": _STATE_VERSION,
        "base_selection": _identity(published["silver"] if published else {}),
        "through": last_complete.isoformat(),
        "silver": {day.isoformat(): uris for day, uris in selected.items()},
    }
    _selection(plan)
    _write_json(s3, bucket_name, plan_key, plan, put_once=True)
    return plan_key


def publish_smard_run(plan_key: str, bucket_name: str, s3, glue, athena) -> None:
    """Advance the published selection after Gold, Athena and all marts succeed."""
    plan = _read_json(s3, bucket_name, plan_key)
    if plan is None:
        raise ValueError(f"Missing SMARD run plan: {plan_key}")
    selected = _selection(plan)
    published = _read_json(s3, bucket_name, _PUBLISHED_KEY)
    current = _selection(published)
    through = _through(plan, selected)
    if through < _through(published, current):
        raise ValueError("SMARD run would move the delivery boundary backwards")
    reused = current == selected
    if not reused and plan.get("base_selection") != _identity(published["silver"] if published else {}):
        raise ValueError("SMARD published selection changed after the run was prepared")
    if not current.keys() <= selected.keys():
        raise ValueError("SMARD run would remove previously published delivery days")

    logger.info("Publishing validated SMARD history for %s delivery days", len(selected))
    # Recheck the catalog even if the source versions are unchanged. A previous
    # attempt may have updated Glue before failing to publish the marts.
    gold = published["gold"] if reused else transform_smard_gold(selected, bucket_name, s3)
    publish_smard_gold(gold, selected, bucket_name, glue, athena)
    marts = publish_smard_marts(gold, selected, bucket_name, athena, glue)
    missing_days = [day.isoformat() for day in _dates(SMARD_START_DATE, through) if day not in selected]
    logger.info("SMARD publication through %s has %s open delivery days", through, len(missing_days))
    receipt = {
        "version": _STATE_VERSION, "through": through.isoformat(), "missing_delivery_dates": missing_days,
        "silver": plan["silver"], "gold": gold, "marts": marts,
    }
    _write_json(s3, bucket_name, _PUBLISHED_KEY, receipt)
