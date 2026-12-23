"""Load new months, late observations and revisions without a global skip gate."""

import logging
from datetime import date, datetime, timezone

from config.settings import load_config
from src.ingestion.ember_client import EmberClient
from src.ingestion.ingestion_state import IngestionState
from src.ingestion.s3_writer import S3Writer

logger = logging.getLogger(__name__)


def parse_date(value: str) -> date:
    return datetime.fromisoformat(value.replace("Z", "+00:00")).date()


def normalize_project_start_date(value: str) -> date:
    return parse_date(value + "-01" if len(value) == 7 else value)


def shift_month(value: date, months: int) -> date:
    index = value.year * 12 + value.month - 1 + months
    return date(index // 12, index % 12 + 1, 1)


def plan_request(saved: dict, project_start: date, today: date,
                 lookback_months: int, reconciliation_days: int) -> tuple[date, bool]:
    """Use the saved watermark (not wall clock) so outages cannot skip months.

    Legacy states without a historical-check timestamp receive a full refresh.
    A reconciliation is due by elapsed days, even if the source max is unchanged.
    """
    for value in (lookback_months, reconciliation_days):
        if type(value) is not int or value < 1:
            raise ValueError("Ingestion intervals must be positive integers")
    last = saved.get("last_source_date")
    if last and (parse_date(last) > today or parse_date(last).day != 1):
        raise ValueError("Invalid source-month watermark")
    full = saved.get("last_full_refresh_at")
    full_date = parse_date(full) if full else None
    if full_date and full_date > today:
        raise ValueError("Historical refresh timestamp is in the future")
    if not last or not full_date or (today - full_date).days >= reconciliation_days:
        return project_start, True
    return max(project_start, shift_month(parse_date(last), 1 - lookback_months)), False


def run_ingestion() -> None:
    config = load_config()
    policy = config.get("ingestion", {})
    start = normalize_project_start_date(config["source"]["start_date"])
    now = datetime.now(timezone.utc)
    client = EmberClient()
    writer = S3Writer(bucket_name=config["project"]["bucket"],
                      region_name=config["project"]["region"],
                      bronze_prefix=config["storage"]["bronze_prefix"])
    state = IngestionState(bucket_name=config["project"]["bucket"],
                           region_name=config["project"]["region"])
    for name, dataset in config["datasets"].items():
        saved = state.get_state(name)
        request_start, full = plan_request(
            saved, start, now.date(), policy.get("lookback_months", 12),
            policy.get("full_refresh_interval_days", 90),
        )
        countries = dataset.get("countries", config["countries"])
        logger.info("Ingestion %s | mode=%s | start=%s | countries=%s",
                    name, "historical" if full else "overlap", request_start, len(countries))
        # Never skip because the Options API's global max date is unchanged.
        response = client.fetch_dataset(endpoint=dataset["endpoint"], countries=countries,
                                        start_date=request_start.isoformat())
        rows = response.get("data", [])
        if not rows:
            # Empty responses must not mark a historical reconciliation complete.
            raise ValueError(f"Empty source response for {name}; state unchanged")
        dates = []
        for row in rows:
            observed = parse_date(row["date"])
            if (row.get("entity_code") not in countries or observed < request_start
                    or observed > now.date() or observed.day != 1):
                raise ValueError(f"Source row outside requested monthly scope: {name}")
            dates.append(observed)
        actual_latest = max(dates)
        reported = response.get("stats", {}).get("query_value_range", {}).get("date", {}).get("max")
        if reported and parse_date(reported) != actual_latest:
            raise ValueError(f"Source maximum does not match returned observations: {name}")
        old = saved.get("last_source_date")
        watermark = max(actual_latest, parse_date(old)) if old else actual_latest
        uri = writer.upload_raw_json(data=response, dataset=name)
        # A watermark records Bronze receipt, never country completeness.
        state.update(dataset=name, last_source_date=watermark.isoformat(),
                     last_full_refresh_at=now.isoformat() if full else saved.get("last_full_refresh_at"))
        logger.info("Ingestion %s | rows=%s | watermark=%s | bronze=%s",
                    name, len(rows), watermark, uri)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    run_ingestion()
