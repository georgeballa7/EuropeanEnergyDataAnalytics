"""Fetch and validate SMARD quarter-hour CSV exports for the German market."""

import csv
import io
import json
import re
from dataclasses import dataclass
from datetime import date, datetime, time, timedelta, timezone
from decimal import Decimal
from time import sleep
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen
from zoneinfo import ZoneInfo


_ENDPOINT = "https://www.smard.de/nip-download-manager/nip/download/market-data"
_BERLIN = ZoneInfo("Europe/Berlin")
_QUARTER = timedelta(minutes=15)
_TIME_FORMAT = "%d.%m.%Y %H:%M"
_NUMBER = re.compile(r"-?(?:[0-9]+|[0-9]{1,3}(?:\.[0-9]{3})+)(?:,[0-9]+)?")


@dataclass(frozen=True)
class SmardExport:
    area: str
    unit: str
    columns: tuple[tuple[int, str], ...]


EXPORTS = {
    "generation_actual": SmardExport("DE", "MWh", (
        (1004066, "Biomasse"),
        (1001226, "Wasserkraft"),
        (1001225, "Wind Offshore"),
        (1004067, "Wind Onshore"),
        (1004068, "Photovoltaik"),
        (1001228, "Sonstige Erneuerbare"),
    )),
    "generation_forecast": SmardExport("DE", "MWh", (
        # This is the Gesamt series verified for January 2026.
        (2000122, "Gesamt"),
        (2005097, "Photovoltaik und Wind"),
        (2003791, "Wind Offshore"),
        (2000123, "Wind Onshore"),
        (2000125, "Photovoltaik"),
        (2000715, "Sonstige"),
    )),
    "consumption_actual": SmardExport("DE", "MWh", (
        (5000410, "Netzlast"),
        (5005140, "Netzlast inkl. Pumpspeicher"),
        (5004387, "Pumpspeicher"),
        (5004359, "Residuallast"),
    )),
    "consumption_forecast": SmardExport("DE", "MWh", (
        (6000411, "Netzlast"),
        (6004362, "Residuallast"),
    )),
    "day_ahead_price": SmardExport("DE-LU", "€/MWh", (
        (8004169, "Deutschland/Luxemburg"),
    )),
}


class SmardDataError(ValueError):
    """A downloaded export does not satisfy the agreed source schema."""


class SmardMissingDataError(SmardDataError):
    """SMARD explicitly has missing data for the requested interval."""


@dataclass(frozen=True)
class SmardInterval:
    start_utc: datetime
    end_utc: datetime
    delivery_date: date
    utc_offset_minutes: int
    source_start: str
    source_end: str
    values: dict[str, Decimal]


def delivery_utc_bounds(start: date, end: date) -> tuple[datetime, datetime]:
    """Return UTC bounds for a range of Berlin delivery dates."""
    if start >= end:
        raise ValueError("start must be before the exclusive end date")
    return (
        datetime.combine(start, time.min, tzinfo=_BERLIN).astimezone(timezone.utc),
        datetime.combine(end, time.min, tzinfo=_BERLIN).astimezone(timezone.utc),
    )


class SmardClient:
    def __init__(self, timeout: float = 30):
        self.timeout = timeout

    def fetch_csv(self, dataset: str, start: date, end: date) -> bytes:
        """Return the original CSV bytes for Berlin delivery dates in [start, end)."""
        source = EXPORTS[dataset]
        start_utc, end_utc = delivery_utc_bounds(start, end)
        payload = {"request_form": [{
            "moduleIds": [module for module, _ in source.columns],
            "region": source.area,
            "resolution": "quarterhour",
            "format": "CSV",
            "timestamp_from": int(start_utc.timestamp()) * 1_000,
            "timestamp_to": int(end_utc.timestamp()) * 1_000,
            "type": "discrete",
            "language": "de",
        }]}
        request = Request(
            _ENDPOINT,
            data=json.dumps(payload).encode("utf-8"),
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        for attempt in range(4):
            try:
                with urlopen(request, timeout=self.timeout) as response:
                    return response.read()
            except HTTPError as exc:
                if attempt == 3 or exc.code not in {429, 500, 502, 503, 504}:
                    raise
            except (URLError, TimeoutError):
                if attempt == 3:
                    raise
            sleep(2 ** attempt)


def parse_smard_csv(
    dataset: str, content: bytes, start: date, end: date,
) -> list[SmardInterval]:
    """Validate schema, values and UTC interval order for a complete date range."""
    source = EXPORTS[dataset]
    cursor, end_utc = delivery_utc_bounds(start, end)
    columns = {
        f"{label} [{source.unit}] Originalauflösungen": label
        for _, label in source.columns
    }
    expected_header = {"Datum von", "Datum bis", *columns}
    try:
        reader = csv.reader(
            io.StringIO(content.decode("utf-8-sig"), newline=""),
            delimiter=";",
            strict=True,
        )
        header = next(reader, [])
        if header[:2] != ["Datum von", "Datum bis"] or (
            len(header) != len(expected_header) or set(header) != expected_header
        ):
            raise SmardDataError(f"{dataset}: unexpected CSV header: {header}")

        intervals = []
        for line, row in enumerate(reader, start=2):
            if row == ["Keine Daten für gegebene Anfrage"]:
                raise SmardMissingDataError(f"{dataset}: SMARD has no data for {start} through {end} (exclusive)")
            if cursor >= end_utc or len(row) != len(header):
                raise SmardDataError(f"{dataset}: unexpected CSV row {line}")
            local = cursor.astimezone(_BERLIN)
            wall_end = local.replace(tzinfo=None) + _QUARTER
            # SMARD prints the end as start plus 15 minutes on the wall clock.
            # Validate both labels against UTC order to resolve the autumn fold.
            if row[:2] != [local.strftime(_TIME_FORMAT), wall_end.strftime(_TIME_FORMAT)]:
                raise SmardDataError(
                    f"{dataset}: row {line} does not match interval {cursor.isoformat()}"
                )
            values = {}
            for name, value in zip(header[2:], row[2:]):
                if value in {"", "-"}:
                    raise SmardMissingDataError(f"{dataset}: missing {columns[name]} at row {line}")
                if not _NUMBER.fullmatch(value):
                    raise SmardDataError(
                        f"{dataset}: missing or invalid {columns[name]} at row {line}: {value!r}"
                    )
                values[columns[name]] = Decimal(value.replace(".", "").replace(",", "."))
            next_cursor = cursor + _QUARTER
            intervals.append(SmardInterval(
                start_utc=cursor,
                end_utc=next_cursor,
                delivery_date=local.date(),
                utc_offset_minutes=int(local.utcoffset() / timedelta(minutes=1)),
                source_start=row[0],
                source_end=row[1],
                values=values,
            ))
            cursor = next_cursor
    except (UnicodeDecodeError, csv.Error) as exc:
        raise SmardDataError(f"{dataset}: could not read UTF-8 CSV") from exc

    if cursor != end_utc:
        raise SmardMissingDataError(
            f"{dataset}: incomplete period, first missing interval {cursor.isoformat()}"
        )
    return intervals
