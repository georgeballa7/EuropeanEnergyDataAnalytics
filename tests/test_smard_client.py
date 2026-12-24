import csv
import io
import json
import unittest
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from unittest.mock import DEFAULT, patch
from urllib.error import HTTPError
from zoneinfo import ZoneInfo

from src.ingestion.smard_client import SmardClient, SmardDataError, SmardMissingDataError, parse_smard_csv


_HEADER = ["Datum von", "Datum bis", "Deutschland/Luxemburg [€/MWh] Originalauflösungen"]
_BERLIN = ZoneInfo("Europe/Berlin")
_QUARTER = timedelta(minutes=15)
_FORMAT = "%d.%m.%Y %H:%M"


def _price_export(day, interval_count):
    buffer = io.StringIO(newline="")
    writer = csv.writer(buffer, delimiter=";")
    writer.writerow(_HEADER)
    midnight_utc = datetime(day.year, day.month, day.day, tzinfo=_BERLIN).astimezone(timezone.utc)
    for index in range(interval_count):
        start = (midnight_utc + index * _QUARTER).astimezone(_BERLIN).replace(tzinfo=None)
        writer.writerow([start.strftime(_FORMAT), (start + _QUARTER).strftime(_FORMAT), "-1.234,56"])
    return buffer.getvalue().encode("utf-8-sig")


class TestSmardClient(unittest.TestCase):
    @patch("src.ingestion.smard_client.sleep")
    @patch("src.ingestion.smard_client.urlopen")
    def test_fetch_retries_a_transient_service_error(self, urlopen, sleep):
        error = HTTPError("https://www.smard.de", 503, "Service Unavailable", {}, None)
        urlopen.side_effect = [error, DEFAULT]
        urlopen.return_value.__enter__.return_value.read.return_value = b"original CSV"
        result = SmardClient().fetch_csv("day_ahead_price", date(2025, 10, 1), date(2025, 10, 2))
        self.assertEqual(result, b"original CSV")
        self.assertEqual(urlopen.call_count, 2)
        sleep.assert_called_once_with(1)

    @patch("src.ingestion.smard_client.urlopen")
    def test_fetch_uses_berlin_delivery_day_bounds(self, urlopen):
        urlopen.return_value.__enter__.return_value.read.return_value = b"original CSV"
        result = SmardClient(timeout=12).fetch_csv("day_ahead_price", date(2026, 3, 29), date(2026, 3, 30))
        request = urlopen.call_args.args[0]
        payload = json.loads(request.data)["request_form"][0]
        self.assertEqual(result, b"original CSV")
        self.assertEqual(payload["moduleIds"], [8004169])
        self.assertEqual(payload["region"], "DE-LU")
        self.assertEqual(payload["resolution"], "quarterhour")
        self.assertEqual(payload["timestamp_from"], 1774738800000)
        self.assertEqual(payload["timestamp_to"] - payload["timestamp_from"], 23 * 3_600_000)
        self.assertEqual(urlopen.call_args.kwargs["timeout"], 12)

    def test_spring_gap_uses_utc_duration(self):
        day = date(2026, 3, 29)
        rows = parse_smard_csv("day_ahead_price", _price_export(day, 92), day, day + timedelta(days=1))
        self.assertEqual(len(rows), 92)
        self.assertEqual(rows[7].source_end, "29.03.2026 02:00")
        self.assertEqual(rows[8].source_start, "29.03.2026 03:00")
        self.assertEqual(rows[7].end_utc, rows[8].start_utc)

    def test_autumn_fold_keeps_both_local_times(self):
        day = date(2026, 10, 25)
        rows = parse_smard_csv("day_ahead_price", _price_export(day, 100), day, day + timedelta(days=1))
        self.assertEqual(len(rows), 100)
        self.assertEqual(rows[8].source_start, rows[12].source_start)
        self.assertEqual([rows[8].utc_offset_minutes, rows[12].utc_offset_minutes], [120, 60])
        self.assertEqual(rows[12].start_utc - rows[8].start_utc, timedelta(hours=1))
        self.assertEqual(rows[8].values["Deutschland/Luxemburg"], Decimal("-1234.56"))

    def test_rejects_missing_intervals_invalid_values_and_changed_units(self):
        day = date(2026, 1, 5)
        end = date(2026, 1, 6)
        complete = _price_export(day, 96)
        samples = {
            "incomplete period": (SmardMissingDataError, _price_export(day, 95)),
            "does not match interval": (
                SmardDataError, complete.replace(b"00:15;05.01.2026 00:30", b"00:00;05.01.2026 00:15", 1),
            ),
            "missing Deutschland/Luxemburg": (SmardMissingDataError, complete.replace(b"-1.234,56", b"-", 1)),
            "unexpected CSV header": (SmardDataError, complete.replace(b"/MWh", b"/kWh", 1)),
            "SMARD has no data": (
                SmardMissingDataError, complete.splitlines()[0] + "\nKeine Daten für gegebene Anfrage\n".encode(),
            ),
        }
        for error, (error_type, data) in samples.items():
            with self.subTest(error=error):
                with self.assertRaisesRegex(error_type, error) as raised:
                    parse_smard_csv("day_ahead_price", data, day, end)
                self.assertIs(type(raised.exception), error_type)


if __name__ == "__main__":
    unittest.main()
