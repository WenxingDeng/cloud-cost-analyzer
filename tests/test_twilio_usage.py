"""
Tests for the Twilio loader (pipelines/twilio_usage_pipeline.py). No Twilio needed.

Run: uv run python -m unittest tests/test_twilio_usage.py -v
"""
import datetime as dt
import pathlib
import sys
import tempfile
import unittest

import pyarrow.parquet as pq

ROOT = pathlib.Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "pipelines"))

import twilio_usage_pipeline as twilio  # noqa: E402


class Response:
    def __init__(self, status, body, headers=None):
        self.status_code, self._body, self.headers = status, body, headers or {}

    def json(self):
        return self._body


class FakeTwilio:
    """A fake Usage/Records/Daily.json: every category costs 1.0 a day, totalprice 20.0; pages of `page_size`."""

    def __init__(self, page_size=1000):
        self.page_size = page_size
        self.calls = []
        self.auth = None

    def get(self, url, params, timeout):
        if params is None:  # a next page: the query is in the URL
            query = dict(p.split("=") for p in url.split("?")[1].split("&"))
            params, offset = query, int(query["Page"]) * self.page_size
        else:
            offset = 0
        self.calls.append(params["Category"])
        start, end = dt.date.fromisoformat(params["StartDate"]), dt.date.fromisoformat(params["EndDate"])
        days = [start + dt.timedelta(n) for n in range((end - start).days + 1)]
        price = 20.0 if params["Category"] == twilio.TOTAL else 1.0
        records = [{"start_date": d.isoformat(), "price": str(price), "usage": "3", "usage_unit": "segments"}
                   for d in days[offset:offset + self.page_size]]
        more = offset + self.page_size < len(days)
        next_uri = (f"/2010-04-01/Accounts/AC1/Usage/Records/Daily.json?Category={params['Category']}"
                    f"&StartDate={start}&EndDate={end}&Page={offset // self.page_size + 1}") if more else None
        return Response(200, {"usage_records": records, "next_page_uri": next_uri})


class LoadTest(unittest.TestCase):
    def setUp(self):
        self.root = pathlib.Path(tempfile.mkdtemp()) / "twilio_costs"
        self.slept = []

    def api(self, fake):
        return twilio.TwilioUsage("AC1", "SK1", "secret", session=fake, sleep=self.slept.append)

    def read(self, month):
        return pq.read_table(twilio.month_file(self.root, month)).to_pylist()

    def test_first_run_writes_every_month_up_to_today(self):
        today = dt.date(2026, 12, 3)
        months = twilio.load(self.root, self.api(FakeTwilio()), today)
        self.assertEqual((months[0], months[-1], len(months)), (dt.date(2024, 12, 1), dt.date(2026, 12, 1), 25))
        december = self.read(dt.date(2026, 12, 1))
        self.assertEqual(len(december), 3 * (1 + len(twilio.CATEGORIES)))
        self.assertEqual(max(r["date"] for r in december), today)
        row = next(r for r in december if r["category"] == "sms-inbound")
        self.assertEqual((row["service"], row["cost"], row["usage"], row["usage_unit"]),
                         ("SMS inbound", 1.0, 3.0, "segments"))
        total = next(r for r in december if r["category"] == twilio.TOTAL)
        self.assertEqual((total["service"], total["cost"]), (None, 20.0))

    def test_next_run_rewrites_only_recent_months(self):
        twilio.load(self.root, self.api(FakeTwilio()), dt.date(2026, 12, 3))
        self.assertEqual(twilio.load(self.root, self.api(FakeTwilio()), dt.date(2026, 12, 4)),
                         [dt.date(2026, 11, 1), dt.date(2026, 12, 1)])
        self.assertEqual(twilio.load(self.root, self.api(FakeTwilio()), dt.date(2026, 12, 10)),
                         [dt.date(2026, 12, 1)])

    def test_missing_month_file_is_loaded_again(self):
        twilio.load(self.root, self.api(FakeTwilio()), dt.date(2026, 12, 10))
        twilio.month_file(self.root, dt.date(2025, 3, 1)).unlink()
        self.assertEqual(twilio.load(self.root, self.api(FakeTwilio()), dt.date(2026, 12, 10)),
                         [dt.date(2025, 3, 1), dt.date(2026, 12, 1)])

    def test_follows_next_pages(self):
        fake = FakeTwilio(page_size=10)
        records = self.api(fake).daily("sms-inbound", dt.date(2026, 11, 1), dt.date(2026, 11, 30))
        self.assertEqual((len(records), len(fake.calls)), (30, 3))

    def test_wrong_key_stops_with_a_clear_error(self):
        class Unauthorized(FakeTwilio):
            def get(self, url, params, timeout):
                return Response(401, {"message": "Authenticate"})

        with self.assertRaisesRegex(RuntimeError, "api_key_sid"):
            twilio.load(self.root, self.api(Unauthorized()), dt.date(2026, 12, 3))
        self.assertFalse(self.root.exists())

    def test_rate_limit_waits_and_repeats(self):
        class Limited(FakeTwilio):
            limited = True

            def get(self, url, params, timeout):
                if self.limited:
                    self.limited = False
                    return Response(429, {}, {"Retry-After": "12"})
                return super().get(url, params, timeout)

        records = self.api(Limited()).daily("calls", dt.date(2026, 11, 1), dt.date(2026, 11, 30))
        self.assertEqual((len(records), self.slept), (30, [12]))

    def test_empty_file_without_data(self):
        twilio.write_empty_month(self.root, dt.date(2026, 12, 3))
        self.assertEqual(self.read(dt.date(2026, 12, 1)), [])


if __name__ == "__main__":
    unittest.main()
