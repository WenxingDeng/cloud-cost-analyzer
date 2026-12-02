"""
Tests for the Vercel loader (pipelines/vercel_v0_billing_pipeline.py). No App Studio needed.

Run: uv run python -m unittest tests/test_vercel_v0_billing.py -v
"""
import datetime as dt
import pathlib
import sys
import tempfile
import unittest

import pyarrow.parquet as pq

ROOT = pathlib.Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "pipelines"))

import vercel_v0_billing_pipeline as vercel  # noqa: E402

UTC = dt.timezone.utc


class Response:
    def __init__(self, status, body, headers=None):
        self.status_code, self._body, self.headers = status, body, headers or {}

    def json(self):
        return self._body


class FakeAppStudio:
    """A fake /internal/v0_billing/daily: `stored` maps day -> status; a `date=` request for a day not stored
    answers 202 `pending_polls` times, then stores the day as provisional."""

    def __init__(self, stored, pending_polls=1, statuses=None):
        self.stored = dict(stored)
        self.pending_polls = pending_polls
        self.statuses = statuses or {}  # day -> forced status code for date= requests
        self.polls = {}
        self.calls = []
        self.headers = {}

    def row(self, day):
        estimated = dt.date(2026, 7, 26) <= day <= dt.date(2026, 10, 30)
        return {"date": day.isoformat(), "account": "appstudio-production", "status": self.stored[day],
                "total_cost_usd": 10.0, "estimated_cost_usd": 4.0 if estimated else 0.0, "estimated": estimated}

    def get(self, url, params, timeout):
        self.calls.append(dict(params))
        if "date" in params:
            day = dt.date.fromisoformat(params["date"])
            if day in self.statuses:
                return Response(self.statuses[day], {"error": "fetch_failed", "retry_after": 900})
            if day not in self.stored:
                self.polls[day] = self.polls.get(day, 0) + 1
                if self.polls[day] <= self.pending_polls:
                    return Response(202, {"status": "pending"}, {"Retry-After": "30"})
                self.stored[day] = "provisional"
            elif self.stored[day] == "provisional":
                self.stored[day] = "final"  # the endpoint refetches it; the next read sees it final
            return Response(200, {"data": [self.row(day)], "missing_dates": []})
        start, end = dt.date.fromisoformat(params["from"]), dt.date.fromisoformat(params["to"])
        assert (end - start).days < vercel.MAX_RANGE_DAYS
        days = [start + dt.timedelta(n) for n in range((end - start).days + 1)]
        return Response(200, {"data": [self.row(d) for d in days if d in self.stored],
                              "missing_dates": [d.isoformat() for d in days if d not in self.stored]})


def days(first, last, status="imported"):
    return {first + dt.timedelta(n): status for n in range((last - first).days + 1)}


class LoadTest(unittest.TestCase):
    def setUp(self):
        self.root = pathlib.Path(tempfile.mkdtemp()) / "vercel_costs"
        self.slept = []

    def api(self, fake):
        return vercel.V0Billing("https://appstudio.example", "key", session=fake, sleep=self.slept.append)

    def read(self, month):
        return pq.read_table(vercel.month_file(self.root, month)).to_pylist()

    def test_latest_closed_day_changes_at_six_utc(self):
        self.assertEqual(vercel.latest_closed_day(dt.datetime(2026, 12, 3, 2, tzinfo=UTC)), dt.date(2026, 12, 1))
        self.assertEqual(vercel.latest_closed_day(dt.datetime(2026, 12, 3, 6, tzinfo=UTC)), dt.date(2026, 12, 2))

    def test_first_run_writes_every_month_and_fetches_the_new_day(self):
        now = dt.datetime(2026, 12, 3, 2, tzinfo=UTC)  # latest closed day: 12-01
        fake = FakeAppStudio(days(vercel.FIRST_DAY, dt.date(2026, 11, 30)))
        months = vercel.load(self.root, self.api(fake), now)
        self.assertEqual((months[0], months[-1], len(months)), (dt.date(2025, 6, 1), dt.date(2026, 12, 1), 19))
        self.assertIn({"account": "appstudio-production", "date": "2026-12-01"}, fake.calls)
        self.assertEqual(self.slept, [30])
        self.assertEqual([(r["date"], r["status"]) for r in self.read(dt.date(2026, 12, 1))],
                         [(dt.date(2026, 12, 1), "provisional")])
        self.assertEqual(self.read(dt.date(2025, 6, 1))[0]["date"], vercel.FIRST_DAY)
        row = self.read(dt.date(2026, 8, 1))[0]
        self.assertEqual((row["provider"], row["service"], row["cost"], row["estimated_cost"], row["estimated"]),
                         ("Vercel", "v0", 10.0, 4.0, True))

    def test_next_run_rewrites_only_recent_months_and_refetches_due_provisional_days(self):
        fake = FakeAppStudio(days(vercel.FIRST_DAY, dt.date(2026, 11, 26)) | days(dt.date(2026, 11, 27), dt.date(2026, 11, 30), "provisional"))
        now = dt.datetime(2026, 12, 3, 7, tzinfo=UTC)  # latest closed day: 12-02; 11-29 and older due final
        vercel.load(self.root, self.api(fake), now)
        fake.calls.clear()
        months = vercel.load(self.root, self.api(fake), now + dt.timedelta(days=1))
        self.assertEqual(months, [dt.date(2026, 11, 1), dt.date(2026, 12, 1)])
        asked = sorted(c["date"] for c in fake.calls if "date" in c)
        # 12-03 is new (202, then 200); 12-01 is provisional and now due its final refetch. 11-27..11-30 were
        # refetched by the first run.
        self.assertEqual(asked, ["2026-12-01", "2026-12-03", "2026-12-03"])
        november = {r["date"]: r["status"] for r in self.read(dt.date(2026, 11, 1))}
        self.assertEqual(november[dt.date(2026, 11, 29)], "final")

    def test_day_still_pending_after_the_wait_is_left_for_the_next_run(self):
        fake = FakeAppStudio(days(vercel.FIRST_DAY, dt.date(2026, 11, 30)), pending_polls=10 ** 6)
        ticks = iter(range(0, 10 ** 6, 30))
        vercel.fetch_recent(self.api(fake), dt.datetime(2026, 12, 3, 2, tzinfo=UTC), clock=lambda: next(ticks))
        self.assertLessEqual(len(self.slept), vercel.FETCH_WAIT_SECONDS // 30)
        self.assertNotIn(dt.date(2026, 12, 1), fake.stored)

    def test_failed_fetch_does_not_stop_the_load(self):
        fake = FakeAppStudio(days(vercel.FIRST_DAY, dt.date(2026, 11, 30)), statuses={dt.date(2026, 12, 1): 503})
        vercel.load(self.root, self.api(fake), dt.datetime(2026, 12, 3, 2, tzinfo=UTC))
        self.assertEqual(self.read(dt.date(2026, 12, 1)), [])
        self.assertEqual(len(self.read(dt.date(2026, 11, 1))), 30)

    def test_wrong_key_stops_with_a_clear_error(self):
        class Unauthorized(FakeAppStudio):
            def get(self, url, params, timeout):
                return Response(401, {"error": "unauthorized"})

        with self.assertRaisesRegex(RuntimeError, "production_api_key"):
            vercel.load(self.root, self.api(Unauthorized({})), dt.datetime(2026, 12, 3, 2, tzinfo=UTC))
        self.assertFalse(self.root.exists())

    def test_rate_limit_waits_and_repeats(self):
        class Limited(FakeAppStudio):
            limited = True

            def get(self, url, params, timeout):
                if self.limited:
                    self.limited = False
                    return Response(429, {}, {"Retry-After": "12"})
                return super().get(url, params, timeout)

        fake = Limited(days(dt.date(2026, 11, 1), dt.date(2026, 11, 30)))
        rows, missing = self.api(fake).days(dt.date(2026, 11, 1), dt.date(2026, 11, 30))
        self.assertEqual((len(rows), missing, self.slept), (30, [], [12]))


if __name__ == "__main__":
    unittest.main()
