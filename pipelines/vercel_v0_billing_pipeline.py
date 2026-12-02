"""
Vercel (v0) cost from App Studio's internal v0 billing endpoint into month files for the Rill dashboards.

    viz_rill/data/vercel_costs/YYYY-MM.parquet   cost per UTC day: date, provider, service, account,
                                                 cost, estimated_cost, estimated, status

App Studio is the only Vercel user. It fetches its v0 usage from the V0 API with its own key (which it does
not share) and serves it per UTC day. Vercel bills it through AWS Marketplace in a few large amounts a year;
the AWS loader leaves those out, so Vercel cost comes from here only.

How App Studio serves the data (GET /internal/v0_billing/daily):
- `from`/`to` (at most 31 days here) returns the days it has stored and lists the others in `missing_dates`.
  It never fetches from V0.
- `date=` asks for one day. When the day is not stored yet, App Studio answers 202 and fetches it from V0
  (a few minutes); asking again later returns it (200).
- A day D closes at D+1 06:00 UTC. App Studio fetches it once after that (`provisional`) and once more after
  D+3 06:00 UTC (`final`); asking for a provisional day after D+3 06:00 starts that refetch.
- Days from 2026-07-26 to 2026-10-30 are partly estimated by App Studio (the V0 API has no data for them):
  `estimated_cost` is that part of `cost`.

Each run:
1. Reads the last RECENT_DAYS closed days and asks App Studio for each one that is missing or still
   provisional but old enough to be final (`date=`), waiting up to FETCH_WAIT_SECONDS in all for the 202s.
2. Rewrites the files of the months those days fall in and of any month without a file (on the first run:
   every month since FIRST_DAY).
A day still missing after the wait is asked for again by the next run.

Settings: [sources.v0_billing] base_url (and optional account) in .dlt/config.toml; the endpoint key
production_api_key in .dlt/secrets.toml.
"""
import datetime
import os
import pathlib
import shutil
import time

import dlt
import pyarrow as pa
import requests

FIRST_DAY = datetime.date(2025, 6, 27)  # the endpoint has no data before this day
MAX_RANGE_DAYS = 31
RECENT_DAYS = 7
FETCH_WAIT_SECONDS = 30 * 60
DEFAULT_ACCOUNT = "appstudio-production"

SCHEMA = pa.schema([
    ("date", pa.date32()),
    ("provider", pa.string()),
    ("service", pa.string()),
    ("account", pa.string()),
    ("cost", pa.float64()),
    ("estimated_cost", pa.float64()),
    ("estimated", pa.bool_()),
    ("status", pa.string()),
])


def month_start(day: datetime.date) -> datetime.date:
    return day.replace(day=1)


def next_month(month: datetime.date) -> datetime.date:
    return (month.replace(day=28) + datetime.timedelta(days=4)).replace(day=1)


def month_file(root: pathlib.Path, month: datetime.date) -> pathlib.Path:
    return root / f"{month:%Y-%m}.parquet"


def latest_closed_day(now: datetime.datetime) -> datetime.date:
    """The newest UTC day App Studio will serve: yesterday from 06:00 UTC, else the day before."""
    return (now - datetime.timedelta(hours=6)).date() - datetime.timedelta(days=1)


def final_from(day: datetime.date) -> datetime.datetime:
    """When a day's data is final: D+3 06:00 UTC."""
    return datetime.datetime.combine(day + datetime.timedelta(days=3), datetime.time(6), datetime.timezone.utc)


class V0Billing:
    """Client for App Studio's /internal/v0_billing/daily. `session` is a requests.Session (or a fake)."""

    def __init__(self, base_url, api_key, account=DEFAULT_ACCOUNT, session=None, sleep=time.sleep):
        self.base_url = base_url.rstrip("/")
        self.account = account
        self.session = session or requests.Session()
        self.session.headers["Authorization"] = f"Bearer {api_key}"
        self.sleep = sleep
        self.requests = 0

    def _get(self, params):
        """(status, body) of one request; waits and repeats on 429."""
        while True:
            response = self.session.get(f"{self.base_url}/internal/v0_billing/daily",
                                        params={"account": self.account, **params}, timeout=120)
            self.requests += 1
            if response.status_code == 429:
                self.sleep(int(response.headers.get("Retry-After", 60)))
                continue
            if response.status_code in (401, 404):
                raise RuntimeError(f"v0 billing endpoint answered {response.status_code}: "
                                   "check production_api_key, or ask App Studio whether the endpoint is on")
            return response.status_code, response.json()

    def days(self, start: datetime.date, end: datetime.date):
        """Stored day rows for start..end (inclusive), and the dates App Studio does not have yet."""
        rows, missing = [], []
        while start <= end:
            stop = min(end, start + datetime.timedelta(days=MAX_RANGE_DAYS - 1))
            status, body = self._get({"from": start.isoformat(), "to": stop.isoformat()})
            if status != 200:
                raise RuntimeError(f"v0 billing {start}..{stop}: {status} {body}")
            rows += body["data"]
            missing += [datetime.date.fromisoformat(d) for d in body.get("missing_dates", [])]
            start = stop + datetime.timedelta(days=1)
        return rows, missing

    def request(self, day: datetime.date):
        """Ask for one day. Returns (status, seconds to wait before asking again)."""
        status, body = self._get({"date": day.isoformat()})
        return status, int(body.get("retry_after") or 30)


def to_table(rows) -> pa.Table:
    return pa.Table.from_pylist([
        {
            "date": datetime.date.fromisoformat(r["date"]),
            "provider": "Vercel",
            "service": "v0",
            "account": r["account"],
            "cost": float(r["total_cost_usd"] or 0),
            "estimated_cost": float(r.get("estimated_cost_usd") or 0),
            "estimated": bool(r.get("estimated")),
            "status": r.get("status"),
        }
        for r in rows
    ], schema=SCHEMA)


def write_month(root: pathlib.Path, month: datetime.date, table: pa.Table) -> None:
    import pyarrow.parquet as pq

    root.mkdir(parents=True, exist_ok=True)
    target = month_file(root, month)
    tmp = target.with_name(f".{target.name}.tmp")
    pq.write_table(table, tmp, compression="zstd")
    os.replace(tmp, target)


def recent_days(now: datetime.datetime):
    """First and last of the RECENT_DAYS newest closed days."""
    last = latest_closed_day(now)
    return max(FIRST_DAY, last - datetime.timedelta(days=RECENT_DAYS - 1)), last


def fetch_recent(api: V0Billing, now: datetime.datetime, clock=time.monotonic) -> list:
    """Ask App Studio for the recent days that are missing or due their final refetch, and wait for the
    missing ones. Returns the days asked for."""
    first, last = recent_days(now)
    rows, missing = api.days(first, last)
    due = sorted(set(missing) | {
        datetime.date.fromisoformat(r["date"]) for r in rows
        if r.get("status") == "provisional" and now >= final_from(datetime.date.fromisoformat(r["date"]))
    })
    deadline = clock() + FETCH_WAIT_SECONDS
    for day in due:
        while True:
            status, wait = api.request(day)
            if status != 202:
                if status != 200:
                    print(f"Vercel {day}: App Studio answered {status}, asked again next run", flush=True)
                break
            if clock() + wait > deadline:
                print(f"Vercel {day}: still being fetched by App Studio, asked again next run", flush=True)
                return due
            api.sleep(wait)
    return due


def load(root: pathlib.Path, api: V0Billing, now: datetime.datetime) -> list:
    """Fetch recent days, then rewrite the month files that need it. Returns the months written."""
    fetch_recent(api, now)
    first, last = recent_days(now)
    months, month = [], month_start(FIRST_DAY)
    while month <= month_start(last):
        if month >= month_start(first) or not month_file(root, month).exists():
            months.append(month)
        month = next_month(month)
    for month in months:
        end = min(next_month(month) - datetime.timedelta(days=1), last)
        rows, _ = api.days(max(month, FIRST_DAY), end)
        table = to_table(rows)
        write_month(root, month, table)
        estimated = sum(table.column("estimated_cost").to_pylist())
        print(f"Vercel {month:%Y-%m}: {table.num_rows} days, cost {sum(table.column('cost').to_pylist()):,.2f} USD"
              f" ({estimated:,.2f} estimated)", flush=True)
    return months


def write_empty_month(root: pathlib.Path, now: datetime.datetime) -> None:
    """An empty file when there is none, so the Vercel model (and the pages that use it) still builds."""
    if not any(root.glob("*.parquet")):
        write_month(root, month_start(now.date()), SCHEMA.empty_table())


def main() -> None:
    root = pathlib.Path(dlt.config["destination.filesystem.bucket_url"]) / "vercel_costs"
    now = datetime.datetime.now(datetime.timezone.utc)
    base_url = dlt.config.get("sources.v0_billing.base_url")
    api_key = dlt.secrets.get("sources.v0_billing.production_api_key")
    if not base_url or not api_key:
        print("No [sources.v0_billing] base_url or production_api_key: Vercel not loaded, empty file kept so the pages build")
        write_empty_month(root, now)
        return
    if (root / "_demo_data").exists():
        print(f"Removing demo data in {root} before loading real data", flush=True)
        shutil.rmtree(root)
    api = V0Billing(base_url, api_key, dlt.config.get("sources.v0_billing.account") or DEFAULT_ACCOUNT)
    months = load(root, api, now)
    print(f"Loaded {len(months)} Vercel month(s) into {root} with {api.requests} requests")


if __name__ == "__main__":
    main()
