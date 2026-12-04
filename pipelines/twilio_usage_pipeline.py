"""
Twilio cost from the Usage Records API into month files for the Rill dashboards.

    viz_rill/data/twilio_costs/YYYY-MM.parquet   cost per UTC day and usage category: date, category,
                                                 service, cost, usage, usage_unit

Usage Records categories overlap (`sms` holds `sms-outbound`, which holds `sms-outbound-longcode`, and
`totalprice` holds everything), so only `totalprice` and one set of categories that do not overlap
(CATEGORIES) are loaded. The twilio_costs model adds "Other" = totalprice minus those, so the services add up
to the total. Prices are in USD.

Each run downloads again the months of the last RECENT_DAYS days (Twilio still adds usage to recent days)
and every month since FIRST_DAY that has no file yet (on the first run: all of them). Today is loaded too,
so its row is partial until the next run.

Settings: [sources.twilio] account_sid, api_key_sid and api_key_secret in .dlt/secrets.toml (a key that can
read usage records is enough).
"""
import datetime
import os
import pathlib
import shutil
import time

import dlt
import pyarrow as pa
import requests

API = "https://api.twilio.com"
FIRST_DAY = datetime.date(2024, 12, 1)
RECENT_DAYS = 7
PAGE_SIZE = 1000
TOTAL = "totalprice"

# Usage category -> service shown on the pages. These do not overlap and, with "Other", add up to totalprice.
CATEGORIES = {
    "sms-outbound": "SMS outbound",
    "sms-inbound": "SMS inbound",
    "sms-messages-carrierfees": "SMS carrier fees",
    "mms": "MMS",
    "mms-messages-carrierfees": "MMS",
    "verify-voice-sms": "Verify fee",
    "phonenumbers": "Phone numbers",
    "calls": "Calls",
    "a2p-registration-fees": "A2P 10DLC registration",
    "failed-message-processing-fee": "Failed message fee",
}

SCHEMA = pa.schema([
    ("date", pa.date32()),
    ("category", pa.string()),
    ("service", pa.string()),
    ("cost", pa.float64()),
    ("usage", pa.float64()),
    ("usage_unit", pa.string()),
])


def month_start(day: datetime.date) -> datetime.date:
    return day.replace(day=1)


def next_month(month: datetime.date) -> datetime.date:
    return (month.replace(day=28) + datetime.timedelta(days=4)).replace(day=1)


def month_file(root: pathlib.Path, month: datetime.date) -> pathlib.Path:
    return root / f"{month:%Y-%m}.parquet"


class TwilioUsage:
    """Client for the daily Usage Records list. `session` is a requests.Session (or a fake)."""

    def __init__(self, account_sid, api_key_sid, api_key_secret, session=None, sleep=time.sleep):
        self.account_sid = account_sid
        self.session = session or requests.Session()
        self.session.auth = (api_key_sid, api_key_secret)
        self.sleep = sleep
        self.requests = 0

    def _get(self, url, params=None):
        """JSON body of one request; waits and repeats on 429."""
        while True:
            response = self.session.get(url, params=params, timeout=120)
            self.requests += 1
            if response.status_code == 429:
                self.sleep(int(response.headers.get("Retry-After", 30)))
                continue
            if response.status_code in (401, 403):
                raise RuntimeError(f"Twilio answered {response.status_code}: check [sources.twilio] api_key_sid and "
                                   "api_key_secret, and that the key can read usage records")
            if response.status_code != 200:
                raise RuntimeError(f"Twilio usage records: {response.status_code} {response.json()}")
            return response.json()

    def daily(self, category: str, start: datetime.date, end: datetime.date) -> list:
        """Daily usage records of one category from start to end (inclusive)."""
        url = f"{API}/2010-04-01/Accounts/{self.account_sid}/Usage/Records/Daily.json"
        params = {"Category": category, "StartDate": start.isoformat(), "EndDate": end.isoformat(),
                  "PageSize": PAGE_SIZE}
        records = []
        while url:
            body = self._get(url, params)
            records += body["usage_records"]
            url, params = (API + body["next_page_uri"]) if body.get("next_page_uri") else None, None
        return records


def month_table(api: TwilioUsage, start: datetime.date, end: datetime.date) -> pa.Table:
    rows = []
    for category in [TOTAL, *CATEGORIES]:
        for r in api.daily(category, start, end):
            rows.append({
                "date": datetime.date.fromisoformat(r["start_date"]),
                "category": category,
                "service": CATEGORIES.get(category),
                "cost": float(r["price"] or 0),
                "usage": float(r["usage"] or 0),
                "usage_unit": r.get("usage_unit"),
            })
    return pa.Table.from_pylist(rows, schema=SCHEMA)


def write_month(root: pathlib.Path, month: datetime.date, table: pa.Table) -> None:
    import pyarrow.parquet as pq

    root.mkdir(parents=True, exist_ok=True)
    target = month_file(root, month)
    tmp = target.with_name(f".{target.name}.tmp")
    pq.write_table(table, tmp, compression="zstd")
    os.replace(tmp, target)


def months_to_load(root: pathlib.Path, today: datetime.date) -> list:
    recent = month_start(today - datetime.timedelta(days=RECENT_DAYS - 1))
    months, month = [], month_start(FIRST_DAY)
    while month <= today:
        if month >= recent or not month_file(root, month).exists():
            months.append(month)
        month = next_month(month)
    return months


def load(root: pathlib.Path, api: TwilioUsage, today: datetime.date) -> list:
    """Download and rewrite the month files that need it. Returns the months written."""
    months = months_to_load(root, today)
    for month in months:
        table = month_table(api, month, min(next_month(month) - datetime.timedelta(days=1), today))
        write_month(root, month, table)
        total = sum(c for c, k in zip(table.column("cost").to_pylist(), table.column("category").to_pylist())
                    if k == TOTAL)
        print(f"Twilio {month:%Y-%m}: cost {total:,.2f} USD", flush=True)
    return months


def write_empty_month(root: pathlib.Path, today: datetime.date) -> None:
    """An empty file when there is none, so the Twilio model (and the pages that use it) still builds."""
    if not any(root.glob("*.parquet")):
        write_month(root, month_start(today), SCHEMA.empty_table())


def main() -> None:
    root = pathlib.Path(dlt.config["destination.filesystem.bucket_url"]) / "twilio_costs"
    today = datetime.datetime.now(datetime.timezone.utc).date()
    keys = [dlt.secrets.get(f"sources.twilio.{k}") for k in ("account_sid", "api_key_sid", "api_key_secret")]
    if not all(keys):
        print("No [sources.twilio] account_sid, api_key_sid or api_key_secret: Twilio not loaded, empty file kept "
              "so the pages build")
        write_empty_month(root, today)
        return
    if (root / "_demo_data").exists():
        print(f"Removing demo data in {root} before loading real data", flush=True)
        shutil.rmtree(root)
    api = TwilioUsage(*keys)
    months = load(root, api, today)
    print(f"Loaded {len(months)} Twilio month(s) into {root} with {api.requests} requests")


if __name__ == "__main__":
    main()
