"""
Made-up Twilio cost in viz_rill/data/twilio_costs (gitignored) for the demo: one row per day and usage category
for the last 13 months up to today, in the files the real loader writes (pipelines/twilio_usage_pipeline.py).
No Twilio key needed. Refuses to replace Twilio data loaded by `make run-twilio` unless FORCE=1.

    uv run python scripts/twilio_demo_data.py
"""
import datetime
import pathlib
import random
import shutil
import subprocess
import sys

import pyarrow as pa

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent.parent / "pipelines"))
import twilio_usage_pipeline as twilio  # noqa: E402

ROOT = pathlib.Path("viz_rill/data/twilio_costs")
# Typical cost per day and unit of each category
DAILY = {"sms-outbound": (65, "segments"), "sms-inbound": (14, "segments"), "verify-voice-sms": (10, "verifications"),
         "phonenumbers": (1.4, "numbers"), "a2p-registration-fees": (0.3, "month"),
         "sms-messages-carrierfees": (0.05, "segments")}


def main():
    subprocess.run(["sh", "scripts/check_no_real_data.sh", str(ROOT)], check=True)
    rng = random.Random(11)
    last = datetime.date.today()
    first = twilio.month_start(last.replace(year=last.year - 1))
    if ROOT.exists():
        shutil.rmtree(ROOT)
    month = first
    while month <= last:
        rows, day = [], month
        while day.month == month.month and day <= last:
            total = 0.0
            for category in twilio.CATEGORIES:
                base, unit = DAILY.get(category, (0, "segments"))
                cost = round(base * rng.uniform(0.7, 1.3), 2)
                total += cost
                rows.append({"date": day, "category": category, "service": twilio.CATEGORIES[category], "cost": cost,
                             "usage": round(cost * 100), "usage_unit": unit})
            rows.append({"date": day, "category": twilio.TOTAL, "service": None, "cost": round(total + 0.15, 2),
                         "usage": round(total + 0.15, 2), "usage_unit": "usd"})
            day += datetime.timedelta(days=1)
        twilio.write_month(ROOT, month, pa.Table.from_pylist(rows, schema=twilio.SCHEMA))
        month = twilio.next_month(month)
    (ROOT / "_demo_data").touch()
    print(f"Twilio demo data written to {ROOT}")


if __name__ == "__main__":
    main()
