"""
Made-up Vercel (v0) cost in viz_rill/data/vercel_costs (gitignored) for the demo: one row per day for the last
13 months up to the day before yesterday, in the files the real loader writes
(pipelines/vercel_v0_billing_pipeline.py), with one estimated stretch. No App Studio key needed. Refuses to
replace Vercel data loaded by `make run-vercel` unless FORCE=1.

    uv run python scripts/vercel_demo_data.py
"""
import datetime
import pathlib
import random
import shutil
import subprocess
import sys

import pyarrow as pa

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent.parent / "pipelines"))
import vercel_v0_billing_pipeline as vercel  # noqa: E402

ROOT = pathlib.Path("viz_rill/data/vercel_costs")


def main():
    subprocess.run(["sh", "scripts/check_no_real_data.sh", str(ROOT)], check=True)
    rng = random.Random(7)
    last = datetime.date.today() - datetime.timedelta(days=2)
    first = vercel.month_start(last.replace(year=last.year - 1))
    estimated_from, estimated_to = last - datetime.timedelta(days=120), last - datetime.timedelta(days=60)
    if ROOT.exists():
        shutil.rmtree(ROOT)
    month = first
    while month <= last:
        rows, day = [], month
        while day.month == month.month and day <= last:
            cost = round(300 * rng.uniform(0.4, 1.6), 2)
            estimated = estimated_from <= day <= estimated_to
            rows.append({"date": day, "provider": "Vercel", "service": "v0", "account": "appstudio-production",
                         "cost": cost, "estimated_cost": cost if estimated else 0.0, "estimated": estimated,
                         "status": "provisional" if (last - day).days < 2 else "final"})
            day += datetime.timedelta(days=1)
        vercel.write_month(ROOT, month, pa.Table.from_pylist(rows, schema=vercel.SCHEMA))
        month = vercel.next_month(month)
    (ROOT / "_demo_data").touch()
    print(f"Vercel demo data written to {ROOT}")


if __name__ == "__main__":
    main()
