"""Import runs from another platform into the ops tables.

    python -m reliability.adapters dbt target/run_results.json --pipeline sales
    python -m reliability.adapters databricks --job 123=sales --days 7
    python -m reliability.adapters adf --job CopyOrders=orders --days 7

Connections come from the environment: LAB_DSN, and
    databricks   DATABRICKS_HOST, DATABRICKS_TOKEN, DATABRICKS_WAREHOUSE_ID
    adf          LOG_ANALYTICS_WORKSPACE_ID, AZURE_TOKEN
                 (az account get-access-token --resource https://api.loganalytics.io)
"""

import argparse
import json
import os
from pathlib import Path

import httpx2
import psycopg

from reliability.adapters import RunRecord, adf, databricks, dbt, store
from reliability.settings import dsn


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    platforms = parser.add_subparsers(dest="platform", required=True)
    for name in ("databricks", "adf"):
        platform = platforms.add_parser(name)
        platform.add_argument("--job", action="append", required=True, metavar="THEIRS=OURS")
        platform.add_argument("--days", type=int, default=7)
    platforms.choices["databricks"].add_argument(
        "--own-runs-only", action="store_true", help="use the view that does not need an account admin"
    )
    platform = platforms.add_parser("dbt")
    platform.add_argument("file", type=Path)
    platform.add_argument("--pipeline", required=True)
    parser.add_argument("--no-freshness", action="store_true", help="import the runs but do not touch freshness")
    options = parser.parse_args()

    records = _read(options)
    with psycopg.connect(dsn(), autocommit=True) as conn:
        count = store(conn, records, freshness=not options.no_freshness)
    print(f"stored {count} runs")


def _read(options: argparse.Namespace) -> list[RunRecord]:
    if options.platform == "dbt":
        return [dbt.run_from_results(json.loads(options.file.read_text(encoding="utf-8")), options.pipeline)]
    jobs = dict(job.split("=", 1) for job in options.job)
    if options.platform == "databricks":
        with _client(os.environ["DATABRICKS_HOST"], os.environ["DATABRICKS_TOKEN"]) as client:
            statement = databricks.runs_query(options.days, own_runs_only=options.own_runs_only)
            rows = databricks.query(client, os.environ["DATABRICKS_WAREHOUSE_ID"], statement)
        return databricks.to_records(rows, jobs)
    with _client(adf.LOG_ANALYTICS, os.environ["AZURE_TOKEN"]) as client:
        rows = adf.query(client, os.environ["LOG_ANALYTICS_WORKSPACE_ID"], adf.runs_query(options.days))
    return adf.to_records(rows, jobs)


def _client(url: str, token: str) -> httpx2.Client:
    return httpx2.Client(base_url=url, headers={"Authorization": f"Bearer {token}"}, timeout=60)


if __name__ == "__main__":
    main()
