"""Databricks: job runs from the `system.lakeflow` tables, read through the SQL Statement API."""

import time
from collections.abc import Iterable
from datetime import UTC, datetime
from typing import Any

import httpx2

from reliability.adapters import RunRecord

# A run longer than an hour is stored as several rows, and only the last one has a result. The rows of a
# run therefore have to be combined; reading them one by one would show a run that never ends.
RUNS_SQL = """
SELECT job_id, run_id, max(run_name) AS run_name,
       min(period_start_time) AS started_at,
       max(period_end_time)   AS last_seen_at,
       max(result_state)      AS result_state,
       max(termination_code)  AS termination_code
  FROM {schema}.job_run_timeline
 WHERE period_start_time >= current_timestamp() - INTERVAL {days} DAYS
 GROUP BY workspace_id, job_id, run_id
"""

# List prices, not the bill. Always sum: corrections are rows with a negative quantity.
COST_SQL = """
SELECT u.usage_metadata.job_id AS job_id, sum(u.usage_quantity * p.pricing.default) AS list_cost_usd
  FROM system.billing.usage AS u
  JOIN system.billing.list_prices AS p
    ON p.cloud = u.cloud AND p.sku_name = u.sku_name
   AND u.usage_start_time >= p.price_start_time
   AND (p.price_end_time IS NULL OR u.usage_start_time < p.price_end_time)
 WHERE u.usage_metadata.job_id IS NOT NULL
   AND u.usage_date >= current_date() - INTERVAL {days} DAYS
 GROUP BY u.usage_metadata.job_id
"""

ADMIN_SCHEMA = "system.lakeflow"
OWN_RUNS_SCHEMA = "system.lakeflow_by_principal"  # what somebody who is not an account admin can read

SUCCEEDED = "SUCCEEDED"
NOT_A_RUN = {"SKIPPED"}  # it never started, so it neither succeeded nor failed


def runs_query(days: int, *, own_runs_only: bool = False) -> str:
    return RUNS_SQL.format(schema=OWN_RUNS_SCHEMA if own_runs_only else ADMIN_SCHEMA, days=int(days))


def cost_query(days: int) -> str:
    return COST_SQL.format(days=int(days))


def to_records(rows: Iterable[dict[str, Any]], pipelines: dict[str, str]) -> list[RunRecord]:
    """`pipelines` maps a job id to the name it gets here. Other jobs are ignored."""
    records = []
    for row in rows:
        state = row["result_state"]
        if row["job_id"] not in pipelines or state in NOT_A_RUN:
            continue
        failed = state is not None and state != SUCCEEDED
        records.append(
            RunRecord(
                external_id=row["run_id"],
                pipeline=pipelines[row["job_id"]],
                started_at=_timestamp(row["started_at"]),
                ended_at=_timestamp(row["last_seen_at"]) if state else None,
                error_type=(row["termination_code"] or state) if failed else None,
                error_message=f"{row['run_name']}: {state}" if failed else None,
            )
        )
    return records


def _timestamp(text: str) -> datetime:
    """The API returns UTC, with or without a zone."""
    moment = datetime.fromisoformat(text)
    return moment if moment.tzinfo else moment.replace(tzinfo=UTC)


def query(client: httpx2.Client, warehouse_id: str, statement: str, timeout: float = 300) -> list[dict[str, Any]]:
    """Run a statement and return its rows. `client` carries the workspace URL and the token."""
    answer = client.post(
        "/api/2.0/sql/statements",
        json={"warehouse_id": warehouse_id, "statement": statement, "wait_timeout": "30s"},
    )
    deadline = time.monotonic() + timeout
    while True:
        answer.raise_for_status()
        body = answer.json()
        state = body["status"]["state"]
        if state == "SUCCEEDED":
            break
        if state not in {"PENDING", "RUNNING"}:
            raise RuntimeError(f"Databricks statement {state}: {body['status'].get('error', {}).get('message')}")
        if time.monotonic() > deadline:
            raise TimeoutError("Databricks statement did not finish in time")
        time.sleep(2)
        answer = client.get(f"/api/2.0/sql/statements/{body['statement_id']}")

    names = [column["name"] for column in body["manifest"]["schema"]["columns"]]
    rows, chunk = [], body["result"]
    while True:
        rows += [dict(zip(names, values, strict=True)) for values in chunk.get("data_array") or []]
        if not (following := chunk.get("next_chunk_internal_link")):
            return rows
        chunk = client.get(following).raise_for_status().json()
