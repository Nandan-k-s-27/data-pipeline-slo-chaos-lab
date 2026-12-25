"""Azure Data Factory: pipeline runs from the Log Analytics table `ADFPipelineRun`."""

from collections.abc import Iterable
from datetime import datetime
from typing import Any

import httpx2

from reliability.adapters import RunRecord

LOG_ANALYTICS = "https://api.loganalytics.azure.com"

# The table gets a row for every change of status, so the newest row of each run is its current state.
RUNS_KQL = """
ADFPipelineRun
| where TimeGenerated > ago({days}d)
| summarize arg_max(TimeGenerated, PipelineName, Start, End, Status, ErrorCode, ErrorMessage) by RunId
| project RunId, TimeGenerated, PipelineName, Start, End, Status, ErrorCode, ErrorMessage
"""

SUCCEEDED = "Succeeded"
UNFINISHED = {"Queued", "InProgress", "Canceling"}


def runs_query(days: int) -> str:
    return RUNS_KQL.format(days=int(days))


def to_records(rows: Iterable[dict[str, Any]], pipelines: dict[str, str]) -> list[RunRecord]:
    """`pipelines` maps a Data Factory pipeline name to the name it gets here. Others are ignored."""
    records = []
    for row in rows:
        if row["PipelineName"] not in pipelines or not row["Start"]:
            continue
        finished = row["Status"] not in UNFINISHED
        failed = finished and row["Status"] != SUCCEEDED
        # A run that ended without saying when, ended at the latest when this was logged.
        end = row["End"] or row.get("TimeGenerated") or row["Start"]
        records.append(
            RunRecord(
                external_id=row["RunId"],
                pipeline=pipelines[row["PipelineName"]],
                started_at=datetime.fromisoformat(row["Start"]),
                ended_at=datetime.fromisoformat(end) if finished else None,
                error_type=(row["ErrorCode"] or row["Status"]) if failed else None,
                error_message=row["ErrorMessage"] or None if failed else None,
            )
        )
    return records


def query(client: httpx2.Client, workspace_id: str, kql: str) -> list[dict[str, Any]]:
    """Run a query. `client` carries the Log Analytics URL and a Microsoft Entra token."""
    answer = client.post(f"/v1/workspaces/{workspace_id}/query", json={"query": kql})
    answer.raise_for_status()
    table = answer.json()["tables"][0]
    names = [column["name"] for column in table["columns"]]
    return [dict(zip(names, values, strict=True)) for values in table["rows"]]
