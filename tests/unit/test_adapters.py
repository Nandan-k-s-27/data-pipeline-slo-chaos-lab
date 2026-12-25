import json
from datetime import UTC, datetime

import httpx2
import pytest

from reliability.adapters import RunRecord, adf, databricks, dbt
from reliability.tracking import Check


def dbt_results(*results: dict[str, object], command: str = "build") -> dict[str, object]:
    return {
        "args": {"which": command},
        "metadata": {"generated_at": "2026-12-23T10:01:00.000000Z", "invocation_id": "abc"},
        "elapsed_time": 60.0,
        "results": [{"message": None, "adapter_response": {}, **result} for result in results],
    }


def test_dbt_models_give_the_run_and_tests_give_the_checks() -> None:
    record = dbt.run_from_results(
        dbt_results(
            {"unique_id": "model.a", "status": "success", "adapter_response": {"rows_affected": 10}},
            {"unique_id": "model.b", "status": "success", "adapter_response": {"rows_affected": -1}},
            {"unique_id": "test.unique", "status": "pass"},
            {"unique_id": "test.recent", "status": "warn"},
            {"unique_id": "test.not_null", "status": "fail"},
            {"unique_id": "test.later", "status": "skipped"},
        ),
        "sales",
    )
    assert (record.status, record.rows_written) == ("success", 10)
    assert record.started_at == datetime(2026, 12, 23, 10, 0, tzinfo=UTC)
    assert record.checks == [
        Check("test.unique", "error", True),
        Check("test.recent", "warn", False),
        Check("test.not_null", "error", False),
    ]


def test_a_dbt_model_that_could_not_run_fails_the_run() -> None:
    results = dbt_results({"unique_id": "model.a", "status": "error", "message": "no such table"})
    record = dbt.run_from_results(results, "sales")
    assert (record.status, record.error_message) == ("failed", "model.a: no such table")


def databricks_row(**changes: object) -> dict[str, object]:
    return {
        "job_id": "1", "run_id": "9", "run_name": "nightly", "started_at": "2026-12-23T01:00:00.000Z",
        "last_seen_at": "2026-12-23T03:10:00.000Z", "result_state": "SUCCEEDED",
        "termination_code": "SUCCESS", **changes,
    }  # fmt: skip


@pytest.mark.parametrize(
    ("changes", "status", "error"),
    [
        ({}, "success", None),
        ({"result_state": None, "termination_code": None}, "running", None),
        ({"result_state": "FAILED", "termination_code": "DRIVER_ERROR"}, "failed", "DRIVER_ERROR"),
        ({"result_state": "TIMED_OUT", "termination_code": None}, "failed", "TIMED_OUT"),
    ],
)
def test_databricks_states(changes: dict[str, object], status: str, error: str | None) -> None:
    [record] = databricks.to_records([databricks_row(**changes)], {"1": "sales"})
    assert (record.status, record.error_type) == (status, error)


def test_databricks_ignores_other_jobs_and_runs_that_never_started() -> None:
    rows = [databricks_row(job_id="2"), databricks_row(result_state="SKIPPED")]
    assert databricks.to_records(rows, {"1": "sales"}) == []


def test_databricks_waits_for_the_statement_and_reads_every_chunk() -> None:
    result = {
        "statement_id": "s1",
        "status": {"state": "SUCCEEDED"},
        "manifest": {"schema": {"columns": [{"name": "job_id"}, {"name": "run_id"}]}},
        "result": {"data_array": [["1", "a"]], "next_chunk_internal_link": "/chunk/1"},
    }
    answers = {
        ("POST", "/api/2.0/sql/statements"): {**result, "status": {"state": "FAILED", "error": {"message": "denied"}}},
        ("GET", "/chunk/1"): {"data_array": [["1", "b"]]},
    }

    def answer(request: httpx2.Request) -> httpx2.Response:
        return httpx2.Response(200, json=answers[request.method, request.url.path])

    with httpx2.Client(transport=httpx2.MockTransport(answer), base_url="https://workspace") as client:
        with pytest.raises(RuntimeError, match="denied"):
            databricks.query(client, "w", "SELECT 1")
        answers["POST", "/api/2.0/sql/statements"] = result
        assert databricks.query(client, "w", "SELECT 1") == [
            {"job_id": "1", "run_id": "a"},
            {"job_id": "1", "run_id": "b"},
        ]


def test_people_without_admin_rights_use_the_other_view() -> None:
    assert "system.lakeflow_by_principal.job_run_timeline" in databricks.runs_query(7, own_runs_only=True)
    assert "system.lakeflow.job_run_timeline" in databricks.runs_query(7)


def test_adf_rows_become_records() -> None:
    columns = ["RunId", "PipelineName", "Start", "End", "Status", "ErrorCode", "ErrorMessage"]
    start, end = "2026-12-23T01:00:00Z", "2026-12-23T01:05:00Z"
    rows = [
        ["r1", "CopyOrders", start, end, "Succeeded", "", ""],
        ["r2", "CopyOrders", start, end, "Failed", "2200", "sink is full"],
        ["r3", "CopyOrders", start, None, "InProgress", "", ""],
        ["r4", "SomethingElse", start, end, "Succeeded", "", ""],
    ]

    def answer(request: httpx2.Request) -> httpx2.Response:
        assert request.url.path == "/v1/workspaces/w/query"
        assert "ADFPipelineRun" in json.loads(request.content)["query"]
        return httpx2.Response(200, json={"tables": [{"columns": [{"name": name} for name in columns], "rows": rows}]})

    with httpx2.Client(transport=httpx2.MockTransport(answer), base_url=adf.LOG_ANALYTICS) as client:
        records = adf.to_records(adf.query(client, "w", adf.runs_query(7)), {"CopyOrders": "orders"})
    assert [(r.status, r.error_type) for r in records] == [("success", None), ("failed", "2200"), ("running", None)]


def test_the_same_external_run_always_gets_the_same_id() -> None:
    start = datetime(2026, 12, 23, tzinfo=UTC)
    assert RunRecord("1", "sales", start).run_id == RunRecord("1", "sales", start, ended_at=start).run_id
    assert RunRecord("1", "sales", start).run_id != RunRecord("1", "orders", start).run_id


BUILT = {"unique_id": "model.a", "status": "success"}
HOOK = {"unique_id": "operation.sales.on-run-start-0", "status": "success"}


@pytest.mark.parametrize(
    ("results", "proves_it"),
    [
        ([BUILT, {"unique_id": "test.unique", "status": "fail"}], True),
        ([BUILT, {"unique_id": "model.b", "status": "skipped"}], False),  # a test before it failed
        ([{"unique_id": "test.unique", "status": "pass"}], False),  # `dbt test` builds nothing
        ([HOOK, {"unique_id": "test.unique", "status": "pass"}], False),
        ([HOOK, BUILT], True),
        ([], False),
    ],
)
def test_only_a_dbt_run_that_built_everything_proves_freshness(
    results: list[dict[str, object]], proves_it: bool
) -> None:
    record = dbt.run_from_results(dbt_results(*results), "sales")
    assert (record.status, record.proves_freshness) == ("success", proves_it)


def test_an_adf_run_without_an_end_does_not_stop_the_import() -> None:
    start, seen = "2026-12-23T01:00:00Z", "2026-12-23T01:05:00Z"
    row = {"RunId": "r1", "PipelineName": "p", "Start": start, "End": None, "Status": "Cancelled"}
    row |= {"ErrorCode": "", "ErrorMessage": "", "TimeGenerated": seen}
    [record] = adf.to_records([row], {"p": "orders"})
    assert (record.status, record.ended_at) == ("failed", datetime.fromisoformat(seen))
    assert "project RunId, TimeGenerated" in adf.runs_query(7)


@pytest.mark.parametrize(
    ("command", "proves_it"), [("run", True), ("retry", True), ("generate", False), ("show", False)]
)
def test_dbt_commands_that_only_look_at_models_prove_nothing(command: str, proves_it: bool) -> None:
    """They write a run_results.json too, with every model as "success"."""
    assert dbt.run_from_results(dbt_results(BUILT, command=command), "sales").proves_freshness is proves_it
