"""dbt: one `run_results.json` becomes one run, and its tests become quality checks."""

from datetime import datetime, timedelta
from typing import Any

from reliability.adapters import RunRecord
from reliability.tracking import Check

# https://docs.getdbt.com/reference/artifacts/run-results-json
BROKEN = {"error", "runtime error", "partial success"}
TEST_PREFIXES = ("test.", "unit_test.")
HOOK_PREFIX = "operation."
BUILDING = {"build", "run", "retry", "snapshot"}  # compile, docs generate and others write the same file
BUILT = {"success", "no-op"}


def run_from_results(document: dict[str, Any], pipeline: str) -> RunRecord:
    metadata = document["metadata"]
    ended_at = datetime.fromisoformat(metadata["generated_at"])
    results = document["results"]
    # A failing test is a finding about the data. Only something that could not run is a failed run.
    broken = [result for result in results if result["status"] in BROKEN]
    models = [result for result in results if not result["unique_id"].startswith((*TEST_PREFIXES, HOOK_PREFIX))]
    return RunRecord(
        external_id=metadata["invocation_id"],
        pipeline=pipeline,
        started_at=ended_at - timedelta(seconds=document["elapsed_time"]),
        ended_at=ended_at,
        error_type="DbtNodeError" if broken else None,
        error_message="; ".join(f"{r['unique_id']}: {r['message']}" for r in broken)[:2000] or None,
        rows_written=sum(_rows(result) for result in models),
        checks=[_check(r) for r in results if r["unique_id"].startswith(TEST_PREFIXES) and r["status"] in _VERDICTS],
        # `dbt test` builds nothing, and `dbt build` skips the models behind a failed test. Neither is new data.
        proves_freshness=document.get("args", {}).get("which") in BUILDING
        and bool(models)
        and all(model["status"] in BUILT for model in models),
    )


_VERDICTS = {"pass", "warn", "fail"}  # a skipped or broken test has no verdict


def _check(result: dict[str, Any]) -> Check:
    # "warn" is what a failing test with severity warn reports, so the severity is known only for failures.
    severity = "warn" if result["status"] == "warn" else "error"
    return Check(result["unique_id"], severity, result["status"] == "pass")  # type: ignore[arg-type]


def _rows(result: dict[str, Any]) -> int:
    """-1 means that the warehouse did not say."""
    return max(0, int(result.get("adapter_response", {}).get("rows_affected") or 0))
