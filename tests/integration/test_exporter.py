import time
from datetime import UTC, datetime, timedelta

import pytest
from prometheus_client import CollectorRegistry
from psycopg.conninfo import make_conninfo

from reliability.adapters import RunRecord, store
from reliability.exporter import OpsCollector
from reliability.tracking import Check, Connection, LoadResult, Run, run_pipeline

NOW = datetime(2026, 12, 23, 10, 0, tzinfo=UTC)


@pytest.fixture
def metrics(database: str) -> CollectorRegistry:
    """Scrapes with the rights of the exporter role."""
    registry = CollectorRegistry()
    registry.register(OpsCollector(make_conninfo(database, options="-c role=exporter"), usd_per_hour=0.5))
    return registry


def load(pipeline_dsn: str, *, passed: bool) -> None:
    result = LoadResult(NOW, 1, 1, checks=[Check("rejected_share", "error", passed)])
    run_pipeline("orders", pipeline_dsn, lambda run: result)


def test_metrics_follow_the_ops_tables(admin: Connection, pipeline_dsn: str, metrics: CollectorRegistry) -> None:
    load(pipeline_dsn, passed=False)
    load(pipeline_dsn, passed=True)
    with pytest.raises(ZeroDivisionError):
        run_pipeline("orders", pipeline_dsn, lambda run: 1 / 0)  # type: ignore[arg-type,return-value]

    check = {"pipeline": "orders", "check": "rejected_share", "severity": "error"}
    assert metrics.get_sample_value("ops_database_up") == 1
    assert (
        metrics.get_sample_value("dataset_loaded_through_timestamp_seconds", {"dataset": "orders"}) == NOW.timestamp()
    )
    assert metrics.get_sample_value("pipeline_runs_total", {"pipeline": "orders", "status": "success"}) == 2
    assert metrics.get_sample_value("pipeline_runs_total", {"pipeline": "orders", "status": "failed"}) == 1
    assert metrics.get_sample_value("quality_checks_total", {**check, "result": "failed"}) == 1
    assert metrics.get_sample_value("quality_check_failing", check) == 0  # the latest result counts


def failures(metrics: CollectorRegistry, error_type: str) -> float | None:
    return metrics.get_sample_value("pipeline_consecutive_failures", {"pipeline": "orders", "error_type": error_type})


def test_failures_in_a_row_are_counted_since_the_last_success(
    admin: Connection, pipeline_dsn: str, metrics: CollectorRegistry
) -> None:
    def fail(run: Run) -> LoadResult:
        raise KeyError("amount")

    for expected in (1, 2):
        with pytest.raises(KeyError):
            run_pipeline("orders", pipeline_dsn, fail)
        assert failures(metrics, "KeyError") == expected
    load(pipeline_dsn, passed=True)
    assert failures(metrics, "") == 0


def test_only_an_unfinished_run_has_an_age(admin: Connection, pipeline_dsn: str, metrics: CollectorRegistry) -> None:
    label = {"pipeline": "orders"}
    load(pipeline_dsn, passed=True)
    assert metrics.get_sample_value("pipeline_running_seconds", label) is None
    assert metrics.get_sample_value("pipeline_typical_duration_seconds", label) is not None
    admin.execute(
        "INSERT INTO ops.pipeline_run (run_id, pipeline, started_at, status) "
        "VALUES (gen_random_uuid(), 'orders', now() - interval '90 seconds', 'running')"
    )
    age = metrics.get_sample_value("pipeline_running_seconds", label)
    assert age == pytest.approx(90, abs=5)


def test_without_a_database_the_freshness_signal_disappears() -> None:
    registry = CollectorRegistry()
    registry.register(OpsCollector("host=127.0.0.1 port=9 dbname=nothing", usd_per_hour=0.5))
    assert registry.get_sample_value("ops_database_up") == 0
    assert registry.get_sample_value("dataset_loaded_through_timestamp_seconds", {"dataset": "orders"}) is None


def test_a_check_that_reports_another_severity_replaces_its_old_result(
    admin: Connection, metrics: CollectorRegistry
) -> None:
    """dbt says "warn" when a test with that severity fails, and does not mention the severity when it passes."""
    for hour, check in enumerate([Check("recent", "warn", False), Check("recent", "error", True)]):
        start = NOW + timedelta(hours=hour)
        store(admin, [RunRecord(str(hour), "sales", start, start, checks=[check])], freshness=False)
    label = {"pipeline": "sales", "check": "recent"}
    assert metrics.get_sample_value("quality_check_failing", {**label, "severity": "warn"}) is None
    assert metrics.get_sample_value("quality_check_failing", {**label, "severity": "error"}) == 0
    failed = {**label, "severity": "warn", "result": "failed"}
    assert metrics.get_sample_value("quality_checks_total", failed) == 1


def test_slow_queries_together_stay_within_the_scrape_timeout(
    admin: Connection, metrics: CollectorRegistry, monkeypatch: pytest.MonkeyPatch
) -> None:
    for query in ("FRESHNESS", "RUNS", "CHECKS"):  # each is quick enough, their sum is not
        monkeypatch.setattr(f"reliability.exporter.{query}", "SELECT 1 FROM pg_sleep(2) AS s WHERE s::text IS NULL")
    started = time.monotonic()
    assert metrics.get_sample_value("ops_database_up") == 0
    assert time.monotonic() - started < 5, "Prometheus gives up after 5 seconds, and then does not know why"
