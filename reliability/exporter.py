"""Turn the ops tables into Prometheus metrics.

Every scrape asks the database again and nothing is cached. If the database is down, the metrics
disappear, and FreshnessMetricMissing fires. An old value that still looks healthy would be worse.
"""

import os
import signal
import threading
from collections.abc import Iterable, Iterator
from datetime import datetime
from typing import Any

import psycopg
import structlog
from prometheus_client import CollectorRegistry, start_http_server
from prometheus_client.core import CounterMetricFamily, GaugeMetricFamily, Metric
from prometheus_client.registry import Collector

from reliability.settings import dsn, time_scale
from reliability.tracking import Connection, configure_logging

log = structlog.get_logger("exporter")

FRESHNESS = "SELECT dataset, extract(epoch FROM loaded_through)::float8 FROM ops.dataset_freshness"

RUNS = """
SELECT pipeline,
       count(*) FILTER (WHERE status = 'success'),
       count(*) FILTER (WHERE status = 'failed'),
       coalesce(sum(extract(epoch FROM ended_at - started_at))
                -- Nobody knows when a killed run really ended, so its time is not counted as work.
                FILTER (WHERE error_type IS DISTINCT FROM 'Abandoned'), 0)::float8,
       -- NULL while nothing is running, and then there is no sample.
       extract(epoch FROM now() - min(started_at) FILTER (WHERE status = 'running'))::float8
  FROM ops.pipeline_run
 GROUP BY pipeline
"""

TYPICAL_DURATION = """
SELECT p.pipeline, percentile_cont(0.5) WITHIN GROUP (ORDER BY extract(epoch FROM r.ended_at - r.started_at))
  FROM (SELECT DISTINCT pipeline FROM ops.pipeline_run) AS p
 CROSS JOIN LATERAL (SELECT started_at, ended_at FROM ops.pipeline_run
                      WHERE pipeline = p.pipeline AND status = 'success'
                      ORDER BY started_at DESC LIMIT 50) AS r
 GROUP BY p.pipeline
"""

FAILURES_IN_A_ROW = """
SELECT p.pipeline, count(f.run_id),
       coalesce((array_agg(f.error_type ORDER BY f.started_at DESC) FILTER (WHERE f.run_id IS NOT NULL))[1], '')
  FROM (SELECT pipeline, max(started_at) FILTER (WHERE status = 'success') AS last_success
          FROM ops.pipeline_run GROUP BY pipeline) AS p
  LEFT JOIN ops.pipeline_run AS f
    ON f.pipeline = p.pipeline AND f.status = 'failed'
   AND f.started_at > coalesce(p.last_success, '-infinity')
 GROUP BY p.pipeline
"""

# One pass without sorting, because this table grows with every run. The latest result is picked in Python.
CHECKS = """
SELECT r.pipeline, q.check_name, q.severity, q.passed, count(*), max(r.started_at)
  FROM ops.quality_result AS q
  JOIN ops.pipeline_run AS r USING (run_id)
 GROUP BY r.pipeline, q.check_name, q.severity, q.passed
"""


class OpsCollector(Collector):
    """Reads the ops schema on every scrape."""

    def __init__(self, database: str, usd_per_hour: float) -> None:
        self._database = database
        self._usd_per_hour = usd_per_hour

    def describe(self) -> Iterable[Metric]:
        return []  # registering must not need a database

    def collect(self) -> Iterator[Metric]:
        up = GaugeMetricFamily("ops_database_up", "1 if the last scrape could read the ops tables")
        try:
            # Together, connect_timeout and transaction_timeout stay below the scrape timeout of 5 seconds.
            # One transaction for all queries, because a limit for each of them would allow their sum.
            with psycopg.connect(
                self._database,
                connect_timeout=2,
                options="-c transaction_timeout=2500",
                application_name="exporter",
            ) as conn:
                metrics = [*self._freshness(conn), *self._runs(conn), *self._failures(conn), *self._checks(conn)]
        except psycopg.Error as error:
            log.error("could not read the ops tables", error=str(error))
            up.add_metric([], 0)
            yield up
            return
        up.add_metric([], 1)
        yield up
        yield from metrics
        yield GaugeMetricFamily("lab_time_scale", "Production minutes per real minute", value=time_scale())
        yield GaugeMetricFamily("compute_rate_usd_per_hour", "Rate used to model cost", value=self._usd_per_hour)

    @staticmethod
    def _freshness(conn: Connection) -> list[Metric]:
        loaded = GaugeMetricFamily(
            "dataset_loaded_through_timestamp_seconds",
            "The source was read completely up to this moment",
            labels=["dataset"],
        )
        for dataset, timestamp in conn.execute(FRESHNESS):
            loaded.add_metric([dataset], timestamp)
        return [loaded]

    @staticmethod
    def _runs(conn: Connection) -> list[Metric]:
        runs = CounterMetricFamily("pipeline_runs", "Finished runs", labels=["pipeline", "status"])
        compute = CounterMetricFamily(
            "pipeline_compute_seconds",
            "Time spent in finished runs, failed ones included",
            labels=["pipeline"],
        )
        running = GaugeMetricFamily("pipeline_running_seconds", "Age of the oldest unfinished run", labels=["pipeline"])
        typical = GaugeMetricFamily(
            "pipeline_typical_duration_seconds", "Median of the last 50 successful runs", labels=["pipeline"]
        )
        for pipeline, succeeded, failed, seconds, oldest_running in conn.execute(RUNS):
            runs.add_metric([pipeline, "success"], succeeded)
            runs.add_metric([pipeline, "failed"], failed)
            compute.add_metric([pipeline], seconds)
            if oldest_running is not None:
                running.add_metric([pipeline], oldest_running)
        for pipeline, seconds in conn.execute(TYPICAL_DURATION):
            typical.add_metric([pipeline], float(seconds))
        return [runs, compute, running, typical]

    @staticmethod
    def _failures(conn: Connection) -> list[Metric]:
        failures = GaugeMetricFamily(
            "pipeline_consecutive_failures",
            "Failed runs since the last success, with the type of the latest error",
            labels=["pipeline", "error_type"],
        )
        for pipeline, count, error_type in conn.execute(FAILURES_IN_A_ROW):
            failures.add_metric([pipeline, error_type], count)
        return [failures]

    @staticmethod
    def _checks(conn: Connection) -> list[Metric]:
        labels = ["pipeline", "check", "severity"]
        results = CounterMetricFamily("quality_checks", "Check results", labels=[*labels, "result"])
        failing = GaugeMetricFamily("quality_check_failing", "1 if the latest result is a failure", labels=labels)
        counts: dict[tuple[str, str, str], dict[bool, int]] = {}
        latest: dict[tuple[str, str], tuple[datetime, str, bool]] = {}
        for pipeline, check, severity, passed, count, last in conn.execute(CHECKS):
            counts.setdefault((pipeline, check, severity), {})[passed] = count
            newest = latest.get((pipeline, check))
            if newest is None or last > newest[0]:
                latest[pipeline, check] = (last, severity, passed)
        for key, by_result in counts.items():
            results.add_metric([*key, "passed"], by_result.get(True, 0))
            results.add_metric([*key, "failed"], by_result.get(False, 0))
        # One sample for each check, with the severity it had last. An importer can report another one than before,
        # and a failure under the old severity would never be replaced by a success.
        for (pipeline, check), (_, severity, passed) in latest.items():
            failing.add_metric([pipeline, check, severity], 0 if passed else 1)
        return [results, failing]


def main() -> None:
    configure_logging()
    registry = CollectorRegistry()
    registry.register(OpsCollector(dsn(), float(os.environ.get("COMPUTE_RATE_USD_PER_HOUR", "0.35"))))
    start_http_server(int(os.environ.get("EXPORTER_PORT", "9200")), registry=registry)
    log.info("exporter started")

    stop = threading.Event()

    def on_signal(*_: Any) -> None:
        stop.set()

    signal.signal(signal.SIGTERM, on_signal)
    signal.signal(signal.SIGINT, on_signal)
    stop.wait()


if __name__ == "__main__":
    main()
