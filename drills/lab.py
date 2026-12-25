"""Everything a drill needs to touch the running lab from the outside."""

import os
import subprocess
import time
from collections.abc import Callable, Iterator, Mapping
from contextlib import contextmanager
from datetime import datetime
from pathlib import Path
from typing import Any, Self

import httpx2
import psycopg

from reliability.tracking import Connection

ROOT = Path(__file__).resolve().parent.parent


class Lab:
    """A running Compose stack with drill timing."""

    def __init__(self) -> None:
        password = os.environ.get("LAB_ADMIN_PASSWORD", "lab_admin")
        self._dsn = os.environ.get("LAB_ADMIN_DSN", f"postgresql://lab_admin:{password}@127.0.0.1:15432/lab")
        self.alertmanager = httpx2.Client(base_url="http://127.0.0.1:19093", timeout=5)
        self.prometheus = httpx2.Client(base_url="http://127.0.0.1:19090", timeout=5)
        self.notifier = httpx2.Client(base_url="http://127.0.0.1:18090", timeout=5)

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *_: object) -> None:
        for client in (self.alertmanager, self.prometheus, self.notifier):
            client.close()

    def compose(self, *arguments: str) -> str:
        """Run a docker compose command against the drill stack and return its output."""
        command = ["docker", "compose", "-f", "compose.yaml", "-f", "compose.drill.yaml", *arguments]
        done = subprocess.run(command, cwd=ROOT, capture_output=True, text=True, timeout=180, check=False)
        if done.returncode:
            raise RuntimeError(f"docker compose {' '.join(arguments)} failed: {done.stderr.strip()}")
        return done.stdout.strip()

    @contextmanager
    def database(self, *, autocommit: bool = True) -> Iterator[Connection]:
        """An administrator connection. A drill breaks things that the normal roles may not touch."""
        with psycopg.connect(self._dsn, autocommit=autocommit, connect_timeout=5) as conn:
            yield conn

    def rows(self, query: str, values: Mapping[str, Any] | None = None) -> list[tuple[Any, ...]]:
        with self.database() as conn:
            return conn.execute(query, values).fetchall()

    def query(self, expression: str) -> dict[str, float]:
        """An instant Prometheus query, as {dataset or pipeline: value}."""
        response = self.prometheus.get("/api/v1/query", params={"query": expression})
        response.raise_for_status()
        return {
            item["metric"].get("dataset") or item["metric"].get("pipeline", ""): float(item["value"][1])
            for item in response.json()["data"]["result"]
        }

    def is_fresh(self, dataset: str, since: datetime | None = None) -> bool:
        """The promise is kept right now and, with `since`, a run that started after it succeeded."""
        target = self.query(f'dataset_freshness_target_seconds{{dataset="{dataset}"}}').get(dataset)
        if target is None:
            return False
        found = self.rows(
            """
            SELECT 1
              FROM ops.dataset_freshness AS f
             WHERE f.dataset = %(dataset)s
               AND f.loaded_through > now() - make_interval(secs => %(target)s)
               AND (%(since)s::timestamptz IS NULL
                    OR (SELECT r.status = 'success' AND r.started_at > %(since)s
                          FROM ops.pipeline_run AS r
                         WHERE r.pipeline = %(dataset)s AND r.ended_at IS NOT NULL
                         ORDER BY r.started_at DESC LIMIT 1))
            """,
            {"dataset": dataset, "target": target, "since": since},
        )
        return bool(found)


def wait_until(condition: Callable[[], bool], limit: float, what: str, poll: float = 1) -> None:
    """Wait for a step of the drill itself, and give up loudly."""
    deadline = time.monotonic() + limit
    while not condition():
        if time.monotonic() > deadline:
            raise TimeoutError(f"Gave up after {limit:.0f}s waiting until {what}")
        time.sleep(poll)
