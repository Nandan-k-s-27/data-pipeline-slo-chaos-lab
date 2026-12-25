"""Run one drill and record how long detection and recovery took."""

import json
import time
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import httpx2
import psycopg

from drills.lab import Lab
from drills.reconcile import reconcile
from reliability.timescale import SCALE

RESULTS = Path(__file__).resolve().parent / "results" / "drills.jsonl"


def alerts_from_alertmanager(lab: Lab, drill: "Drill", since: datetime) -> str | None:
    """The name of the first expected alert that is firing."""
    return first_firing(lab.alertmanager, drill.expected)


@dataclass(frozen=True)
class Drill:
    """One way to break the lab, and how to know that it noticed and that it healed.

    `inject` returns a handle, for example a file name, that `repair` and `evidence` get back. If `inject` was
    interrupted, `repair` gets an empty one and has to cope with a fault that is there, half there or not there.
    """

    number: int
    name: str
    title: str
    dataset: str
    expected: tuple[Mapping[str, str], ...]  # alert labels; the first alert to fire counts as detection
    inject: Callable[[Lab], str]
    repair: Callable[[Lab, str], None]
    what_changed: str  # what the first round led to, for the results table
    limit: float = 600  # seconds after which a failure counts as undetected
    detect: Callable[[Lab, "Drill", datetime], str | None] = alerts_from_alertmanager
    healed: Callable[[Lab], bool] = lambda lab: True  # on top of fresh and complete data
    evidence: Callable[[Lab, str], dict[str, Any]] = field(default=lambda lab, handle: {})  # before the repair


def seconds_until(condition: Callable[[], bool], started: float, limit: float, poll: float = 1) -> float | None:
    """Seconds since `started` when the condition first held. None if it never did within the limit."""
    while (elapsed := time.monotonic() - started) < limit:
        if condition():
            return round(elapsed, 1)
        time.sleep(poll)
    return None


def is_firing(alertmanager: httpx2.Client, labels: Mapping[str, str]) -> bool:
    response = alertmanager.get(
        "/api/v2/alerts",
        params={"active": "true", "filter": [f'{name}="{value}"' for name, value in labels.items()]},
    )
    response.raise_for_status()
    return bool(response.json())


def first_firing(alertmanager: httpx2.Client, expected: tuple[Mapping[str, str], ...]) -> str | None:
    return next((labels["alertname"] for labels in expected if is_firing(alertmanager, labels)), None)


def is_healthy(lab: Lab, dataset: str, since: datetime | None = None) -> bool:
    """Fresh again, and complete. A dashboard that turned green is not proof that nothing is missing."""
    try:
        if not lab.is_fresh(dataset, since):
            return False
        with lab.database() as conn:
            return reconcile(conn, dataset).clean
    # Prometheus itself can be what is down, and it answers 503 while it starts. So can the database.
    except (httpx2.HTTPError, psycopg.OperationalError):
        return False


def is_ready(lab: Lab) -> bool:
    """After a start: every dataset with a target is fresh, and enough runs exist to know what is usual."""
    try:
        targets = lab.query("dataset_freshness_target_seconds")
        typical = lab.query("pipeline_typical_duration_seconds")
        return bool(targets) and targets.keys() <= typical.keys() and all(lab.is_fresh(name) for name in targets)
    except (httpx2.HTTPError, psycopg.OperationalError):  # still starting
        return False


def check_ready(lab: Lab, drill: Drill, min_history: float) -> None:
    """Refuse to start from a state in which the timings would mean nothing."""
    scale = max(lab.query("lab_time_scale").values(), default=0)
    if scale <= 1:
        raise RuntimeError("Start the lab with compose.drill.yaml. Drills are not for production timing.")
    if (alert := first_firing(lab.alertmanager, drill.expected)) or not is_healthy(lab, drill.dataset):
        raise RuntimeError(f"Start from a healthy system, otherwise the timings mean nothing. Firing: {alert}")
    selector = f'dataset:stale:bool{{dataset="{drill.dataset}"}}'
    # A window that is mostly empty fires after a few bad samples, so a new installation looks quicker
    # than it is. An earlier outage that is still inside the window has the same effect.
    history = lab.query(f"count_over_time({selector}[30m]) * 5").get(drill.dataset, 0)
    stale = lab.query(f"sum_over_time({selector}[30m])").get(drill.dataset, 0)
    if min_history and (history < min_history or stale):
        raise RuntimeError(
            f"{drill.dataset}: {history:.0f}s of history with {stale:.0f} stale samples, "
            f"need {min_history:.0f}s without any. Wait, or use --min-history 0."
        )


def run_drill(
    lab: Lab, drill: Drill, round_name: str, min_history: float, limit: float | None = None, out: Path = RESULTS
) -> dict[str, Any]:
    limit = limit or drill.limit
    check_ready(lab, drill, min_history)
    print(f"{datetime.now(UTC):%H:%M:%S} injecting: {drill.title}", flush=True)
    handle = ""
    injected_at, started = datetime.now(UTC), time.monotonic()
    alert: str | None = None

    def detected() -> bool:
        nonlocal alert
        try:
            alert = drill.detect(lab, drill, injected_at)
        except httpx2.HTTPError:  # no answer is not an alert; keep asking
            return False
        return alert is not None

    try:
        handle = drill.inject(lab)
        # The clock starts when the fault is in place, not while the drill waits for the right moment.
        injected_at, started = datetime.now(UTC), time.monotonic()
        print(f"{injected_at:%H:%M:%S} broken, waiting for an alert", flush=True)
        detected_after = seconds_until(detected, started, limit)
        print(f"  detected after {detected_after}s by {alert}", flush=True)
        evidence = drill.evidence(lab, handle)
    finally:  # also after Ctrl+C, even halfway through the injection: a drill must not leave the lab broken
        repair_started, repair_after = datetime.now(UTC), round(time.monotonic() - started, 1)
        drill.repair(lab, handle)

    def recovered() -> bool:
        try:
            return is_healthy(lab, drill.dataset, repair_started) and drill.healed(lab)
        except psycopg.OperationalError:  # the database is restarting, which is no reason to lose the measurement
            return False

    recovered_after = seconds_until(
        recovered,
        started,
        limit=repair_after + 900,
    )
    print(f"  recovered after {recovered_after}s", flush=True)

    with lab.database() as conn:
        final = reconcile(conn, drill.dataset)
    result = {
        "drill": drill.name,
        "round": round_name,
        "dataset": drill.dataset,
        "alert": alert,
        "injected_at": injected_at.isoformat(timespec="seconds"),
        "detected_after_s": detected_after,
        "repair_started_after_s": repair_after,
        "recovered_after_s": recovered_after,
        "rows_lost": final.lost,
        "rows_duplicated": final.duplicated,
        "limit_s": limit,
        "time_scale": SCALE,
        "evidence": evidence,
    }
    append(result, out)
    return result


def append(result: dict[str, Any], out: Path) -> None:
    """Undetected failures are stored too, as null. They are the most useful result a drill can give."""
    out.parent.mkdir(parents=True, exist_ok=True)
    with out.open("a", encoding="utf-8", newline="\n") as log:
        log.write(json.dumps(result) + "\n")
