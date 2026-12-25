"""Drill 5: Prometheus stops. No rule runs any more, so no rule can say so."""

from datetime import datetime

from drills.lab import Lab
from drills.runner import Drill


def inject(lab: Lab) -> str:
    lab.compose("stop", "--timeout", "5", "prometheus")
    return ""


def repair(lab: Lab, _: str) -> None:
    lab.compose("start", "prometheus")


def heartbeat_lost(lab: Lab, _: Drill, since: datetime) -> str | None:
    """Alertmanager cannot know, so ask the service that waits for the heartbeat."""
    response = lab.notifier.get("/api/notifications")
    response.raise_for_status()
    return next(
        (
            "HeartbeatLost"
            for entry in response.json()
            if entry["labels"].get("alertname") == "HeartbeatLost"
            and entry["status"] == "firing"
            and datetime.fromisoformat(entry["received_at"]) >= since
        ),
        None,
    )


DRILL = Drill(
    number=5,
    name="alerting-down",
    title="Alerting is down",
    dataset="payments",
    expected=(),
    inject=inject,
    repair=repair,
    detect=heartbeat_lost,
    limit=150,  # half a production hour
    what_changed="An always-firing alert, and a service that raises the alarm when it stops arriving",
)
