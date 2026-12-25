import threading
from collections.abc import Iterator
from http.server import ThreadingHTTPServer
from pathlib import Path

import httpx2
import pytest

from reliability.notifier import Heartbeat, Inbox, Notifier, handler_for, render_runbook, slug

ALERT = {
    "status": "firing",
    "labels": {"alertname": "FreshnessBudgetFastBurn", "dataset": "orders", "severity": "page"},
    "annotations": {"summary": "<orders> is late", "runbook": "docs/runbook.md#stale-dataset"},
}


@pytest.fixture
def client(tmp_path: Path) -> Iterator[httpx2.Client]:
    notifier = Notifier(Inbox(tmp_path / "inbox.jsonl"), "http://runbooks.example/")
    server = ThreadingHTTPServer(("127.0.0.1", 0), handler_for(notifier, Heartbeat(notifier, timeout=60)))
    threading.Thread(target=server.serve_forever, daemon=True).start()
    with httpx2.Client(base_url=f"http://127.0.0.1:{server.server_port}") as http:
        yield http
    server.shutdown()


def test_an_alert_arrives_with_a_link_to_its_runbook_section(client: httpx2.Client) -> None:
    client.post("/alerts", json={"alerts": [ALERT]}).raise_for_status()
    [entry] = client.get("/api/notifications").json()
    assert entry["runbook_url"] == "http://runbooks.example/runbook#stale-dataset"
    assert entry["labels"]["dataset"] == "orders"


def test_the_inbox_page_escapes_what_it_shows(client: httpx2.Client) -> None:
    client.post("/alerts", json={"alerts": [ALERT]})
    page = client.get("/").text
    assert "&lt;orders&gt; is late" in page
    assert "<orders>" not in page


@pytest.mark.parametrize(
    ("path", "body", "status"),
    [("/alerts", b"not json", 400), ("/alerts", b"[]", 404), ("/elsewhere", b"{}", 404), ("/alerts", b"", 411)],
)
def test_bad_requests_are_refused(client: httpx2.Client, path: str, body: bytes, status: int) -> None:
    assert client.post(path, content=body).status_code == status


def test_a_broken_chat_does_not_lose_the_notification(tmp_path: Path) -> None:
    notifier = Notifier(Inbox(tmp_path / "inbox.jsonl"), "http://runbooks.example", "http://127.0.0.1:9/chat")
    notifier.receive({"alerts": [ALERT]})
    assert len(notifier.inbox.entries()) == 1


def test_headings_get_the_anchors_that_github_gives_them() -> None:
    assert slug("Stale dataset") == "stale-dataset"
    assert slug("A run that is stuck, or `running`") == "a-run-that-is-stuck-or-running"
    assert '<h2 id="stale-dataset">' in render_runbook("## Stale dataset")


class Clock:
    now = 0.0

    def __call__(self) -> float:
        return self.now


def test_a_missing_heartbeat_raises_one_alarm_and_its_return_closes_it(tmp_path: Path) -> None:
    clock = Clock()
    notifier = Notifier(Inbox(tmp_path / "inbox.jsonl"), "http://runbooks.example")
    heartbeat = Heartbeat(notifier, timeout=25, clock=clock)

    def statuses() -> list[str]:
        return [entry["status"] for entry in notifier.inbox.entries()]

    clock.now = 20
    heartbeat.beat({"status": "firing"})
    clock.now = 44
    heartbeat.check()
    assert statuses() == []
    heartbeat.beat({"status": "resolved"})  # not a sign of life
    clock.now = 46
    heartbeat.check()
    heartbeat.check()
    assert statuses() == ["firing"]
    heartbeat.beat({"status": "firing"})
    assert statuses() == ["firing", "resolved"]


def test_a_heartbeat_that_never_starts_is_noticed(tmp_path: Path) -> None:
    clock = Clock()
    notifier = Notifier(Inbox(tmp_path / "inbox.jsonl"), "http://runbooks.example")
    heartbeat = Heartbeat(notifier, timeout=25, clock=clock)
    clock.now = 26
    heartbeat.check()
    assert notifier.inbox.entries()[0]["labels"]["alertname"] == "HeartbeatLost"
