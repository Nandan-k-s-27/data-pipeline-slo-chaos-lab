import errno
import http.client
import json
import threading
import time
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
    [
        ("/alerts", b"not json", 400),
        ("/alerts", b"[]", 404),
        ("/elsewhere", b"{}", 404),
        ("/alerts", b"", 411),
        ("/alerts", b'{"alerts": 1}', 400),
        ("/alerts", b'{"alerts": ["late"]}', 400),
        ("/alerts", b'{"alerts": [{"labels": "late"}]}', 400),
        ("/alerts", b'{"alerts": [{"status": 1}]}', 400),
        ("/alerts", b'{"alerts": [{"annotations": {"summary": 1}}]}', 400),
        ("/alerts", b'{"alerts": [{"annotations": {"runbook": 1}}]}', 400),
        ("/alerts", b"[" * 100_000, 400),
    ],
)
def test_bad_requests_are_refused(client: httpx2.Client, path: str, body: bytes, status: int) -> None:
    assert client.post(path, content=body).status_code == status


def test_a_broken_chat_does_not_lose_the_notification(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("reliability.notifier.RETRY_AFTER", ())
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


def test_a_length_that_is_not_a_number_is_refused(client: httpx2.Client) -> None:
    connection = http.client.HTTPConnection("127.0.0.1", client.base_url.port or 0, timeout=5)
    connection.request("POST", "/alerts", headers={"Content-Length": "abc"})
    assert connection.getresponse().status == 400
    connection.close()


def test_a_web_page_cannot_forge_an_alert(client: httpx2.Client) -> None:
    answer = client.post("/alerts", json={"alerts": [ALERT]}, headers={"Origin": "https://elsewhere.example"})
    assert answer.status_code == 403
    assert client.get("/api/notifications").json() == []


def test_missing_labels_do_not_break_the_inbox_page(client: httpx2.Client) -> None:
    client.post("/alerts", json={"alerts": [{"labels": {"severity": None}, "annotations": None}]}).raise_for_status()
    assert client.get("/").status_code == 200


def test_half_a_line_costs_one_entry_and_not_the_inbox(tmp_path: Path) -> None:
    inbox = Inbox(tmp_path / "inbox.jsonl")
    inbox.add({"number": 1})
    inbox.add({"number": 2})
    file = tmp_path / "inbox.jsonl"
    file.write_bytes(file.read_bytes()[:-5])  # the disk was full, or the container was killed
    inbox.add({"number": 3})
    assert [entry["number"] for entry in inbox.entries()] == [1, 3]


class FullDisk(Inbox):
    full = True

    def add(self, entry: dict[str, object]) -> None:
        if self.full:
            raise OSError(errno.ENOSPC, "No space left on device")
        super().add(entry)


class Chat:
    """A chat that gives the prepared answers, and then accepts everything."""

    def __init__(self, monkeypatch: pytest.MonkeyPatch, *answers: int | Exception) -> None:
        self.received: list[str] = []
        self._answers = list(answers)
        monkeypatch.setattr("reliability.notifier.httpx2.post", self._post)
        monkeypatch.setattr("reliability.notifier.RETRY_AFTER", (0, 0))

    def _post(self, url: str, json: dict[str, str], timeout: float) -> httpx2.Response:
        answer = self._answers.pop(0) if self._answers else 200
        if isinstance(answer, Exception):
            raise answer
        if answer == 200:
            self.received.append(json["text"])
        return httpx2.Response(answer, request=httpx2.Request("POST", url))


CHAT = "https://chat.example/hook"


def test_a_full_disk_does_not_keep_an_alert_from_the_chat(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    chat = Chat(monkeypatch)
    assert Notifier(FullDisk(tmp_path / "inbox"), "http://runbooks.example", CHAT).receive({"alerts": [ALERT]})
    assert len(chat.received) == 1


def test_an_alert_that_reached_nobody_is_not_confirmed(tmp_path: Path) -> None:
    """Alertmanager sends it again when it does not get a 2xx answer."""
    notifier = Notifier(FullDisk(tmp_path / "inbox"), "http://runbooks.example")
    server = ThreadingHTTPServer(("127.0.0.1", 0), handler_for(notifier, Heartbeat(notifier, timeout=60)))
    threading.Thread(target=server.serve_forever, daemon=True).start()
    answer = httpx2.post(f"http://127.0.0.1:{server.server_port}/alerts", json={"alerts": [ALERT]})
    server.shutdown()
    assert answer.status_code == 503


@pytest.mark.parametrize(
    ("answers", "received"),
    [
        ((503,), 1),
        ((429, httpx2.ConnectError("refused")), 1),
        ((503, 503, 503), 0),
        ((httpx2.ReadTimeout("slow"),), 0),  # it may have arrived, and a second attempt would show it twice
        ((404,), 0),  # a wrong address stays wrong, so the second attempt would only cost time
        ((httpx2.InvalidURL("bad port"),), 0),
    ],
    ids=str,
)
def test_a_chat_that_stumbles_is_asked_again(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, answers: tuple[int | Exception, ...], received: int
) -> None:
    chat = Chat(monkeypatch, *answers)
    notifier = Notifier(Inbox(tmp_path / "inbox.jsonl"), "http://runbooks.example", CHAT)
    assert notifier.receive({"alerts": [ALERT]}), "the inbox has it"
    assert len(chat.received) == received


def test_a_lost_heartbeat_is_reported_as_soon_as_somebody_can_be_reached(tmp_path: Path) -> None:
    clock = Clock()
    inbox = FullDisk(tmp_path / "inbox.jsonl")
    heartbeat = Heartbeat(Notifier(inbox, "http://runbooks.example"), timeout=25, clock=clock)
    clock.now = 26
    heartbeat.check()
    inbox.full = False
    heartbeat.check()
    heartbeat.check()
    assert [entry["status"] for entry in inbox.entries()] == ["firing"]


def test_a_heartbeat_that_stays_lost_is_repeated_like_any_other_page(tmp_path: Path) -> None:
    clock = Clock()
    inbox = Inbox(tmp_path / "inbox.jsonl")
    heartbeat = Heartbeat(Notifier(inbox, "http://runbooks.example"), timeout=300, clock=clock)
    for minute in range(9 * 60):
        clock.now = minute * 60
        heartbeat.check()
    assert len(inbox.entries()) == 3  # after 6 minutes, and then every 4 hours


def test_nothing_ends_the_watch(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    heartbeat = Heartbeat(Notifier(Inbox(tmp_path / "inbox.jsonl"), "http://runbooks.example"), timeout=60)
    checks = []

    def check() -> None:
        checks.append(1)
        raise RuntimeError("unexpected")

    monkeypatch.setattr(heartbeat, "check", check)
    monkeypatch.setattr("reliability.notifier.CHECK_EVERY", 0.01)
    threading.Thread(target=heartbeat.watch, daemon=True).start()
    deadline = time.monotonic() + 5
    while len(checks) < 3 and time.monotonic() < deadline:
        time.sleep(0.01)
    assert len(checks) >= 3


def test_a_character_that_cannot_be_encoded_does_not_break_the_page_or_the_chat(
    client: httpx2.Client, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    broken = b'{"alerts": [{"annotations": {"summary": "\\ud800"}}]}'
    assert client.post("/alerts", content=broken).status_code == 200
    assert client.get("/").status_code == 200
    chat = Chat(monkeypatch)
    Notifier(Inbox(tmp_path / "other.jsonl"), "http://runbooks.example", CHAT).receive(json.loads(broken))
    chat.received[0].encode()


def test_a_chat_that_hangs_does_not_hold_up_a_group_of_alerts(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Alertmanager gives up on a slow answer and sends the whole group again."""
    attempts = []

    def hangs(url: str, json: dict[str, str], timeout: float) -> httpx2.Response:
        attempts.append(timeout)
        time.sleep(0.1)
        raise httpx2.ConnectTimeout("no answer")

    monkeypatch.setattr("reliability.notifier.httpx2.post", hangs)
    monkeypatch.setattr("reliability.notifier.RETRY_AFTER", (0, 0))
    monkeypatch.setattr("reliability.notifier.CHAT_BUDGET", 0.25)
    notifier = Notifier(Inbox(tmp_path / "inbox.jsonl"), "http://runbooks.example", CHAT)
    assert notifier.receive({"alerts": [ALERT] * 20})
    assert len(notifier.inbox.entries()) == 20
    assert len(attempts) <= 3
    assert max(attempts) <= 0.25


def test_a_heartbeat_does_not_wait_for_a_notification(tmp_path: Path) -> None:
    notifying, finish = threading.Event(), threading.Event()

    class Slow(Inbox):
        def add(self, entry: dict[str, object]) -> None:
            notifying.set()
            finish.wait(10)

    clock = Clock()
    heartbeat = Heartbeat(Notifier(Slow(tmp_path / "inbox"), "http://runbooks.example"), timeout=25, clock=clock)
    clock.now = 26
    threading.Thread(target=heartbeat.check, daemon=True).start()
    assert notifying.wait(5)
    beat = threading.Thread(target=heartbeat.beat, args=({"status": "firing"},), daemon=True)
    beat.start()
    beat.join(2)
    waited = beat.is_alive()
    finish.set()
    assert not waited


def test_the_end_of_an_alarm_is_also_reported_until_it_reached_somebody(tmp_path: Path) -> None:
    clock = Clock()
    inbox = FullDisk(tmp_path / "inbox.jsonl")
    inbox.full = False
    heartbeat = Heartbeat(Notifier(inbox, "http://runbooks.example"), timeout=25, clock=clock)
    clock.now = 26
    heartbeat.check()
    inbox.full = True
    heartbeat.beat({"status": "firing"})
    inbox.full = False
    heartbeat.check()
    assert [entry["status"] for entry in inbox.entries()] == ["firing", "resolved"]


def test_a_group_of_alerts_is_one_message_that_names_them_all(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """With one message for each, a slow chat would not get the last ones before Alertmanager gives up."""
    chat = Chat(monkeypatch)
    alerts = [{**ALERT, "annotations": {"summary": f"test {number} failed"}} for number in range(10)]
    notifier = Notifier(Inbox(tmp_path / "inbox.jsonl"), "http://runbooks.example", CHAT)
    assert notifier.receive({"alerts": [*alerts, {**ALERT, "status": "resolved"}]})
    [message] = chat.received
    assert all(f"[PAGE] test {number} failed" in message for number in range(10))
    assert "[RESOLVED] <orders> is late" in message
    assert len(notifier.inbox.entries()) == 11


def test_a_mistake_of_ours_makes_alertmanager_send_the_alert_again(
    client: httpx2.Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    """After a 400 it would drop the alert."""

    def fails(*_: object) -> None:
        raise ValueError("unexpected")

    monkeypatch.setattr(Inbox, "add", fails)
    assert client.post("/alerts", json={"alerts": [ALERT]}).status_code == 503
