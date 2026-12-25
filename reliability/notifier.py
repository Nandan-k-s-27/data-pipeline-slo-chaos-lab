"""Receives alerts from Alertmanager, keeps them in an inbox and passes them on to a chat.

It also serves the runbook, so the link in an alert opens the right section without any other service.

    GET  /                  inbox
    GET  /runbook           docs/runbook.md
    GET  /api/notifications the inbox as JSON
    POST /alerts            Alertmanager webhook
    POST /heartbeat         the alert that always fires; its absence is the alarm
"""

import json
import os
import re
import threading
import time
from collections.abc import Callable, Iterable
from datetime import UTC, datetime
from html import escape
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any, ClassVar

import httpx2
import structlog
from markdown_it import MarkdownIt

from reliability.tracking import configure_logging

log = structlog.get_logger("notifier")

RUNBOOK = Path(__file__).resolve().parent.parent / "docs" / "runbook.md"
MAX_BODY = 1_000_000
SHOWN = 200

PAGE = """<!doctype html><html lang="en"><meta charset="utf-8">
<meta name="viewport" content="width=device-width"><title>{title}</title>
<style>
:root {{ color-scheme: light dark }}
body {{ font: 16px/1.5 system-ui, sans-serif; max-width: 60rem; margin: 2rem auto; padding: 0 1rem }}
table {{ border-collapse: collapse; width: 100% }}
th, td {{ text-align: left; padding: .4rem .8rem .4rem 0; border-bottom: 1px solid #8884; vertical-align: top }}
pre {{ overflow-x: auto; padding: .8rem; background: #8882 }}
:target {{ outline: 2px solid #2a78d6; outline-offset: .3rem }}
</style>
{body}</html>"""


def slug(heading: str) -> str:
    """The anchor GitHub gives a heading, so the same link works here and there."""
    return re.sub(r"[^\w\- ]", "", heading.strip().lower()).replace(" ", "-")


def render_runbook(markdown: str) -> str:
    parser = MarkdownIt("commonmark").enable("table")
    tokens = parser.parse(markdown)
    for position, token in enumerate(tokens):
        if token.type == "heading_open":
            token.attrSet("id", slug(tokens[position + 1].content))
    return PAGE.format(title="Runbook", body=parser.renderer.render(tokens, parser.options, {}))


class Inbox:
    """Notifications, newest last, kept in a JSON lines file. Not in the database: that can be what broke."""

    def __init__(self, file: Path) -> None:
        self._file = file
        self._lock = threading.Lock()

    def add(self, entry: dict[str, Any]) -> None:
        with self._lock, self._file.open("a", encoding="utf-8") as handle:
            handle.write(json.dumps(entry) + "\n")

    def entries(self) -> list[dict[str, Any]]:
        with self._lock:
            if not self._file.exists():
                return []
            return [json.loads(line) for line in self._file.read_text(encoding="utf-8").splitlines()]


class Notifier:
    def __init__(self, inbox: Inbox, runbook_base_url: str, chat_url: str | None = None) -> None:
        self.inbox = inbox
        self._runbook_base_url = runbook_base_url.rstrip("/")
        self._chat_url = chat_url

    def receive(self, payload: dict[str, Any]) -> None:
        """Handle one Alertmanager webhook call."""
        for alert in payload.get("alerts", []):
            self.notify(alert.get("status", "firing"), alert.get("labels", {}), alert.get("annotations", {}))

    def notify(self, status: str, labels: dict[str, str], annotations: dict[str, str]) -> None:
        entry = {
            "received_at": datetime.now(UTC).isoformat(timespec="milliseconds"),
            "status": status,
            "labels": labels,
            "summary": annotations.get("summary", ""),
            "runbook_url": self.runbook_url(annotations.get("runbook", "")),
        }
        self.inbox.add(entry)
        log.info("notification", **entry)
        if self._chat_url:
            self._post_to_chat(entry)

    def runbook_url(self, reference: str) -> str:
        """docs/runbook.md#stale-dataset becomes a link that opens."""
        path, _, anchor = reference.partition("#")
        page = "runbook" if path.endswith("runbook.md") else path
        return f"{self._runbook_base_url}/{page}#{anchor}" if reference else ""

    def _post_to_chat(self, entry: dict[str, Any]) -> None:
        severity = entry["labels"].get("severity", "none").upper()
        head = "RESOLVED" if entry["status"] == "resolved" else severity
        text = f"[{head}] {entry['summary']}\nRunbook: {entry['runbook_url']}"
        try:
            httpx2.post(str(self._chat_url), json={"text": text}, timeout=5).raise_for_status()
        except httpx2.HTTPError as error:  # the inbox has it; a broken chat must not stop the next alert
            log.error("chat did not accept the notification", error=type(error).__name__)


class Heartbeat:
    """Raises the alarm when the always-firing alert stops arriving.

    Here it runs next to what it watches, which is enough to drill it. In production this job belongs
    outside, for example at a hosted dead man's switch, or it dies together with the rest.
    """

    LABELS: ClassVar = {"alertname": "HeartbeatLost", "severity": "page"}
    ANNOTATIONS: ClassVar = {
        "summary": "No heartbeat from the alerting system. Other alerts would not arrive either",
        "runbook": "docs/runbook.md#heartbeat-lost",
    }

    def __init__(self, notifier: Notifier, timeout: float, clock: Callable[[], float] = time.monotonic) -> None:
        self._notifier = notifier
        self._timeout = timeout
        self._clock = clock
        self._last = clock()  # a heartbeat that never starts is as bad as one that stops
        self._lost = False
        self._lock = threading.Lock()

    def beat(self, payload: dict[str, Any]) -> None:
        if payload.get("status") != "firing":  # Alertmanager saying "it resolved" means that it stopped
            return
        with self._lock:
            self._last = self._clock()
        self.check()

    def check(self) -> None:
        with self._lock:
            lost = self._clock() - self._last > self._timeout
            changed, self._lost = lost != self._lost, lost
        if changed:
            self._notifier.notify("firing" if lost else "resolved", self.LABELS, self.ANNOTATIONS)

    def watch(self) -> None:
        while True:
            self.check()
            time.sleep(1)


def inbox_page(entries: Iterable[dict[str, Any]]) -> str:
    rows = "".join(
        f"<tr><td>{escape(entry['received_at'])}</td><td>{escape(entry['status'])}</td>"
        f"<td>{escape(entry['labels'].get('severity', ''))}</td><td>{escape(entry['summary'])}</td>"
        f'<td><a href="{escape(entry["runbook_url"], quote=True)}">runbook</a></td></tr>'
        for entry in entries
    )
    head = "<tr><th>Received (UTC)</th><th>Status</th><th>Severity</th><th>Alert</th><th></th></tr>"
    return PAGE.format(title="Alert inbox", body=f"<h1>Alert inbox</h1><table>{head}{rows}</table>")


def handler_for(notifier: Notifier, heartbeat: Heartbeat) -> type[BaseHTTPRequestHandler]:
    class Handler(BaseHTTPRequestHandler):
        def do_GET(self) -> None:
            if self.path == "/":
                self._send(inbox_page(reversed(notifier.inbox.entries()[-SHOWN:])), "text/html")
            elif self.path == "/runbook":
                self._send(render_runbook(RUNBOOK.read_text(encoding="utf-8")), "text/html")
            elif self.path == "/api/notifications":
                self._send(json.dumps(notifier.inbox.entries()), "application/json")
            elif self.path == "/healthz":
                self._send("ok", "text/plain")
            else:
                self.send_error(HTTPStatus.NOT_FOUND)

        def do_POST(self) -> None:
            length = int(self.headers.get("Content-Length") or 0)
            if not 0 < length <= MAX_BODY:
                self.send_error(HTTPStatus.REQUEST_ENTITY_TOO_LARGE if length else HTTPStatus.LENGTH_REQUIRED)
                return
            try:
                payload = json.loads(self.rfile.read(length))
            except ValueError:
                self.send_error(HTTPStatus.BAD_REQUEST)
                return
            receivers = {"/alerts": notifier.receive, "/heartbeat": heartbeat.beat}
            if self.path not in receivers or not isinstance(payload, dict):
                self.send_error(HTTPStatus.NOT_FOUND)
                return
            receivers[self.path](payload)
            self._send("ok", "text/plain")

        def _send(self, text: str, content_type: str) -> None:
            body = text.encode()
            self.send_response(HTTPStatus.OK)
            self.send_header("Content-Type", f"{content_type}; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, format: str, *args: Any) -> None:
            """Requests are not worth a log line; notifications are, and they have their own."""

    return Handler


def main() -> None:
    configure_logging()
    notifier = Notifier(
        Inbox(Path(os.environ.get("NOTIFIER_INBOX", "/var/lib/notifier/inbox.jsonl"))),
        os.environ.get("RUNBOOK_BASE_URL", "http://localhost:18090"),
        os.environ.get("NOTIFY_WEBHOOK_URL") or None,
    )
    heartbeat = Heartbeat(notifier, float(os.environ.get("HEARTBEAT_TIMEOUT_SECONDS", "300")))
    threading.Thread(target=heartbeat.watch, daemon=True).start()
    address = ("0.0.0.0", int(os.environ.get("NOTIFIER_PORT", "8090")))  # noqa: S104 - inside a container
    server = ThreadingHTTPServer(address, handler_for(notifier, heartbeat))
    log.info("notifier started")
    server.serve_forever()


if __name__ == "__main__":
    main()
