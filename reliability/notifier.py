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
RETRY_AFTER = (1, 2)  # seconds between the attempts to reach the chat
CHAT_TIMEOUT = 5.0
CHAT_BUDGET = 6.0  # seconds in which attempts may start. Alertmanager waits 10 or more, then sends everything again
REPEAT_AFTER = 48  # timeouts, which makes 4 hours: the repeat_interval that Alertmanager uses for a page
CHECK_EVERY = 1.0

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
        with self._lock, self._file.open("ab+") as handle:
            if handle.tell():
                handle.seek(-1, os.SEEK_END)
                if handle.read(1) != b"\n":  # half a line, from a full disk or a killed container
                    handle.write(b"\n")
            handle.write(json.dumps(entry).encode() + b"\n")

    def entries(self) -> list[dict[str, Any]]:
        with self._lock:
            if not self._file.exists():
                return []
            lines = self._file.read_text(encoding="utf-8", errors="replace").splitlines()
        entries = []
        for line in lines:
            try:
                entries.append(json.loads(line))
            except ValueError:  # one unreadable entry must not hide the others
                log.warning("skipped an unreadable line in the inbox")
        return entries


class MalformedNotification(ValueError):
    """The sender made a mistake, and sending it again will not help."""


def _is_alert(alert: Any) -> bool:
    if not isinstance(alert, dict) or not isinstance(alert.get("status") or "", str):
        return False
    labels, annotations = alert.get("labels") or {}, alert.get("annotations") or {}
    if not isinstance(labels, dict) or not isinstance(annotations, dict):
        return False
    return all(isinstance(annotations.get(key) or "", str) for key in ("summary", "runbook"))


def _may_pass(error: Exception) -> bool:
    """Is it worth asking again? A wrong address stays wrong, and a message without an answer may have arrived."""
    if isinstance(error, httpx2.HTTPStatusError):
        return error.response.status_code == HTTPStatus.TOO_MANY_REQUESTS or error.response.is_server_error
    return isinstance(error, httpx2.TransportError) and not isinstance(error, httpx2.ReadTimeout)


def _chat_text(entry: dict[str, Any]) -> str:
    severity = str(entry["labels"].get("severity") or "none").upper()
    head = "RESOLVED" if entry["status"] == "resolved" else severity
    return f"[{head}] {entry['summary']}\nRunbook: {entry['runbook_url']}"


class Notifier:
    def __init__(self, inbox: Inbox, runbook_base_url: str, chat_url: str | None = None) -> None:
        self.inbox = inbox
        self._runbook_base_url = runbook_base_url.rstrip("/")
        self._chat_url = chat_url

    def receive(self, payload: dict[str, Any]) -> bool:
        """Handle one Alertmanager webhook call. False if an alert reached nobody and has to be sent again."""
        alerts = payload.get("alerts") or []
        if not isinstance(alerts, list) or not all(_is_alert(alert) for alert in alerts):
            raise MalformedNotification("not an Alertmanager notification")
        return self._deliver(
            [
                self._entry(alert.get("status") or "firing", alert.get("labels") or {}, alert.get("annotations") or {})
                for alert in alerts
            ]
        )

    def notify(self, status: str, labels: dict[str, str], annotations: dict[str, str]) -> bool:
        """Send one notification of our own. False if it reached nobody."""
        return self._deliver([self._entry(status, labels, annotations)])

    def _entry(self, status: str, labels: dict[str, str], annotations: dict[str, str]) -> dict[str, Any]:
        return {
            "received_at": datetime.now(UTC).isoformat(timespec="milliseconds"),
            "status": status,
            "labels": labels,
            "summary": annotations.get("summary") or "",
            "runbook_url": self.runbook_url(annotations.get("runbook") or ""),
        }

    def _deliver(self, entries: list[dict[str, Any]]) -> bool:
        """Try the inbox and the chat, each on its own. False if an entry was taken by neither."""
        kept = True
        for entry in entries:
            log.info("notification", **entry)
            try:
                self.inbox.add(entry)
            except OSError as error:  # a full disk is when the chat is needed most
                log.error("inbox did not accept the notification", error=str(error))
                kept = False
        told = self._post_to_chat(entries) if self._chat_url and entries else False
        return kept or told

    def runbook_url(self, reference: str) -> str:
        """docs/runbook.md#stale-dataset becomes a link that opens."""
        path, _, anchor = reference.partition("#")
        page = "runbook" if path.endswith("runbook.md") else path
        return f"{self._runbook_base_url}/{page}#{anchor}" if reference else ""

    def _post_to_chat(self, entries: list[dict[str, Any]]) -> bool:
        """One message for all entries, so that a slow chat gets the last of them as well."""
        text = "\n".join(_chat_text(entry) for entry in entries)
        text = text.encode(errors="replace").decode()  # JSON can hold characters that UTF-8 cannot
        deadline = time.monotonic() + CHAT_BUDGET
        for wait in (*RETRY_AFTER, None):
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                log.error("no time left to tell the chat")
                break
            try:
                answer = httpx2.post(str(self._chat_url), json={"text": text}, timeout=min(CHAT_TIMEOUT, remaining))
                answer.raise_for_status()
                return True
            except (httpx2.HTTPError, httpx2.InvalidURL) as error:  # must not stop the next alert
                log.error("chat did not accept the notification", error=type(error).__name__)
                if wait is None or not _may_pass(error):
                    break
            time.sleep(wait)
        return False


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
        self._reported: float | None = None  # when somebody was last told that it is lost
        self._lock = threading.Lock()  # for the time of the last beat, held for a moment only
        self._reporting = threading.Lock()  # so that two threads do not report the same change

    def beat(self, payload: dict[str, Any]) -> bool:
        if payload.get("status") == "firing":  # Alertmanager saying "it resolved" means that it stopped
            with self._lock:
                self._last = self._clock()
            self.check()
        return True

    def check(self) -> None:
        """Report a change, and repeat the alarm while it lasts. What reached nobody is tried again next time."""
        if not self._reporting.acquire(blocking=False):  # the next check comes in a second; a beat must not wait
            return
        try:
            with self._lock:
                now = self._clock()
                lost = now - self._last > self._timeout
            if lost and (self._reported is None or now - self._reported >= REPEAT_AFTER * self._timeout):
                if self._notifier.notify("firing", self.LABELS, self.ANNOTATIONS):
                    self._reported = now
            elif (
                not lost
                and self._reported is not None
                and self._notifier.notify("resolved", self.LABELS, self.ANNOTATIONS)
            ):
                self._reported = None
        finally:
            self._reporting.release()

    def watch(self) -> None:
        while True:
            try:
                self.check()
            except Exception:  # nobody would notice that this thread is gone, so nothing may end it
                log.exception("heartbeat check failed")
            time.sleep(CHECK_EVERY)


def inbox_page(entries: Iterable[dict[str, Any]]) -> str:
    rows = "".join(
        f"<tr><td>{escape(entry['received_at'])}</td><td>{escape(entry['status'])}</td>"
        f"<td>{escape(str(entry['labels'].get('severity') or ''))}</td><td>{escape(entry['summary'])}</td>"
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
            try:
                length = int(self.headers.get("Content-Length") or 0)
            except ValueError:
                self.send_error(HTTPStatus.BAD_REQUEST)
                return
            if not 0 < length <= MAX_BODY:
                self.send_error(HTTPStatus.REQUEST_ENTITY_TOO_LARGE if length else HTTPStatus.LENGTH_REQUIRED)
                return
            body = self.rfile.read(length)  # before any answer, or the sender may see a reset instead of it
            if self.headers.get("Origin"):  # sent by browsers only: a web page must not be able to forge an alert
                self.send_error(HTTPStatus.FORBIDDEN)
                return
            try:
                payload = json.loads(body)
            except (ValueError, RecursionError):
                self.send_error(HTTPStatus.BAD_REQUEST)
                return
            receivers = {"/alerts": notifier.receive, "/heartbeat": heartbeat.beat}
            if self.path not in receivers or not isinstance(payload, dict):
                self.send_error(HTTPStatus.NOT_FOUND)
                return
            try:
                reached = receivers[self.path](payload)
            except MalformedNotification:
                self.send_error(HTTPStatus.BAD_REQUEST)
                return
            except Exception:  # our mistake, not the sender's: a 4xx answer would make Alertmanager drop the alert
                log.exception("could not handle a notification")
                reached = False
            if not reached:  # Alertmanager tries again after a 5xx answer
                self.send_error(HTTPStatus.SERVICE_UNAVAILABLE)
                return
            self._send("ok", "text/plain")

        def _send(self, text: str, content_type: str) -> None:
            body = text.encode(errors="replace")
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
