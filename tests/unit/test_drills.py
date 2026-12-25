import json
from collections.abc import Iterator
from contextlib import contextmanager, nullcontext
from dataclasses import replace
from pathlib import Path
from typing import ClassVar

import httpx2
import psycopg
import pytest

from drills import runner
from drills.__main__ import DRILLS
from drills.reconcile import Reconciliation
from drills.report import insert, table
from drills.runner import append, first_firing, is_firing, seconds_until


def alertmanager(*firing: str) -> httpx2.Client:
    """An Alertmanager in which the named alerts are firing."""

    def answer(request: httpx2.Request) -> httpx2.Response:
        assert request.url.params["active"] == "true"
        filters = request.url.params.get_list("filter")
        return httpx2.Response(200, json=[{} for name in firing if f'alertname="{name}"' in filters])

    return httpx2.Client(transport=httpx2.MockTransport(answer), base_url="http://alertmanager")


def result(**changes: object) -> dict[str, object]:
    return {
        "drill": "kill-mid-load", "round": "before", "alert": "FreshnessBudgetFastBurn", "detected_after_s": 345.0,
        "recovered_after_s": 400.0, "rows_lost": 0, "rows_duplicated": 0, "limit_s": 600, "time_scale": 12, **changes,
    }  # fmt: skip


def test_time_is_measured_until_the_condition_holds() -> None:
    answers = iter([False, False, True])
    assert seconds_until(lambda: next(answers), started=0, limit=float("inf"), poll=0) is not None


def test_a_condition_that_never_holds_gives_none() -> None:
    assert seconds_until(lambda: False, started=0, limit=0) is None


def test_alerts_are_matched_on_all_labels() -> None:
    client = alertmanager("PipelineRunStuck")
    assert is_firing(client, {"alertname": "PipelineRunStuck", "pipeline": "orders"})
    assert not is_firing(client, {"alertname": "PipelineFailing"})


def test_the_first_expected_alert_wins() -> None:
    expected = ({"alertname": "PipelineRunStuck"}, {"alertname": "FreshnessBudgetFastBurn"})
    assert first_firing(alertmanager("FreshnessBudgetFastBurn"), expected) == "FreshnessBudgetFastBurn"
    assert first_firing(alertmanager(), expected) is None


def test_an_undetected_failure_is_stored_and_shown(tmp_path: Path) -> None:
    out = tmp_path / "results.jsonl"
    append(result(detected_after_s=None, alert=None), out)
    stored = json.loads(out.read_text())
    assert stored["detected_after_s"] is None
    assert "**never** (gave up after 600 s) | nobody" in table(DRILLS.values(), [stored])


def test_the_table_uses_the_latest_run_of_each_round() -> None:
    text = table(
        DRILLS.values(), [result(), result(detected_after_s=30.0), result(round="after", detected_after_s=9.0)]
    )
    assert "345 s" not in text
    assert "30 s (about 6 min in production)" in text
    assert text.count("Job killed halfway") == 2


def test_the_report_replaces_only_what_is_between_the_markers() -> None:
    document = "a\n<!-- drills:start -->\nold\n<!-- drills:end -->\nb\n"
    assert insert(document, "new") == "a\n<!-- drills:start -->\nnew\n<!-- drills:end -->\nb\n"
    with pytest.raises(ValueError, match="markers"):
        insert("no markers", "new")


def test_drill_numbers_are_unique() -> None:
    assert sorted(drill.number for drill in DRILLS.values()) == [1, 2, 3, 4, 5]


class FakeLab:
    """Remembers the compose commands. The one in `fails_on` breaks off, as Ctrl+C or a timeout would."""

    def __init__(self, fails_on: str) -> None:
        self.commands: list[str] = []
        self._fails_on = fails_on

    def compose(self, *arguments: str) -> str:
        self.commands.append(arguments[0])
        if arguments[0] == self._fails_on:
            raise KeyboardInterrupt
        return ""


@pytest.mark.parametrize("name", ["silent-source", "alerting-down"])
def test_a_drill_that_is_interrupted_while_it_breaks_something_still_repairs_it(
    name: str, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    monkeypatch.setattr(runner, "check_ready", lambda *_: None)
    lab = FakeLab(fails_on="stop")
    with pytest.raises(KeyboardInterrupt):
        runner.run_drill(lab, DRILLS[name], "test", 0, out=tmp_path / "results.jsonl")  # type: ignore[arg-type]
    assert lab.commands == ["stop", "start"]


def test_a_corrupt_file_whose_name_was_never_returned_is_sent_again(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    class Interrupted(FakeLab):
        sent: ClassVar[list[str]] = []

        def compose(self, *arguments: str) -> str:
            if "emit-truncated" in arguments:
                raise KeyboardInterrupt  # the file is there, its name got lost
            self.sent.append(arguments[-1])
            return ""

        def rows(self, *_: object) -> list[tuple[str]]:
            return [("orders_00000007.parquet",), ("orders_00000008.parquet",)]

    monkeypatch.setattr(runner, "check_ready", lambda *_: None)
    monkeypatch.setattr("drills.corrupt_file.SETTLE", 0)
    lab = Interrupted(fails_on="")
    with pytest.raises(KeyboardInterrupt):
        runner.run_drill(lab, DRILLS["corrupt-file"], "test", 0, out=tmp_path / "results.jsonl")  # type: ignore[arg-type]
    assert lab.sent == ["orders_00000007.parquet", "orders_00000008.parquet"]


class RestartingLab(FakeLab):
    """The database refuses connections. Prometheus works, so the freshness question may still get an answer."""

    def is_fresh(self, *_: object) -> bool:
        return True

    @contextmanager
    def database(self) -> Iterator[None]:
        raise psycopg.OperationalError("the database system is starting up")
        yield


def test_a_database_that_is_restarting_is_not_healthy_and_not_fatal() -> None:
    assert not runner.is_healthy(RestartingLab(fails_on=""), "orders")  # type: ignore[arg-type]


def test_a_database_error_during_the_recovery_does_not_lose_the_measurement(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    answers: list[bool | Exception] = [psycopg.OperationalError("starting up"), True]

    def healed(_: object) -> bool:
        answer = answers.pop(0)
        if isinstance(answer, Exception):
            raise answer
        return answer

    monkeypatch.setattr(runner, "check_ready", lambda *_: None)
    monkeypatch.setattr(runner, "is_healthy", lambda *_: True)
    monkeypatch.setattr(runner, "reconcile", lambda *_: Reconciliation(0, 0))
    monkeypatch.setattr(RestartingLab, "database", lambda _: nullcontext())
    drill = replace(DRILLS["silent-source"], detect=lambda *_: "Alert", evidence=lambda *_: {}, healed=healed)
    lab = RestartingLab(fails_on="")
    found = runner.run_drill(lab, drill, "test", 0, out=tmp_path / "results.jsonl")  # type: ignore[arg-type]
    assert found["recovered_after_s"] is not None
