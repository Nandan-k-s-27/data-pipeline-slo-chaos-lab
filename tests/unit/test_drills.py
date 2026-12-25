import json
from pathlib import Path

import httpx2
import pytest

from drills.__main__ import DRILLS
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
