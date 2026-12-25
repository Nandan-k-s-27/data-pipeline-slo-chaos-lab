"""An alert without instructions is a question nobody asked for. Every alert links to a real section."""

import json
import re
from pathlib import Path

import pytest
import yaml

from reliability.notifier import slug

ROOT = Path(__file__).resolve().parents[2]
RULE_FILES = sorted((ROOT / "monitoring" / "prometheus").glob("*.rules.yml"))
ALERTS = [
    rule
    for file in RULE_FILES
    for group in yaml.safe_load(file.read_text(encoding="utf-8"))["groups"]
    for rule in group["rules"]
    if "alert" in rule
]


def headings(document: Path) -> set[str]:
    return {slug(text) for text in re.findall(r"^#+\s+(.+)$", document.read_text(encoding="utf-8"), re.MULTILINE)}


@pytest.mark.parametrize("alert", ALERTS, ids=lambda alert: alert["alert"])
def test_alert_links_to_an_existing_runbook_section(alert: dict[str, dict[str, str]]) -> None:
    path, _, anchor = alert["annotations"]["runbook"].partition("#")
    assert anchor in headings(ROOT / path)


@pytest.mark.parametrize("alert", ALERTS, ids=lambda alert: alert["alert"])
def test_alert_says_who_should_react(alert: dict[str, dict[str, str]]) -> None:
    assert alert["labels"]["severity"] in {"page", "ticket", "none"}


def test_dashboard_has_four_panels_and_uses_recorded_metrics_only() -> None:
    dashboard = json.loads((ROOT / "monitoring/grafana/dashboards/pipelines.json").read_text(encoding="utf-8"))
    assert len(dashboard["panels"]) == 4
    queries = [target["expr"] for panel in dashboard["panels"] for target in panel["targets"]]
    assert not [query for query in queries if re.search(r"\[\d+[smhd]\]", query)], (
        "a window here ignores the time scale"
    )
