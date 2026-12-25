"""Derive the drill configuration from the production configuration.

Waiting 69 minutes for one page is no way to run a drill, and hand-written "test" rules would only
prove that the test rules work. So the drill rules are the production rules with every duration
divided by twelve: windows, intervals, waits and targets. One drill minute is twelve production minutes.

    python -m reliability.timescale           write monitoring/drill
    python -m reliability.timescale --check   fail if monitoring/drill is out of date
"""

import argparse
import re
from pathlib import Path
from typing import Any

import yaml

SCALE = 12
MONITORING = Path(__file__).resolve().parent.parent / "monitoring"
SOURCES = (
    "prometheus/prometheus.yml",
    "prometheus/freshness.rules.yml",
    "prometheus/pipelines.rules.yml",
    "alertmanager/alertmanager.yml",
)

UNITS = {"s": 1, "m": 60, "h": 3600, "d": 86400}
DURATION_KEYS = {
    "scrape_interval", "evaluation_interval",  # not scrape_timeout: a slow scrape is slow at any scale
    "interval", "for", "keep_firing_for",
    "group_wait", "group_interval", "repeat_interval", "resolve_timeout",
}  # fmt: skip
WINDOW = re.compile(r"\[(\d+[smhd])\]")
TARGET = re.compile(r"^vector\((\d+)\)$")


def scale_duration(text: str, scale: int = SCALE) -> str:
    """1h becomes 5m. Never less than one second, the shortest wait these tools accept usefully."""
    seconds = max(1, round(int(text[:-1]) * UNITS[text[-1]] / scale))
    for unit in ("d", "h", "m"):
        if seconds % UNITS[unit] == 0:
            return f"{seconds // UNITS[unit]}{unit}"
    return f"{seconds}s"


def scale_expression(expression: str, record: str | None, scale: int = SCALE) -> str:
    if record == "dataset_freshness_target_seconds" and (target := TARGET.match(expression.strip())):
        return f"vector({int(target[1]) // scale})"
    return WINDOW.sub(lambda window: f"[{scale_duration(window[1], scale)}]", expression)


def scale_config(node: Any, scale: int = SCALE) -> Any:
    """Scale every duration in a parsed YAML document."""
    if isinstance(node, list):
        return [scale_config(item, scale) for item in node]
    if not isinstance(node, dict):
        return node
    result = {}
    for key, value in node.items():
        if key in DURATION_KEYS and isinstance(value, str):
            result[key] = scale_duration(value, scale)
        elif key == "expr":
            result[key] = scale_expression(value, node.get("record"), scale)
        else:
            result[key] = scale_config(value, scale)
    return result


def render(source: Path) -> str:
    header = (
        f"# GENERATED from monitoring/{source.parent.name}/{source.name}, every duration divided by {SCALE}.\n"
        "# Do not edit. Run: python -m reliability.timescale\n"
    )
    scaled = scale_config(yaml.safe_load(source.read_text(encoding="utf-8")))
    return header + yaml.safe_dump(scaled, sort_keys=False, width=1000, allow_unicode=True)


def main() -> None:
    parser = argparse.ArgumentParser(description="Derive the drill configuration.")
    parser.add_argument("--check", action="store_true", help="only report whether the files are up to date")
    options = parser.parse_args()

    outdated = []
    for name in SOURCES:
        target, expected = MONITORING / "drill" / name, render(MONITORING / name)
        if target.exists() and target.read_text(encoding="utf-8") == expected:
            continue
        outdated.append(name)
        if not options.check:
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_text(expected, encoding="utf-8", newline="\n")
    if options.check and outdated:
        raise SystemExit(f"Out of date: {', '.join(outdated)}. Run: python -m reliability.timescale")
    print("up to date" if not outdated else f"wrote {', '.join(outdated)}")


if __name__ == "__main__":
    main()
