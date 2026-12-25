"""Build the results table from the JSON lines, so that nobody can polish it by hand."""

import json
from collections.abc import Iterable, Sequence
from pathlib import Path
from typing import Any

from drills.runner import RESULTS, Drill

README = Path(__file__).resolve().parent.parent / "README.md"
START, END = "<!-- drills:start -->", "<!-- drills:end -->"
ROUNDS = ("before", "audit", "after")  # "audit" ran after the changes, but without waiting for clean history


def table(drills: Iterable[Drill], results: Sequence[dict[str, Any]]) -> str:
    lines = [
        "| Drill | Round | Detected after | By | Recovered after | Rows lost | Duplicates | What changed afterwards |",
        "|---|---|---|---|---|---|---|---|",
    ]
    for drill in drills:
        for round_name in ROUNDS:
            latest = [r for r in results if r["drill"] == drill.name and r["round"] == round_name][-1:]
            for result in latest:
                lines.append(
                    f"| {drill.number}. {drill.title} | {round_name} "
                    f"| {_detected(result)} | {_alert(result)} | {_seconds(result['recovered_after_s'])} "
                    f"| {result['rows_lost']} | {result['rows_duplicated']} "
                    f"| {drill.what_changed if round_name == 'before' else ''} |"
                )
    return "\n".join(lines)


def _seconds(value: float | None) -> str:
    return "never" if value is None else f"{value:.0f} s"


def _detected(result: dict[str, Any]) -> str:
    if result["detected_after_s"] is None:
        return f"**never** (gave up after {result['limit_s']:.0f} s)"
    minutes = result["detected_after_s"] * result["time_scale"] / 60
    return f"{result['detected_after_s']:.0f} s (about {minutes:.0f} min in production)"


def _alert(result: dict[str, Any]) -> str:
    return f"`{result['alert']}`" if result["alert"] else "nobody"


def insert(document: str, content: str) -> str:
    """Replace what is between the markers."""
    head, _, rest = document.partition(START)
    _, _, tail = rest.partition(END)
    if not rest or END not in document:
        raise ValueError(f"The document needs the markers {START} and {END}")
    return f"{head}{START}\n{content}\n{END}{tail}"


def main(drills: Iterable[Drill]) -> None:
    results = [json.loads(line) for line in RESULTS.read_text(encoding="utf-8").splitlines()]
    updated = insert(README.read_text(encoding="utf-8"), table(drills, results))
    README.write_text(updated, encoding="utf-8", newline="\n")
    print(f"wrote {README.name}")
