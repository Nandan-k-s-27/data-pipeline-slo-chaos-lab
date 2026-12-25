import pytest
import yaml

from reliability.timescale import MONITORING, SOURCES, render, scale_config, scale_duration, scale_expression


@pytest.mark.parametrize(
    ("production", "drill"),
    [("1h", "5m"), ("5m", "25s"), ("30m", "150s"), ("6h", "30m"), ("3d", "6h"), ("30d", "60h"), ("5s", "1s")],
)
def test_durations_are_divided_by_twelve(production: str, drill: str) -> None:
    assert scale_duration(production) == drill


def test_only_targets_have_their_vector_scaled() -> None:
    assert scale_expression("vector(3600)", "dataset_freshness_target_seconds") == "vector(300)"
    assert scale_expression("vector(1)", None) == "vector(1)"


def test_windows_change_and_thresholds_do_not() -> None:
    assert scale_expression("avg_over_time(x[1h]) > 14.4 * 0.01", None) == "avg_over_time(x[5m]) > 14.4 * 0.01"


def test_scrape_timeout_is_left_alone() -> None:
    assert scale_config({"scrape_interval": "1m", "scrape_timeout": "5s"}) == {
        "scrape_interval": "5s",
        "scrape_timeout": "5s",
    }


@pytest.mark.parametrize("name", SOURCES)
def test_the_committed_drill_config_is_up_to_date(name: str) -> None:
    assert (MONITORING / "drill" / name).read_text(encoding="utf-8") == render(MONITORING / name)


def test_drill_rules_are_the_same_rules() -> None:
    def names(folder: str) -> list[str]:
        text = (MONITORING / folder / "freshness.rules.yml").read_text(encoding="utf-8")
        return [
            rule.get("alert") or rule["record"] for group in yaml.safe_load(text)["groups"] for rule in group["rules"]
        ]

    assert names("prometheus") == names("drill/prometheus")
