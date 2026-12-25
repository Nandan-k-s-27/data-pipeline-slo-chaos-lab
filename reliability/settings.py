"""Settings shared by the pipelines and the services. All of them come from environment variables."""

import os
from datetime import timedelta


def dsn() -> str:
    """Connection string of the lab database, with the role of the calling component."""
    return os.environ["LAB_DSN"]


def time_scale() -> float:
    """How many production minutes pass in one real minute. 1 in production, 12 in drills."""
    scale = float(os.environ.get("LAB_TIME_SCALE", "1"))
    if scale < 1:
        raise ValueError(f"LAB_TIME_SCALE must be at least 1, got {scale}")
    return scale


def scaled(production: timedelta) -> timedelta:
    """A production duration, shortened by the time scale."""
    return production / time_scale()
