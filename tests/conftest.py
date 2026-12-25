from collections.abc import Iterator

import pytest
import structlog


@pytest.fixture(autouse=True)
def fresh_logging() -> Iterator[None]:
    """The code under test points the logger at the output of the current test, which is closed after it."""
    yield
    structlog.reset_defaults()
