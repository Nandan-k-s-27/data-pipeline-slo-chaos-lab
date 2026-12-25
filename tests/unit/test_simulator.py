import io
from datetime import UTC, datetime, timedelta

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from pipelines.simulator import MAX_CATCH_UP, ORDERS_PER_FILE, next_times, order_file

NOW = datetime(2026, 12, 23, 10, 0, tzinfo=UTC)
MINUTE = timedelta(minutes=1)


def test_a_file_can_be_rebuilt_exactly() -> None:
    assert order_file(7, NOW) == order_file(7, NOW)


def test_batches_follow_each_other_without_gap_or_overlap() -> None:
    def ids(batch: int) -> list[int]:
        return pq.read_table(io.BytesIO(order_file(batch, NOW)))["order_id"].to_pylist()

    assert ids(1) + ids(2) == list(range(1, 2 * ORDERS_PER_FILE + 1))


def test_half_a_file_is_not_readable() -> None:
    content = order_file(1, NOW)
    with pytest.raises(pa.ArrowInvalid):
        pq.read_table(io.BytesIO(content[: len(content) // 2]))


def test_a_new_source_starts_now() -> None:
    assert next_times(None, MINUTE, NOW) == [NOW]


def test_a_source_that_was_down_delivers_what_it_missed() -> None:
    assert next_times(NOW - 3 * MINUTE, MINUTE, NOW) == [NOW - 2 * MINUTE, NOW - MINUTE, NOW]


def test_nothing_is_due_yet() -> None:
    assert next_times(NOW - timedelta(seconds=59), MINUTE, NOW) == []


def test_a_long_stop_does_not_create_weeks_of_history() -> None:
    assert next_times(NOW - timedelta(days=30), MINUTE, NOW)[0] == NOW - MAX_CATCH_UP
