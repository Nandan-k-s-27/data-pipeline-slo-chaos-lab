from datetime import UTC, datetime, timedelta
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from drills.reconcile import Reconciliation, reconcile
from pipelines.customers.load import SnapshotFromTheFuture, SnapshotMissing, SnapshotTooSmall
from pipelines.customers.load import load as load_customers
from pipelines.orders.load import load as load_orders
from pipelines.payments.load import load as load_payments
from pipelines.simulator import CUSTOMERS, ORDERS_PER_FILE, emit_order_batch, emit_payments, emit_snapshot, redeliver
from reliability.tracking import Connection, LoadResult, Run, run_pipeline

QUARANTINED = "no_quarantined_files"
NOW = datetime(2026, 12, 23, 10, 0, tzinfo=UTC)
CLEAN = Reconciliation(lost=0, duplicated=0)


def test_orders_are_loaded_once_and_the_file_is_archived(admin: Connection, pipeline_dsn: str, landing: Path) -> None:
    name = emit_order_batch(admin, NOW)
    result = run_pipeline("orders", pipeline_dsn, load_orders)
    assert result.rows_read == ORDERS_PER_FILE
    assert (landing / "orders" / "archive" / name).exists()
    assert reconcile(admin, "orders") == CLEAN


def test_loading_the_same_file_again_changes_nothing(admin: Connection, pipeline_dsn: str, landing: Path) -> None:
    name = emit_order_batch(admin, NOW)
    run_pipeline("orders", pipeline_dsn, load_orders)
    before = admin.execute("SELECT * FROM data.daily_sales").fetchall()
    redeliver(admin, name)
    run_pipeline("orders", pipeline_dsn, load_orders)
    assert admin.execute("SELECT * FROM data.daily_sales").fetchall() == before
    assert reconcile(admin, "orders") == CLEAN


def test_bad_rows_are_kept_apart_and_good_ones_loaded(admin: Connection, pipeline_dsn: str, landing: Path) -> None:
    for _ in range(10):  # one row in a hundred is invalid
        emit_order_batch(admin, NOW)
    result = run_pipeline("orders", pipeline_dsn, load_orders)
    assert result.rows_rejected > 0
    assert admin.execute("SELECT count(*) FROM ops.rejected_row").fetchone() == (result.rows_rejected,)
    assert reconcile(admin, "orders") == CLEAN


def test_reconciliation_finds_a_missing_order_and_a_double_count(
    admin: Connection, pipeline_dsn: str, landing: Path
) -> None:
    emit_order_batch(admin, NOW)
    run_pipeline("orders", pipeline_dsn, load_orders)
    admin.execute("DELETE FROM data.orders WHERE order_id = (SELECT min(order_id) FROM data.orders)")
    assert reconcile(admin, "orders") == Reconciliation(lost=1, duplicated=1)


def test_payments_catch_up_after_missed_runs(admin: Connection, pipeline_dsn: str) -> None:
    emit_payments(admin, [NOW])
    run_pipeline("payments", pipeline_dsn, load_payments)
    emit_payments(admin, [NOW + timedelta(seconds=s) for s in range(100)])
    assert run_pipeline("payments", pipeline_dsn, load_payments).rows_read == 100
    assert run_pipeline("payments", pipeline_dsn, load_payments).rows_read == 0
    assert reconcile(admin, "payments") == CLEAN


def test_a_payment_that_happened_long_ago_but_arrives_late_is_loaded(admin: Connection, pipeline_dsn: str) -> None:
    emit_payments(admin, [NOW])
    run_pipeline("payments", pipeline_dsn, load_payments)
    emit_payments(admin, [NOW - timedelta(days=1)])
    assert run_pipeline("payments", pipeline_dsn, load_payments).rows_read == 1


def test_customers_who_left_become_inactive(admin: Connection, pipeline_dsn: str, landing: Path) -> None:
    for days in (0, 1):
        emit_snapshot(admin, NOW + timedelta(days=days))
        run_pipeline("customers", pipeline_dsn, load_customers)
    counts = dict(admin.execute("SELECT is_active, count(*) FROM data.customers GROUP BY 1").fetchall())
    assert counts == {True: CUSTOMERS - CUSTOMERS // 50, False: CUSTOMERS // 50}


def test_a_tiny_snapshot_does_not_deactivate_everybody(admin: Connection, pipeline_dsn: str, landing: Path) -> None:
    emit_snapshot(admin, NOW)
    run_pipeline("customers", pipeline_dsn, load_customers)
    tiny = "customer_id,name,city,segment\n1,A,Pune,retail\n"
    (landing / "customers" / "customers_20261224T100000Z.csv").write_text(tiny)
    with pytest.raises(SnapshotTooSmall):
        run_pipeline("customers", pipeline_dsn, load_customers)
    active = admin.execute("SELECT count(*) FROM data.customers WHERE is_active").fetchone()
    assert active is not None
    assert active[0] > 1


def test_a_missing_snapshot_is_a_failure_and_not_fresh_data(
    admin: Connection, pipeline_dsn: str, landing: Path
) -> None:
    with pytest.raises(SnapshotMissing):
        run_pipeline("customers", pipeline_dsn, load_customers)


def failed_checks(result: LoadResult) -> set[str]:
    return {check.name for check in result.checks if not check.passed}


def test_a_damaged_file_is_set_aside_and_the_others_load(admin: Connection, pipeline_dsn: str, landing: Path) -> None:
    broken = emit_order_batch(admin, NOW, keep_share=0.5)
    emit_order_batch(admin, NOW)
    result = run_pipeline("orders", pipeline_dsn, load_orders)
    assert result.rows_read == ORDERS_PER_FILE
    assert failed_checks(result) == {QUARANTINED}
    assert (landing / "orders" / "quarantine" / broken).exists()
    assert reconcile(admin, "orders") == Reconciliation(lost=ORDERS_PER_FILE, duplicated=0)


def test_the_check_keeps_failing_until_the_file_arrives_again(
    admin: Connection, pipeline_dsn: str, landing: Path
) -> None:
    broken = emit_order_batch(admin, NOW, keep_share=0.5)
    for _ in range(2):  # the second run sees no damaged file, but the data is still missing
        assert QUARANTINED in failed_checks(run_pipeline("orders", pipeline_dsn, load_orders))
    redeliver(admin, broken)
    assert failed_checks(run_pipeline("orders", pipeline_dsn, load_orders)) == set()
    assert reconcile(admin, "orders") == CLEAN


def test_a_file_without_a_required_column_is_set_aside(admin: Connection, pipeline_dsn: str, landing: Path) -> None:
    pq.write_table(pa.table({"order_id": [1]}), landing / "orders" / "orders_wrong.parquet")
    assert failed_checks(run_pipeline("orders", pipeline_dsn, load_orders)) == {QUARANTINED}


def payments_run(admin: Connection, pipeline_dsn: str, rows: int) -> bool:
    """Load that many new payments. Returns whether the volume check passed."""
    emit_payments(admin, [NOW] * rows)
    return not failed_checks(run_pipeline("payments", pipeline_dsn, load_payments))


def test_a_silent_source_fails_the_volume_check_although_every_run_succeeds(
    admin: Connection, pipeline_dsn: str
) -> None:
    assert all(payments_run(admin, pipeline_dsn, 20) for _ in range(6))
    assert payments_run(admin, pipeline_dsn, 0), "one quiet run is not an incident"
    assert payments_run(admin, pipeline_dsn, 0), "20 of 60 usual rows is still above 30%"
    assert not payments_run(admin, pipeline_dsn, 0)
    assert payments_run(admin, pipeline_dsn, 80), "the late delivery closes the incident"


def test_a_new_pipeline_has_nothing_to_compare_with(admin: Connection, pipeline_dsn: str) -> None:
    assert payments_run(admin, pipeline_dsn, 20)
    assert payments_run(admin, pipeline_dsn, 0)


def write_orders(landing: Path, name: str, *changes: dict[str, object]) -> None:
    """An order file with one row for each change to an otherwise valid order."""
    rows = [
        {"order_id": number, "customer_id": 1, "amount": 10.0, "ordered_at": NOW, **change}
        for number, change in enumerate(changes, start=900_001)
    ]
    pq.write_table(pa.Table.from_pylist(rows), landing / "orders" / name)


def test_a_file_with_a_damaged_page_is_set_aside_and_the_others_load(
    admin: Connection, pipeline_dsn: str, landing: Path
) -> None:
    broken = landing / "orders" / emit_order_batch(admin, NOW)
    content = bytearray(broken.read_bytes())
    content[4:40] = b"\xff" * 36  # the first page header; the footer is intact, unlike after a broken upload
    broken.write_bytes(content)
    emit_order_batch(admin, NOW)
    result = run_pipeline("orders", pipeline_dsn, load_orders)
    assert result.rows_read == ORDERS_PER_FILE
    assert failed_checks(result) == {QUARANTINED}


@pytest.mark.parametrize(
    "change",
    [
        {"amount": float("nan")},
        {"amount": float("inf")},
        {"amount": 1e11},
        {"amount": 9_999_999_999.994998},  # PostgreSQL rounds it up to an amount that does not fit
        {"customer_id": None},
        {"ordered_at": None},
        {"order_id": None},
    ],
    ids=str,
)
def test_an_invalid_row_is_kept_apart_and_blocks_nothing(
    admin: Connection, pipeline_dsn: str, landing: Path, change: dict[str, object]
) -> None:
    write_orders(landing, "orders_a.parquet", {}, change)
    write_orders(landing, "orders_b.parquet", {"order_id": 1})
    result = run_pipeline("orders", pipeline_dsn, load_orders)
    assert (result.rows_written, result.rows_rejected) == (2, 1)
    assert admin.execute("SELECT count(*) FROM ops.rejected_row").fetchone() == (1,)


def test_a_file_with_a_wrong_type_is_set_aside(admin: Connection, pipeline_dsn: str, landing: Path) -> None:
    write_orders(landing, "orders_a.parquet", {"amount": "ten"})
    write_orders(landing, "orders_b.parquet", {})
    result = run_pipeline("orders", pipeline_dsn, load_orders)
    assert result.rows_written == 1
    assert QUARANTINED in failed_checks(result)


def test_an_order_that_moves_to_another_day_leaves_the_old_one(
    admin: Connection, pipeline_dsn: str, landing: Path
) -> None:
    write_orders(landing, "orders_a.parquet", {}, {})
    run_pipeline("orders", pipeline_dsn, load_orders)
    write_orders(landing, "orders_a.parquet", {}, {"ordered_at": NOW + timedelta(days=1)})
    run_pipeline("orders", pipeline_dsn, load_orders)
    totals = "SELECT order_count FROM data.daily_sales ORDER BY sales_date"
    assert admin.execute(totals).fetchall() == [(1,), (1,)]
    write_orders(landing, "orders_a.parquet", *[{"ordered_at": NOW + timedelta(days=1)}] * 2)
    run_pipeline("orders", pipeline_dsn, load_orders)
    assert admin.execute(totals).fetchall() == [(2,)], "an empty day has no total"
    assert reconcile(admin, "orders") == CLEAN


def test_a_file_that_is_replaced_during_the_load_is_read_by_the_next_run(
    admin: Connection, pipeline_dsn: str, landing: Path
) -> None:
    write_orders(landing, "orders_a.parquet", {})

    def replaced_meanwhile(run: Run) -> LoadResult:
        result = load_orders(run)
        write_orders(landing, "orders_a.parquet", {"amount": 99.0}, {})
        return result

    run_pipeline("orders", pipeline_dsn, replaced_meanwhile)
    assert run_pipeline("orders", pipeline_dsn, load_orders).rows_read == 2
    assert admin.execute("SELECT max(amount) FROM data.orders").fetchone() == (99,)


def test_a_missing_landing_folder_is_a_failure_and_not_fresh_data(
    admin: Connection, pipeline_dsn: str, landing: Path
) -> None:
    (landing / "orders").rmdir()
    with pytest.raises(FileNotFoundError):
        run_pipeline("orders", pipeline_dsn, load_orders)
    assert admin.execute("SELECT count(*) FROM ops.dataset_freshness").fetchone() == (0,)


def test_an_old_snapshot_that_arrives_late_does_not_replace_a_newer_one(
    admin: Connection, pipeline_dsn: str, landing: Path
) -> None:
    emit_snapshot(admin, NOW)
    run_pipeline("customers", pipeline_dsn, load_customers)
    before = admin.execute("SELECT * FROM data.customers ORDER BY customer_id").fetchall()
    emit_snapshot(admin, NOW - timedelta(days=1))
    with pytest.raises(SnapshotMissing):
        run_pipeline("customers", pipeline_dsn, load_customers)
    assert admin.execute("SELECT * FROM data.customers ORDER BY customer_id").fetchall() == before


def test_a_snapshot_from_the_future_cannot_make_the_data_look_fresh(
    admin: Connection, pipeline_dsn: str, landing: Path
) -> None:
    emit_snapshot(admin, datetime.now(UTC) + timedelta(days=1))
    with pytest.raises(SnapshotFromTheFuture):
        run_pipeline("customers", pipeline_dsn, load_customers)
    assert admin.execute("SELECT count(*) FROM ops.dataset_freshness").fetchone() == (0,)


def test_repeated_customers_do_not_make_a_snapshot_look_complete(
    admin: Connection, pipeline_dsn: str, landing: Path
) -> None:
    emit_snapshot(admin, NOW)
    run_pipeline("customers", pipeline_dsn, load_customers)
    repeated = "customer_id,name,city,segment\n" + "1,A,Pune,retail\n" * CUSTOMERS
    (landing / "customers" / "customers_20261224T100000Z.csv").write_text(repeated)
    with pytest.raises(SnapshotTooSmall):
        run_pipeline("customers", pipeline_dsn, load_customers)


@pytest.mark.parametrize(
    "damage",
    [
        "UPDATE data.daily_sales SET order_count = 0",
        "UPDATE data.daily_sales SET revenue = 0",
        "DELETE FROM data.daily_sales",
    ],
)
def test_reconciliation_finds_totals_that_are_too_low(
    admin: Connection, pipeline_dsn: str, landing: Path, damage: str
) -> None:
    emit_order_batch(admin, NOW)
    run_pipeline("orders", pipeline_dsn, load_orders)
    admin.execute(damage.encode())
    assert not reconcile(admin, "orders").clean


def test_reconciliation_does_not_call_a_pipeline_clean_that_never_loaded(admin: Connection, landing: Path) -> None:
    emit_order_batch(admin, NOW)
    emit_payments(admin, [NOW])
    assert reconcile(admin, "orders").lost == ORDERS_PER_FILE
    assert reconcile(admin, "payments").lost == 1


def test_the_largest_amount_fits(admin: Connection, pipeline_dsn: str, landing: Path) -> None:
    write_orders(landing, "orders_a.parquet", {"amount": 9_999_999_999.99}, {"amount": 0.0})
    assert run_pipeline("orders", pipeline_dsn, load_orders).rows_rejected == 0


def test_the_total_of_a_day_has_room_for_large_amounts(admin: Connection, pipeline_dsn: str, landing: Path) -> None:
    write_orders(landing, "orders_a.parquet", *[{"amount": 9_999_999_999.99}] * 200)
    run_pipeline("orders", pipeline_dsn, load_orders)
    assert reconcile(admin, "orders") == CLEAN


def test_a_snapshot_that_is_replaced_during_the_load_stays(admin: Connection, pipeline_dsn: str, landing: Path) -> None:
    emit_snapshot(admin, NOW)
    [file] = (landing / "customers").glob("*.csv")

    def replaced_meanwhile(run: Run) -> LoadResult:
        result = load_customers(run)
        file.write_text(file.read_text() + "501,New,Pune,retail\n")
        return result

    run_pipeline("customers", pipeline_dsn, replaced_meanwhile)
    assert run_pipeline("customers", pipeline_dsn, load_customers).rows_read == CUSTOMERS - CUSTOMERS // 50 + 1
