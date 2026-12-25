"""Orders: Parquet files from the landing area into data.orders and data.daily_sales."""

from datetime import UTC, date, datetime
from functools import partial
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

from pipelines.landing import landing_dir, move_to, waiting_files
from reliability.checks import volume
from reliability.tracking import Check, LoadResult, Run

MAX_REJECTED_SHARE = 0.05
COLUMNS = ["order_id", "customer_id", "amount", "ordered_at"]


class UnreadableFile(ValueError):
    """The file is damaged or lacks a column. Trying again will not help; a new delivery will."""


def load(run: Run) -> LoadResult:
    # Taken before listing: a file that lands after this moment belongs to the next run.
    read_up_to = datetime.now(UTC)

    read = written = 0
    days: set[date] = set()
    after_commit = []
    for file in waiting_files(landing_dir("orders"), "*.parquet"):
        try:
            rows = read_orders(file)
        except UnreadableFile as error:
            # One damaged file must not hold up the healthy ones behind it.
            _quarantine(run, file, str(error))
            after_commit.append(partial(move_to, "quarantine", file))
            continue
        good = _write_orders(run, file, rows)
        read += len(rows)
        written += len(good)
        days |= {row["ordered_at"].astimezone(UTC).date() for row in good}
        after_commit.append(partial(move_to, "archive", file))
    _refresh_daily_sales(run, days)

    return LoadResult(
        loaded_through=read_up_to,
        rows_read=read,
        rows_written=written,
        rows_rejected=read - written,
        checks=[
            Check("rejected_share", "warn", read - written <= read * MAX_REJECTED_SHARE),
            Check("no_quarantined_files", "error", _open_quarantine(run) == 0),
            volume(run, read),
        ],
        after_commit=after_commit,
    )


def read_orders(file: Path) -> list[dict[str, Any]]:
    try:
        rows: list[dict[str, Any]] = pq.read_table(file, columns=COLUMNS).to_pylist()
    except pa.ArrowException as error:
        raise UnreadableFile(str(error)) from error
    if rows and rows[0].keys() != set(COLUMNS):
        raise UnreadableFile(f"expected the columns {COLUMNS}, found {sorted(rows[0])}")
    return rows


def _quarantine(run: Run, file: Path, reason: str) -> None:
    run.conn.execute(
        """
        INSERT INTO ops.quarantined_file (dataset, file_name, reason, run_id)
        VALUES ('orders', %s, %s, %s)
        ON CONFLICT (dataset, file_name) DO UPDATE
           SET reason = EXCLUDED.reason, run_id = EXCLUDED.run_id, quarantined_at = now(), resolved_at = NULL
        """,
        (file.name, reason[:2000], run.run_id),
    )
    run.log.error("file quarantined", file=file.name, reason=reason)


def _open_quarantine(run: Run) -> int:
    """Files still missing. The check fails until each was delivered again, not only in the run that saw it."""
    row = run.conn.execute(
        "SELECT count(*) FROM ops.quarantined_file WHERE dataset = 'orders' AND resolved_at IS NULL"
    ).fetchone()
    return int(row[0]) if row else 0


def _write_orders(run: Run, file: Path, rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Write the valid rows and return them. The others are kept in ops.rejected_row."""
    good = [row for row in rows if row["amount"] is not None and row["amount"] >= 0]
    bad = [row for row in rows if row["amount"] is None or row["amount"] < 0]
    with run.conn.cursor() as cursor:
        # The key makes a reload harmless: the same file gives the same rows, never a second copy.
        cursor.executemany(
            """
            INSERT INTO data.orders (order_id, customer_id, amount, ordered_at, run_id)
            VALUES (%(order_id)s, %(customer_id)s, %(amount)s, %(ordered_at)s, %(run_id)s)
            ON CONFLICT (order_id) DO UPDATE
               SET customer_id = EXCLUDED.customer_id, amount = EXCLUDED.amount,
                   ordered_at = EXCLUDED.ordered_at, run_id = EXCLUDED.run_id, loaded_at = now()
            """,
            [{**row, "run_id": run.run_id} for row in good],
        )
        cursor.executemany(
            """
            INSERT INTO ops.rejected_row (dataset, business_key, reason, run_id)
            VALUES ('orders', %s, 'amount is missing or negative', %s)
            ON CONFLICT (dataset, business_key) DO NOTHING
            """,
            [(str(row["order_id"]), run.run_id) for row in bad],
        )
    run.conn.execute(
        "UPDATE ops.quarantined_file SET resolved_at = now() WHERE dataset = 'orders' AND file_name = %s",
        (file.name,),
    )
    run.log.info("file loaded", file=file.name, rows=len(rows), rejected=len(bad))
    return good


def _refresh_daily_sales(run: Run, days: set[date]) -> None:
    """Recompute the touched days from the orders. Adding to the old totals would count a rerun twice."""
    run.conn.execute(
        """
        INSERT INTO data.daily_sales (sales_date, order_count, revenue)
        SELECT (ordered_at AT TIME ZONE 'UTC')::date, count(*), sum(amount)
          FROM data.orders
         WHERE (ordered_at AT TIME ZONE 'UTC')::date = ANY (%s)
         GROUP BY 1
        ON CONFLICT (sales_date) DO UPDATE
           SET order_count = EXCLUDED.order_count, revenue = EXCLUDED.revenue
        """,
        (list(days),),
    )
