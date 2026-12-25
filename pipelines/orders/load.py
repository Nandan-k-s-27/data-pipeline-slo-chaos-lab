"""Orders: Parquet files from the landing area into data.orders and data.daily_sales."""

import io
from datetime import UTC, date, datetime
from functools import partial
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

from pipelines.landing import landing_dir, move_to, version, waiting_files
from reliability.checks import volume
from reliability.tracking import Check, LoadResult, Run

MAX_REJECTED_SHARE = 0.05
MAX_AMOUNT = 9_999_999_999.99  # numeric(12,2)
SCHEMA = pa.schema(
    [
        ("order_id", pa.int64()),
        ("customer_id", pa.int64()),
        ("amount", pa.float64()),
        ("ordered_at", pa.timestamp("us", tz="UTC")),
    ]
)


class UnreadableFile(ValueError):
    """The file is damaged or its columns are wrong. Trying again will not help; a new delivery will."""


def load(run: Run) -> LoadResult:
    # Taken before listing: a file that lands after this moment belongs to the next run.
    read_up_to = datetime.now(UTC)

    read = written = 0
    days: set[date] = set()
    after_commit = []
    for file in waiting_files(landing_dir("orders"), "*.parquet"):
        seen = version(file)
        try:
            rows = read_orders(file)
        except UnreadableFile as error:
            # One damaged file must not hold up the healthy ones behind it.
            _quarantine(run, file, str(error))
            after_commit.append(partial(move_to, "quarantine", file, seen))
            continue
        good, touched = _write_orders(run, file, rows)
        read += len(rows)
        written += len(good)
        days |= touched
        after_commit.append(partial(move_to, "archive", file, seen))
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
    content = file.read_bytes()  # outside the try: a disk that cannot be read says nothing about the file
    try:
        table = pq.read_table(io.BytesIO(content))
        if missing := set(SCHEMA.names) - set(table.column_names):
            raise UnreadableFile(f"the columns {sorted(missing)} are missing, found {sorted(table.column_names)}")
        rows: list[dict[str, Any]] = table.select(SCHEMA.names).cast(SCHEMA).to_pylist()
    except (pa.ArrowException, OSError, ValueError, OverflowError) as error:  # depends on which byte is damaged
        raise UnreadableFile(str(error)) from error
    return rows


def problem(row: dict[str, Any]) -> str | None:
    """Why a row cannot be loaded, or None if it can."""
    for column in SCHEMA.names:
        if row[column] is None:
            return f"{column} is missing"
    # Written so that NaN, for which every comparison is false, is refused.
    if not 0 <= row["amount"] <= MAX_AMOUNT:
        return "amount is negative, too large or not a number"
    return None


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


def _write_orders(run: Run, file: Path, rows: list[dict[str, Any]]) -> tuple[list[dict[str, Any]], set[date]]:
    """Write the valid rows and return them with the days they touch. The others are kept in ops.rejected_row."""
    good, bad = [], []
    for position, row in enumerate(rows):
        if reason := problem(row):
            key = f"{file.name}#{position}" if row["order_id"] is None else str(row["order_id"])
            bad.append((key, reason, run.run_id))
        else:
            good.append(row)
    days = {row["ordered_at"].astimezone(UTC).date() for row in good}
    # An order that moves to another day also changes the total of the day that it leaves.
    left = run.conn.execute(
        "SELECT DISTINCT (ordered_at AT TIME ZONE 'UTC')::date FROM data.orders WHERE order_id = ANY (%s)",
        ([row["order_id"] for row in good],),
    )
    days |= {day for (day,) in left}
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
            VALUES ('orders', %s, %s, %s)
            ON CONFLICT (dataset, business_key) DO NOTHING
            """,
            bad,
        )
    run.conn.execute(
        "UPDATE ops.quarantined_file SET resolved_at = now() WHERE dataset = 'orders' AND file_name = %s",
        (file.name,),
    )
    run.log.info("file loaded", file=file.name, rows=len(rows), rejected=len(bad))
    return good, days


def _refresh_daily_sales(run: Run, days: set[date]) -> None:
    """Recompute the touched days from the orders. Adding to the old totals would count a rerun twice."""
    run.conn.execute("DELETE FROM data.daily_sales WHERE sales_date = ANY (%s)", (list(days),))
    run.conn.execute(
        """
        INSERT INTO data.daily_sales (sales_date, order_count, revenue)
        SELECT (ordered_at AT TIME ZONE 'UTC')::date, count(*), sum(amount)
          FROM data.orders
         WHERE (ordered_at AT TIME ZONE 'UTC')::date = ANY (%s)
         GROUP BY 1
        """,
        (list(days),),
    )
