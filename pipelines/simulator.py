"""The simulated source systems: order files, a payments table and customer snapshots.

Everything it produces is written to a ledger in the `source` schema, and every file can be rebuilt
from its number alone. A drill can therefore prove that nothing was lost, and a source can send a
damaged file again.
"""

import argparse
import csv
import io
import os
import random
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path

import psycopg
import pyarrow as pa
import pyarrow.parquet as pq
import structlog

from pipelines.landing import landing_dir
from reliability.settings import dsn, scaled
from reliability.tracking import Connection, configure_logging

ORDER_FILE_EVERY = timedelta(minutes=5)
PAYMENT_EVERY = timedelta(seconds=12)
SNAPSHOT_EVERY = timedelta(hours=1)
MAX_CATCH_UP = timedelta(hours=6)  # after a long stop, do not invent weeks of history

ORDERS_PER_FILE = 40
CUSTOMERS = 500
INVALID_SHARE = 0.01

log = structlog.get_logger("simulator")


def order_file(batch_id: int, event_time: datetime) -> bytes:
    """The Parquet file of a batch. The same batch always gives the same rows."""
    rng = random.Random(batch_id)
    first = first_order_id(batch_id)
    rows = [
        {
            "order_id": first + position,
            "customer_id": rng.randint(1, CUSTOMERS),
            "amount": -1.0 if rng.random() < INVALID_SHARE else round(rng.uniform(5, 500), 2),
            "ordered_at": event_time,
        }
        for position in range(ORDERS_PER_FILE)
    ]
    buffer = io.BytesIO()
    pq.write_table(pa.Table.from_pylist(rows), buffer)
    return buffer.getvalue()


def first_order_id(batch_id: int) -> int:
    return (batch_id - 1) * ORDERS_PER_FILE + 1


def write_file(target: Path, content: bytes) -> None:
    """Write under another name, then rename, so that a reader never sees half a file."""
    target.parent.mkdir(parents=True, exist_ok=True)
    partial = target.with_suffix(".tmp")
    partial.write_bytes(content)
    partial.replace(target)


def next_times(last: datetime | None, every: timedelta, now: datetime) -> list[datetime]:
    """The moments at which the source should have produced something since `last`."""
    if last is None:
        return [now]
    moment = max(last + every, now - scaled(MAX_CATCH_UP))
    times = []
    while moment <= now:
        times.append(moment)
        moment += every
    return times


def emit_order_batch(conn: Connection, event_time: datetime, *, keep_share: float = 1.0) -> str:
    """Write the next order file. `keep_share` below 1 cuts it short, as a broken upload would."""
    with conn.transaction():
        row = conn.execute("SELECT coalesce(max(batch_id), 0) + 1 FROM source.order_batch").fetchone()
        batch_id = int(row[0]) if row else 1
        name = f"orders_{batch_id:08d}.parquet"
        first = first_order_id(batch_id)
        conn.execute(
            """
            INSERT INTO source.order_batch (batch_id, file_name, first_order_id, last_order_id, event_time)
            VALUES (%s, %s, %s, %s, %s)
            """,
            (batch_id, name, first, first + ORDERS_PER_FILE - 1, event_time),
        )
        content = order_file(batch_id, event_time)
        write_file(landing_dir("orders") / name, content[: int(len(content) * keep_share)])
    return name


def redeliver(conn: Connection, name: str) -> None:
    """Send an order file again, complete this time."""
    row = conn.execute("SELECT batch_id, event_time FROM source.order_batch WHERE file_name = %s", (name,)).fetchone()
    if row is None:
        raise SystemExit(f"The source never produced {name}")
    write_file(landing_dir("orders") / name, order_file(row[0], row[1]))


def emit_payments(conn: Connection, times: list[datetime]) -> None:
    if not times:
        return
    with conn.transaction(), conn.cursor() as cursor:
        row = cursor.execute("SELECT coalesce(max(payment_seq), 0) FROM source.payment").fetchone()
        last = int(row[0]) if row else 0
        rows = []
        for sequence, event_time in enumerate(times, start=last + 1):
            rng = random.Random(sequence)
            method = rng.choice(["card", "upi", "netbanking"])
            rows.append((sequence, sequence, round(rng.uniform(5, 500), 2), method, event_time))
        cursor.executemany(
            """
            INSERT INTO source.payment (payment_seq, order_id, amount, method, event_time)
            VALUES (%s, %s, %s, %s, %s)
            """,
            rows,
        )


def emit_snapshot(conn: Connection, as_of: datetime) -> None:
    """A full customer list. One customer in fifty is missing from each, as if they had left."""
    as_of = as_of.replace(microsecond=0)
    with conn.transaction():
        row = conn.execute("SELECT coalesce(max(snapshot_id), 0) + 1 FROM source.customer_snapshot").fetchone()
        snapshot_id = int(row[0]) if row else 1
        text = io.StringIO()
        writer = csv.writer(text, lineterminator="\n")
        writer.writerow(["customer_id", "name", "city", "segment"])
        rng = random.Random(snapshot_id)
        count = 0
        for customer_id in range(1, CUSTOMERS + 1):
            if (customer_id + snapshot_id) % 50 == 0:
                continue
            city = rng.choice(["Bengaluru", "Kolkata", "Mumbai", "Pune"])
            writer.writerow([customer_id, f"Customer {customer_id}", city, rng.choice(["retail", "business"])])
            count += 1
        name = f"customers_{as_of:%Y%m%dT%H%M%SZ}.csv"
        conn.execute(
            "INSERT INTO source.customer_snapshot (snapshot_id, file_name, row_count, as_of) VALUES (%s, %s, %s, %s)",
            (snapshot_id, name, count, as_of),
        )
        write_file(landing_dir("customers") / name, text.getvalue().encode())


def tick(conn: Connection, now: datetime) -> None:
    """Produce everything that is due."""
    row = conn.execute(
        """
        SELECT (SELECT max(event_time) FROM source.order_batch),
               (SELECT max(event_time) FROM source.payment),
               (SELECT max(as_of) FROM source.customer_snapshot)
        """
    ).fetchone()
    last_order, last_payment, last_snapshot = row or (None, None, None)
    for event_time in next_times(last_order, scaled(ORDER_FILE_EVERY), now):
        emit_order_batch(conn, event_time)
    emit_payments(conn, next_times(last_payment, scaled(PAYMENT_EVERY), now))
    if next_times(last_snapshot, scaled(SNAPSHOT_EVERY), now):
        emit_snapshot(conn, now)  # only the newest snapshot matters


def run_forever() -> None:
    while True:
        try:
            with psycopg.connect(dsn(), autocommit=True, application_name="simulator") as conn:
                log.info("source started")
                while True:
                    tick(conn, datetime.now(UTC))
                    time.sleep(1)
        except psycopg.OperationalError as error:
            log.warning("database is not reachable, trying again", error=str(error))
            time.sleep(2)


def main() -> None:
    os.umask(0o002)  # the loader runs as another user of the same group and has to move these files
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("run", help="produce data until stopped")
    commands.add_parser("emit-truncated", help="produce the next order file, but cut it in half")
    again = commands.add_parser("redeliver", help="send an order file again")
    again.add_argument("file_name")
    options = parser.parse_args()

    configure_logging()
    if options.command == "run":
        run_forever()
        return
    with psycopg.connect(dsn(), autocommit=True) as conn:
        if options.command == "emit-truncated":
            print(emit_order_batch(conn, datetime.now(UTC), keep_share=0.5))
        else:
            redeliver(conn, options.file_name)


if __name__ == "__main__":
    main()
