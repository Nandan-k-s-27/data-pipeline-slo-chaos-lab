"""Customers: the newest full snapshot into data.customers, with missing customers marked inactive."""

import csv
from datetime import UTC, datetime, timedelta
from functools import partial
from pathlib import Path

from pipelines.landing import landing_dir, move_to, version, waiting_files
from reliability.tracking import LoadResult, Run

MIN_SHARE_OF_ACTIVE = 0.5
CLOCK_TOLERANCE = timedelta(minutes=5)


class SnapshotMissing(RuntimeError):
    """The source has not delivered a snapshot since the last load."""


class SnapshotFromTheFuture(ValueError):
    """Loading it would make the data look fresh until that moment, whatever happens before."""


class SnapshotTooSmall(ValueError):
    """The snapshot would deactivate most customers, which is far more likely an error than the truth."""


def load(run: Run) -> LoadResult:
    files = {file: version(file) for file in waiting_files(landing_dir("customers"), "*.csv")}
    if not files:
        raise SnapshotMissing("no customer snapshot in the landing area")
    newest = max(files)  # a snapshot is complete, so the older ones have nothing to add
    as_of = snapshot_time(newest)
    _refuse_wrong_time(run, newest, as_of)

    with newest.open(encoding="utf-8", newline="") as handle:
        rows = [{**row, "as_of": as_of} for row in csv.DictReader(handle)]
    _refuse_small_snapshot(run, len({row["customer_id"] for row in rows}))

    with run.conn.cursor() as cursor:
        cursor.executemany(
            """
            INSERT INTO data.customers (customer_id, name, city, segment, is_active, as_of)
            VALUES (%(customer_id)s, %(name)s, %(city)s, %(segment)s, true, %(as_of)s)
            ON CONFLICT (customer_id) DO UPDATE
               SET name = EXCLUDED.name, city = EXCLUDED.city, segment = EXCLUDED.segment,
                   is_active = true, as_of = EXCLUDED.as_of
            """,
            rows,
        )
    run.conn.execute("UPDATE data.customers SET is_active = false WHERE is_active AND as_of < %s", (as_of,))

    return LoadResult(
        loaded_through=as_of,  # a snapshot says nothing about changes after it was taken
        rows_read=len(rows),
        rows_written=len(rows),
        after_commit=[partial(move_to, "archive", file, seen) for file, seen in files.items()],
    )


def snapshot_time(file: Path) -> datetime:
    """customers_20261223T101500Z.csv was taken at 10:15 UTC."""
    return datetime.strptime(file.stem.removeprefix("customers_"), "%Y%m%dT%H%M%S%z")


def _refuse_wrong_time(run: Run, file: Path, as_of: datetime) -> None:
    if as_of > datetime.now(UTC) + CLOCK_TOLERANCE:
        raise SnapshotFromTheFuture(f"{file.name} is dated in the future")
    row = run.conn.execute("SELECT max(as_of) FROM data.customers").fetchone()
    if row and row[0] and as_of < row[0]:
        raise SnapshotMissing(f"{file.name} is older than the snapshot that is already loaded")


def _refuse_small_snapshot(run: Run, size: int) -> None:
    row = run.conn.execute("SELECT count(*) FROM data.customers WHERE is_active").fetchone()
    active = row[0] if row else 0
    if size < active * MIN_SHARE_OF_ACTIVE:
        raise SnapshotTooSmall(f"snapshot has {size} customers, the table has {active} active ones")
