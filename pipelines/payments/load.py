"""Payments: new rows from the source table into data.payments."""

from datetime import UTC, datetime

from reliability.checks import volume
from reliability.tracking import LoadResult, Run


def load(run: Run) -> LoadResult:
    # Taken before reading: a payment recorded after this moment belongs to the next run.
    read_up_to = datetime.now(UTC)
    # The watermark is the source's own sequence, not a timestamp, so late payments are not skipped.
    # It is read from the target table, so it can never disagree with the data that was committed.
    cursor = run.conn.execute(
        """
        INSERT INTO data.payments (payment_seq, order_id, amount, method, event_time, run_id)
        SELECT payment_seq, order_id, amount, method, event_time, %s
          FROM source.payment
         WHERE payment_seq > (SELECT coalesce(max(payment_seq), 0) FROM data.payments)
        ON CONFLICT (payment_seq) DO NOTHING
        """,
        (run.run_id,),
    )
    return LoadResult(
        loaded_through=read_up_to,
        rows_read=cursor.rowcount,
        rows_written=cursor.rowcount,
        checks=[volume(run, cursor.rowcount)],
    )
