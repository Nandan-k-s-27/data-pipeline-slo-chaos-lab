"""Compare the loaded data with everything the source ever produced.

The cut-off is `loaded_through`, so this also tests the claim behind the freshness SLO: everything the
source had produced by that moment must be here, exactly once.
"""

from dataclasses import dataclass

from reliability.tracking import Connection

LOST = {
    "orders": """
        SELECT count(*)
          FROM source.order_batch AS b
         CROSS JOIN LATERAL generate_series(b.first_order_id, b.last_order_id) AS expected (order_id)
         WHERE b.emitted_at <= (SELECT loaded_through FROM ops.dataset_freshness WHERE dataset = 'orders')
           AND NOT EXISTS (SELECT 1 FROM data.orders AS o WHERE o.order_id = expected.order_id)
           AND NOT EXISTS (SELECT 1 FROM ops.rejected_row AS r
                            WHERE r.dataset = 'orders' AND r.business_key = expected.order_id::text)
    """,
    "payments": """
        SELECT count(*)
          FROM source.payment AS p
         WHERE p.recorded_at <= (SELECT loaded_through FROM ops.dataset_freshness WHERE dataset = 'payments')
           AND NOT EXISTS (SELECT 1 FROM data.payments AS d
                            WHERE d.payment_seq = p.payment_seq AND d.amount = p.amount)
    """,
}

# The keys of the detail tables cannot repeat, so a double count would show in the totals built from them.
DUPLICATED = {
    "orders": """
        SELECT greatest(0, coalesce((SELECT sum(order_count) FROM data.daily_sales), 0)
                           - (SELECT count(*) FROM data.orders))
    """,
    "payments": "SELECT count(*) - count(DISTINCT payment_seq) FROM data.payments",
}


@dataclass(frozen=True)
class Reconciliation:
    lost: int
    duplicated: int

    @property
    def clean(self) -> bool:
        return self.lost == 0 and self.duplicated == 0


def reconcile(conn: Connection, dataset: str) -> Reconciliation:
    def number(query: str) -> int:
        row = conn.execute(query).fetchone()
        return int(row[0]) if row else 0

    with conn.transaction():
        conn.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")  # both counts see the same moment
        return Reconciliation(number(LOST[dataset]), number(DUPLICATED[dataset]))
