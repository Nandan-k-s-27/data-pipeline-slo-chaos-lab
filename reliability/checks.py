"""Checks that several pipelines share."""

from datetime import timedelta

from reliability.settings import scaled
from reliability.tracking import Check, Run

LOOK_BACK = timedelta(days=7)
RUNS_TOGETHER = 3  # judged together, so that one quiet run is not an incident
MIN_SHARE = 0.3
MIN_HISTORY = 5


def volume(run: Run, rows_read: int) -> Check:
    """Is the source still producing about as much as it usually does?

    This is the only check that notices a silent source: nothing fails, every run is green and
    `loaded_through` moves on, because an empty source is read completely in no time at all.

    The comparison is with the median of the last seven days. If a source shrinks for good, the check
    accepts the new level after half of that time without anybody editing a threshold.
    """
    row = run.conn.execute(
        """
        SELECT count(*),
               percentile_cont(0.5) WITHIN GROUP (ORDER BY rows_read),
               coalesce((SELECT sum(rows_read)
                           FROM (SELECT rows_read FROM ops.pipeline_run
                                  WHERE pipeline = %(pipeline)s AND status = 'success'
                                  ORDER BY started_at DESC LIMIT %(others)s) AS latest), 0)
          FROM ops.pipeline_run
         WHERE pipeline = %(pipeline)s AND status = 'success' AND started_at > now() - %(look_back)s
        """,
        {"pipeline": run.pipeline, "others": RUNS_TOGETHER - 1, "look_back": scaled(LOOK_BACK)},
    ).fetchone()
    runs, usual, recent = row or (0, None, 0)
    if runs < MIN_HISTORY or not usual:
        return Check("volume", "error", True)
    average = (float(recent) + rows_read) / RUNS_TOGETHER
    return Check("volume", "error", average >= MIN_SHARE * usual)
