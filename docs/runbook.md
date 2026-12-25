# Runbook

One section per alert. Each starts with a check that takes a minute and ends with who to tell.

Open a database session with:

```bash
docker compose exec postgres psql -U lab_admin lab
```

If the lab was started with `-f` options, add the same ones to each `docker compose` command here. With others, a
service would restart with the wrong timing. Nothing has to be added if `COMPOSE_FILE` is set in `.env`, or if the lab
runs with production timing.

## Stale dataset

**Alerts:** `FreshnessBudgetFastBurn` (page), `FreshnessBudgetSlowBurn` (ticket)

**Meaning:** readers see data older than we promised.

**First check:**

```sql
SELECT started_at, status, rows_read, error_type, left(error_message, 80) AS message
  FROM ops.pipeline_run WHERE pipeline = '<name>' ORDER BY started_at DESC LIMIT 5;
```

| What you see | What to do |
|---|---|
| Latest run `failed` | Go to [Failing pipeline](#failing-pipeline) |
| Latest run `running` | Go to [Stuck run](#stuck-run) |
| No recent run | The scheduler is not working. `docker compose ps airflow`, then its log. Then check that the DAG is not paused at <http://localhost:18088> |
| Recent runs are `success` | The schedule is slower than the target allows. Compare the gaps between `started_at` with the target in [slo.md](slo.md) |

**Safe to rerun:** yes, every load can be repeated without duplicates.

```bash
docker compose exec airflow airflow dags trigger <name>
```

**Slow burn only:** nobody has to get up. Find the pattern first: same time of day, same error, growing duration?

**Tell users:** if the delay will pass two hours, post in the data channel which dataset is late and until when.

## Missing metric

**Alert:** `FreshnessMetricMissing` (page)

**Meaning:** we do not know whether the data is fresh. Treat it as stale until you do. While the signal is
missing, the error budget is not charged either.

**First check:** <http://localhost:19090/targets>. Is `ops-exporter` up?

| What you see | What to do |
|---|---|
| Target down | `docker compose ps exporter`, then `docker compose up -d exporter` |
| Target up, `ops_database_up` is 0 | The exporter cannot read the database. `docker compose logs exporter --tail 20` shows why |
| Target up, one dataset missing | That pipeline has never succeeded. See [Failing pipeline](#failing-pipeline). If it has no runs at all, look at the DAG in Airflow: the task may die before our code starts, and then only this alert knows |

**Tell users:** only if the data itself turns out to be stale.

## Stuck run

**Alert:** `PipelineRunStuck` (page)

**Meaning:** a run has been `running` for more than three times its usual duration. Either it hangs, or its
process died and could not write an ending.

**First check:** is anybody still working on it?

```sql
SELECT pid, state, wait_event_type, now() - xact_start AS open_for, left(query, 60) AS query
  FROM pg_stat_activity WHERE application_name = 'pipeline-<name>';
```

| What you see | What to do |
|---|---|
| No row | The process is dead. `docker compose ps airflow`; if it exited, `docker compose start airflow` |
| A row with `wait_event_type` `Lock` | Someone blocks it. `SELECT pg_blocking_pids(<pid>);` shows who |
| A row that is `active` | It is slow, not dead. Look at the row counts of earlier runs before you stop it |

**An imported run** (dbt, Databricks, Data Factory) has no process here. The next import updates it. If the platform no
longer reports it, close it by hand:

```sql
UPDATE ops.pipeline_run SET status = 'failed', ended_at = now(), error_type = 'Abandoned'
 WHERE pipeline = '<name>' AND status = 'running';
```

The next run of our own pipelines closes the dead entry by itself, with the error type `Abandoned`. Nothing has to be cleaned up: the
half-finished load was never committed.

**Tell users:** not needed if the next run succeeds before the dataset becomes stale.

## Failing pipeline

**Alert:** `PipelineFailing` (page)

**Meaning:** three runs in a row failed. Retries will not fix it.

**First check:** the error type is in the alert text. The full message:

```sql
SELECT started_at, error_type, error_message
  FROM ops.pipeline_run WHERE pipeline = '<name>' AND status = 'failed' ORDER BY started_at DESC LIMIT 3;
```

| Error type | Cause and fix |
|---|---|
| `InsufficientPrivilege` | A grant is missing. The message names the table. Compare with the grants at the end of `db/init/02_schema.sql` and restore it, for example `GRANT INSERT ON data.payments TO pipeline;` |
| `OperationalError`, `AdminShutdown` | The database is away or restarted. `docker compose ps postgres` |
| `PipelineAlreadyRunning` | Not a run of its own, only in the Airflow log. See [Stuck run](#stuck-run) |
| `SnapshotMissing` | The source has not delivered customers, or only a snapshot older than the loaded one. Ask the source team. Also the answer to a rerun right after a success, and then harmless |
| `SnapshotFromTheFuture` | The date in the file name is wrong. Remove the file from the landing area, it blocks the ones before it |
| `FileNotFoundError` | The landing folder is gone. Is the volume mounted? `docker compose exec airflow ls /landing` |
| `SnapshotTooSmall` | The delivery is incomplete. Do not force it: it would deactivate most customers |
| `Abandoned` | The process was killed. Look for memory limits or restarts: `docker compose ps airflow` |

After the fix nothing else is needed. The next run loads the whole backlog.

**Tell users:** if the dataset will become stale before the fix is in.

## Failing quality check

**Alert:** `QualityCheckFailing`, page for `error` checks and ticket for `warn` checks

**Meaning:** the job is green and the data is wrong or incomplete.

| Check | Severity | What to do |
|---|---|---|
| `no_quarantined_files` | error | A file was unreadable and set aside. See below |
| `volume` | error | The source delivers far less than usual. Is it running? `docker compose ps source`. If the drop is real and permanent, the check accepts it after half a week |
| `files_moved` | warn | The data is loaded, but its files could not be moved to `archive` or `quarantine`, so every run reads them again and `volume` cannot notice a silent source. Check the rights and the free space in `/landing` |
| `rejected_share` | warn | More than 5% of the orders were refused. `SELECT * FROM ops.rejected_row ORDER BY rejected_at DESC LIMIT 20;` |

**A quarantined file.** Find it, and ask the source to send it again under the same name:

```sql
SELECT file_name, quarantined_at, left(reason, 80) AS reason
  FROM ops.quarantined_file WHERE resolved_at IS NULL;
```

```bash
docker compose exec source python -m pipelines.simulator redeliver <file_name>
```

The check passes as soon as the new file has loaded. If the source can never deliver it, close it by hand and write
down why: `UPDATE ops.quarantined_file SET resolved_at = now() WHERE file_name = '<file_name>';`

**A dbt test that no longer exists** keeps its last result. If that was a failure, remove it:
`DELETE FROM ops.quality_result WHERE check_name = '<check>';`

**Prove that nothing is missing:** `uv run python -m drills reconcile`

**Tell users:** yes. Freshness looks fine on the dashboard, so nobody else will.

## Heartbeat lost

**Alert:** `HeartbeatLost` (page). It comes from the notifier, not from Prometheus, and is repeated every four hours.

**Meaning:** the alerting chain is broken. **No other alert will arrive**, so check the data by hand as well.

**First check:** `docker compose ps prometheus alertmanager`

| What you see | What to do |
|---|---|
| Prometheus is down | `docker compose up -d prometheus`. If it stops again, read its log: a full disk and a broken rule file are the usual causes |
| Alertmanager is down | `docker compose up -d alertmanager` |
| Both are up | <http://localhost:19090/alerts> must show `Watchdog` firing, and <http://localhost:19093> must list it |

**Afterwards:** the time without Prometheus is a gap in the measurements. It is not charged to the error budget, so
look at `ops.pipeline_run` for what happened in between.

**Tell users:** no, unless the manual check finds stale data.

## Old runs

**No alert.** Do this about once a year, or when scrapes take longer than two seconds:

```sql
BEGIN;
CREATE TEMPORARY TABLE old_run ON COMMIT DROP AS
  SELECT run_id FROM ops.pipeline_run AS r
   WHERE started_at < now() - interval '90 days' AND status <> 'running'
     AND NOT EXISTS (SELECT 1 FROM ops.rejected_row AS x WHERE x.run_id = r.run_id)
     AND NOT EXISTS (SELECT 1 FROM ops.quarantined_file AS x WHERE x.run_id = r.run_id);
DELETE FROM ops.quality_result WHERE run_id IN (SELECT run_id FROM old_run);
DELETE FROM ops.pipeline_run WHERE run_id IN (SELECT run_id FROM old_run);
COMMIT;
```

Runs that refused rows or files stay, because the reconciliation needs those records. Prometheus takes the smaller
counters for a restart, so the success rate, the quality score and the cost panel are off for the next seven days.
