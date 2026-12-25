# A slow health check restarted the database

**Not a drill.** This happened between two drills, on 23 December 2026. All times are UTC. The stack ran with drill
timing.

## Summary

A Docker health check timed out on an overloaded machine, and PostgreSQL mistook the leftover process for one of its
own crashing. It closed every connection and restarted, which took all three pipelines and Airflow down for over two
minutes.

## Impact

- The database refused connections from 11:05:13 to 11:07:56, 2 minutes 43 seconds.
- The Airflow scheduler lost its database, exited, and the container restarted at 11:08:40.
- `payments` became stale. No data was lost: everything in flight was rolled back and loaded again.
- The drill that was running had to be repeated.

## Timeline

| Time | What happened |
|---|---|
| 11:04:16 | First sign in the log, and harmless: `untracked child process (PID 3690) exited with exit code 0` |
| 11:05:13 | `untracked child process (PID 3738) exited with exit code 2`, then `terminating any other active server processes` |
| 11:05:29 | Recovery starts. 130 of its seconds go into syncing files on a busy disk |
| 11:07:56 | `database system is ready to accept connections` |
| 11:08:29 | `FreshnessBudgetSlowBurn` starts firing for `payments`, together with the fast alert |
| 11:08:40 | Airflow is back |

## Why it happened

1. The machine was short of memory, so `pg_isready` did not finish within the 3 seconds that the health check allowed.
2. Docker killed the shell that had started it. `pg_isready` itself went on without a parent.
3. In a container, orphans are handed to process 1, and process 1 was PostgreSQL.
4. `pg_isready` ended with exit code 2, "no response". PostgreSQL saw a child process end with an error, had to assume
   that shared memory was damaged, and restarted everything. For a real backend that is the right reaction.

The check that was there to tell whether the database is healthy was what took it down.

## What worked

- Transactions. The interrupted loads left nothing behind.
- The restart policy brought Airflow back without help.
- The database log named the process and the exit code.

## What did not

- The harmless version of the message had been in the log for minutes. Nobody was looking.
- The drill runner treated an unavailable service as a fatal error and lost its measurement.

## Actions

| Action | Owner | Date | Status |
|---|---|---|---|
| Run PostgreSQL under an init process (`init: true`), which adopts orphans instead | Lab maintainer | 2026-12-23 | done |
| Start `pg_isready` without a shell, and allow it 10 seconds instead of 3 | Lab maintainer | 2026-12-23 | done |
| Let the drill runner wait through 503 answers, and always repair what it broke | Lab maintainer | 2026-12-23 | done |
