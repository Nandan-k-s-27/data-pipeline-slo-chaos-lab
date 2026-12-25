# Pipeline Reliability Lab

[![ci](https://github.com/Nandan-k-s-27/data-pipeline-slo-chaos-lab/actions/workflows/ci.yml/badge.svg)](https://github.com/Nandan-k-s-27/data-pipeline-slo-chaos-lab/actions/workflows/ci.yml)
[![License](https://img.shields.io/badge/license-Apache--2.0-blue)](LICENSE)
![Python 3.12](https://img.shields.io/badge/python-3.12-blue)

**Freshness SLOs, burn-rate alerts and chaos drills for data pipelines.**

Anyone can show a pipeline that works today. This repository shows what happens when it stops working, with
timestamps. Three pipelines promise how fresh their data will be, Prometheus raises an alert when a promise is at risk,
and a drill runner breaks the system on purpose in five ways. It measures how long it takes until somebody would know,
and until the data is right again.

[Results](#what-was-measured) ·
[Architecture](#architecture) ·
[Quick start](#quick-start) ·
[Drills](#drills) ·
[Production](#production) ·
[Your own pipelines](#use-it-for-your-own-pipelines) ·
[Development](#development) ·
[Limits](#limits)

## What was measured

<!-- drills:start -->
| Drill | Round | Detected after | By | Recovered after | Rows lost | Duplicates | What changed afterwards |
|---|---|---|---|---|---|---|---|
| 1. Job killed halfway | audit | 29 s (about 6 min in production) | `PipelineRunStuck` | 172 s | 0 | 0 |  |
| 2. Corrupt file | before | 299 s (about 60 min in production) | `FreshnessBudgetFastBurn` | 329 s | 0 | 0 | Damaged files are quarantined, and the check fails until a good copy has loaded |
| 2. Corrupt file | audit | 77 s (about 15 min in production) | `QualityCheckFailing` | 142 s | 0 | 0 |  |
| 3. Permission revoked | before | 107 s (about 21 min in production) | `FreshnessBudgetFastBurn` | 156 s | 0 | 0 | New alert: three failed runs in a row, with the error type in the text |
| 3. Permission revoked | audit | 53 s (about 11 min in production) | `PipelineFailing` | 60 s | 0 | 0 |  |
| 4. Source is silent | audit | 76 s (about 15 min in production) | `QualityCheckFailing` | 100 s | 0 | 0 |  |
| 5. Alerting is down | audit | 37 s (about 7 min in production) | `HeartbeatLost` | 45 s | 0 | 0 |  |
<!-- drills:end -->

Every row comes from the raw results in [`drills/results/drills.jsonl`](drills/results/drills.jsonl).
**Before** is the first round, before the changes in the last column. **Audit** is one run of each drill after them.
A few small fixes came later: to the chat messages, to the start order of Airflow and to interrupted drills.

- **Alerts now name the cause, and come sooner.** The lost permission was found in half the time and the corrupt file in
  about a quarter of it, by alerts about the cause and not only about late data.
- **One bad file no longer stops the others.** In the first round, 12 healthy files arrived behind the damaged one and
  none was loaded. In the audit round, 2 of 3 were loaded before the repair even began.
- **A silent source is noticed**, although every run is green.
- **Nothing was lost or doubled** in any drill, once the fault was repaired.

**How far to trust this:** each drill ran at most once per round. The audit round skipped the clean history that the
runner normally demands (`--min-history 0`), ran on a machine that was short of memory, and its corrupt file and revoked
permission drills overlapped. Read the times as examples, not as a benchmark. An "after" round under the full rules has
not been recorded yet.

## Architecture

```mermaid
flowchart LR
  SRC["Simulated sources<br/>files and a table"] --> run
  subgraph run["Airflow"]
    P1["orders<br/>every 15 minutes"]
    P2["payments<br/>every 5 minutes"]
    P3["customers<br/>daily"]
  end
  run --> DB[("PostgreSQL<br/>data and ops schema")]
  DB --> EX["Exporter"] --> PR["Prometheus<br/>recording and alert rules"]
  PR --> AM["Alertmanager"] --> N["Notifier<br/>inbox, chat, heartbeat"]
  PR --> GR["Grafana"]
  CH["Drill runner"] -->|"breaks something"| run
  CH -->|"is the alert firing?"| AM
  CH --> RES[("Results<br/>JSON lines")]
```

Python 3.12, Apache Airflow 3.4, PostgreSQL 18, Prometheus, Alertmanager and Grafana, all in Docker Compose.

### The pipelines

| Pipeline | Runs every | At most this old | Source | What it survives |
|---|---|---|---|---|
| `orders` | 15 minutes | 60 minutes | Parquet files | Damaged files go to quarantine, invalid rows are kept apart, repeated files change nothing |
| `payments` | 5 minutes | 15 minutes | A database table | Late payments, because it follows the source's sequence and not a timestamp |
| `customers` | day | 26 hours | Full CSV snapshots | Snapshots that are too small, too old or dated in the future are refused |

### The ideas that carry it

- **Freshness instead of job success.** Every minute asks one question per dataset: is it younger than promised? That
  also catches the job that never started and so never failed.
- **Burn-rate alerts.** 99% fresh minutes in 30 days leaves a budget of 432. An alert fires on how fast the budget is
  being used, so blips stay quiet.
- **One transaction** holds the data, its freshness mark, the check results and the word "success". The dashboard
  cannot call data fresh that was rolled back.
- **Alerts that name the cause.** A stuck run, three failures in a row, a failed quality check and a lost heartbeat
  each have their own alert and their own section in the [runbook](docs/runbook.md).
- **An alarm for the alarm.** One alert always fires. When it stops arriving, the notifier reports that alerting is down.
- **The drills run the production rules.** Nobody waits 69 minutes for a page, so `reliability/timescale.py` divides
  every duration in the production configuration by twelve. CI fails if the two drift apart.

The targets, the alerts and the reasons behind them are in [docs/slo.md](docs/slo.md).

## Quick start

You need Docker with about 2.5 GB of free memory, and [uv](https://docs.astral.sh/uv/) for the drills and tests.

```bash
git clone https://github.com/Nandan-k-s-27/data-pipeline-slo-chaos-lab.git
cd data-pipeline-slo-chaos-lab
docker compose -f compose.yaml -f compose.drill.yaml up -d --build    # drill timing, twelve times faster
uv sync
uv run python -m drills wait-ready                                    # the first start takes a few minutes
```

| What | Where |
|---|---|
| Dashboard | <http://localhost:13000> |
| Alert inbox and runbook | <http://localhost:18090> |
| Airflow | <http://localhost:18088> |
| Prometheus, Alertmanager | <http://localhost:19090>, <http://localhost:19093> |
| PostgreSQL | `localhost:15432`, database `lab`, user and password `lab_admin` |

All ports are open on this machine only. Stop the lab with the same `-f` options and `down`, or `down -v` to delete its
data as well.

### Which files to start with

| Command | Timing | Passwords |
|---|---|---|
| `docker compose -f compose.yaml -f compose.drill.yaml up -d` | 12 times faster, needed for drills | Local defaults |
| `docker compose up -d` | Production | Local defaults |
| `docker compose -f compose.yaml -f compose.prod.yaml up -d` | Production | [Required](#production) |

## Drills

```bash
uv run python -m drills list
uv run python -m drills run kill-mid-load      # break it, wait for the alert, repair it, check the data
uv run python -m drills reconcile              # is every order and payment here, exactly once?
uv run python -m drills report                 # writes the table above from the raw results
```

| Drill | What it does |
|---|---|
| `kill-mid-load` | Kills Airflow when half of a load is written |
| `corrupt-file` | Delivers half a Parquet file |
| `permission-revoked` | Takes the right to insert away from the pipeline |
| `silent-source` | Stops the source, so that every job stays green while no data arrives |
| `alerting-down` | Stops Prometheus, so that no rule can say that anything is wrong |

The runner refuses to start from an unhealthy system, and repairs what it broke even after Ctrl+C. It also
refuses until there are 12 minutes of clean history, because a new Prometheus pages too early. `--min-history 0` skips
that for a quick look.

**A demo in three minutes:** open the dashboard and run
`uv run python -m drills run kill-mid-load --min-history 0 --round demo`. The page arrives in the
[inbox](http://localhost:18090), and its link opens the right section of the runbook. The runner starts Airflow again,
the next run closes the dead one and loads the backlog, and `reconcile` proves that nothing is missing or doubled.

## Configuration

Everything has a working local default. To change something, copy [.env.example](.env.example) to `.env`.

| Variable | Default | Meaning |
|---|---|---|
| `LAB_ADMIN_PASSWORD`, `PIPELINE_PASSWORD`, `SOURCE_PASSWORD`, `EXPORTER_PASSWORD`, `AIRFLOW_DB_PASSWORD` | Local values | One database role per component, each with only the rights it needs |
| `GRAFANA_ADMIN_PASSWORD` | None | Used by `compose.prod.yaml` |
| `NOTIFY_WEBHOOK_URL` | Empty | A Slack-compatible webhook. Empty keeps alerts in the local inbox |
| `RUNBOOK_BASE_URL` | `http://localhost:18090` | Where the links in alerts point |
| `COMPUTE_RATE_USD_PER_HOUR` | `0.35` | Rate of the cost panel |
| `COMPOSE_FILE` | Empty | Saves typing the `-f` options |

Passwords are set when the database is created. To change one later, use `ALTER ROLE` as well.

## Production

```bash
cp .env.example .env      # then replace every password and set NOTIFY_WEBHOOK_URL
docker compose -f compose.yaml -f compose.prod.yaml up -d --build
docker compose -f compose.yaml -f compose.prod.yaml logs airflow | grep "Password for user"
```

**What is in place**

- `compose.prod.yaml` refuses to start without its own passwords and a chat webhook. Airflow and Grafana ask for a login.
- Every long-running service restarts by itself and has a memory limit and a log limit. All but the simulated source
  have a health check.
- The exporter, the notifier and the source run as a normal user, without Linux capabilities, on a read-only file system.
- Least privilege in the database, and no connection strings in the logs.
- Image versions, Python packages and CI actions are pinned.

**What you have to add**

- **Real sources.** The ones here are simulated. Replace `pipelines/simulator.py` and the load modules, or
  [import the runs](#use-it-for-your-own-pipelines) of pipelines that you already have.
- **TLS and access from outside.** The ports are bound to `127.0.0.1`. Put a reverse proxy in front of them, and another
  auth manager into Airflow: the simple one used here is meant for development.
- **A watcher elsewhere.** The heartbeat is checked next to what it watches. A hosted dead man's switch survives the
  loss of the machine.
- **Backups.** For example every night:
  `docker compose exec -T postgres pg_dump -U lab_admin -Fc lab > lab.dump`
- **Room for history.** The run log is never deleted. See [Old runs](docs/runbook.md#old-runs) in the runbook.

**Upgrading.** `db/init` only runs on an empty database. For an existing one, apply the files in `db/migrations` in
order. They are safe to repeat:

```bash
docker compose exec -T postgres psql -U lab_admin lab < db/migrations/001_wider_revenue.sql
```

## Use it for your own pipelines

Adapters import runs from other platforms into the same tables, so the same rules and the same dashboard cover them.
They read `LAB_DSN` and the access data listed by `python -m reliability.adapters --help`.

```bash
uv run python -m reliability.adapters dbt target/run_results.json --pipeline sales
uv run python -m reliability.adapters databricks --job 123=sales --own-runs-only
uv run python -m reliability.adapters adf --job CopyOrders=orders
```

Then add a target for the dataset in `monitoring/prometheus/freshness.rules.yml` and run
`uv run python -m reliability.timescale` to update the drill rules.

A run moves freshness only if it proves that data was built. `dbt test`, `dbt docs generate` and a build with skipped
models do not.

## Development

```bash
uv sync
uv run ruff check . && uv run ruff format --check . && uv run mypy
uv run pytest tests/unit
LAB_TEST_DSN=postgresql://lab_admin:lab_admin@127.0.0.1:15432/lab uv run pytest     # all tests
docker run --rm -v "$PWD/monitoring/prometheus:/p:ro" -w /p --entrypoint promtool \
  prom/prometheus:v3.17.0 test rules freshness.test.yml pipelines.test.yml
```

The integration tests create a database of their own and drop it afterwards.

CI runs all of this on every pull request. It also checks that every alert has a runbook section, that the drill rules
match the production rules and that the production settings refuse missing passwords. Then it starts the whole stack,
kills a job halfway and fails if nobody notices.

| Path | What is in it |
|---|---|
| `pipelines/` | The three loads, their DAGs and the simulated sources |
| `reliability/` | Run log, exporter, notifier, shared checks, time scaling, adapters |
| `monitoring/` | Prometheus rules and their tests, alert routing, dashboard. `drill/` is generated |
| `drills/` | The runner, one file per drill, and the raw results |
| `db/` | Roles and schema, and migrations for existing databases |
| `docs/` | [SLOs](docs/slo.md), [runbook](docs/runbook.md), [postmortems](docs/postmortems/) |
| `tests/` | `unit/` needs nothing, `integration/` needs PostgreSQL |

## Limits

- **The sources are simulated and the readers are invented**, so the freshness targets are examples, not requirements.
- **Drills run twelve times faster than production.** The production times in the table are scaled up, not observed.
- **The adapters have not been run against live accounts.** They are tested with records in the documented format.
- **Freshness is not completeness.** A silent source leaves a dataset fresh and incomplete. Quality checks cover that.
- **The reconciliation covers orders and payments**, not customers, and it does not compare the amounts of orders with
  the source.
- **Blind time is not charged.** While the exporter or Prometheus is down, no minutes are counted as stale.
- **A new Prometheus is jumpy.** Until its windows are full, it pages too early.
- **The cost panel is a model, not a bill.** It multiplies compute time by a configurable rate.

## License

[Apache License 2.0](LICENSE)
