# Pipeline Reliability Lab: Freshness SLOs, Alerts and Chaos Drills

Anyone can show a pipeline that works today. This repository shows what happens when it stops working, with
timestamps.

Three small pipelines promise how fresh their data will be. Prometheus raises an alert when a promise is at risk.
Then a drill runner breaks the system on purpose, five different ways, and measures how long it takes until somebody
would know and until the data is right again.

## What was measured

<!-- drills:start -->
| Drill | Round | Detected after | By | Recovered after | Rows lost | Duplicates | What changed afterwards |
|---|---|---|---|---|---|---|---|
| 2. Corrupt file | before | 299 s (about 60 min in production) | `FreshnessBudgetFastBurn` | 329 s | 0 | 0 | Damaged files are quarantined, and the check fails until a good copy has loaded |
| 3. Permission revoked | before | 107 s (about 21 min in production) | `FreshnessBudgetFastBurn` | 156 s | 0 | 0 | New alert: three failed runs in a row, with the error type in the text |
<!-- drills:end -->

Two of the five drills have recorded results so far, both from the first round, before the changes in the last column.
Drills 1, 4 and 5 have no recorded result yet, and no drill has been repeated in an "after" round, so the effect of
those changes is not measured yet.

- **One bad file stopped everything behind it.** While `orders_00000097.parquet` was broken, 12 healthy files arrived
  and none of them was loaded.
- **A lost permission was only visible as old data.** The latest run had failed with `InsufficientPrivilege` and 129 payments
  piled up, but the alert that fired was about freshness and did not name the cause.
- **Nothing was lost or doubled** in either drill once the fault was repaired.

The raw results are in [`drills/results/drills.jsonl`](drills/results/drills.jsonl).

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

**The ideas that carry it**

- **Freshness instead of job success.** Every minute asks one question per dataset: is it younger than promised? That
  also catches the job that never started and so never failed.
- **Burn-rate alerts.** 99% fresh minutes in 30 days leaves a budget of 432. An alert fires on how fast the budget is
  being used, so blips stay quiet. See [docs/slo.md](docs/slo.md).
- **One transaction** holds the data, its freshness mark, the check results and the word "success". The dashboard
  cannot call data fresh that was rolled back.
- **The drills run the production rules.** Nobody waits 69 minutes for a page, so `reliability/timescale.py` divides
  every duration in the production configuration by twelve. CI fails if the two drift apart.
- **Alerts are tested like code**, and CI fails if one has no runbook section.

## Run it

You need Docker with about 2.5 GB of free memory, and [uv](https://docs.astral.sh/uv/) for the drills.

```bash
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

`docker compose up -d` without the second file gives production timing. Alerts also go to a chat if `.env` has a
Slack-compatible `NOTIFY_WEBHOOK_URL`; see [.env.example](.env.example).

### Run a drill

```bash
uv run python -m drills list
uv run python -m drills run kill-mid-load --min-history 0
uv run python -m drills reconcile        # is every row the source ever produced here, exactly once?
uv run python -m drills report           # writes the table above
```

The runner refuses to start from an unhealthy system. By default it also waits for 12 minutes of clean history,
because a new Prometheus pages too early.

### Run the tests

```bash
uv run pytest tests/unit
LAB_TEST_DSN=postgresql://lab_admin:lab_admin@127.0.0.1:15432/lab uv run pytest tests/integration
docker run --rm -v "$PWD/monitoring/prometheus:/p:ro" -w /p --entrypoint promtool \
  prom/prometheus:v3.17.0 test rules freshness.test.yml pipelines.test.yml
```

The integration tests create a database of their own and drop it afterwards.

## Three-minute demo

1. Open the dashboard. Everything is fresh.
2. `uv run python -m drills run kill-mid-load --min-history 0` kills Airflow with half a load written.
3. The page arrives in the [inbox](http://localhost:18090). Its link opens the right section of the runbook.
4. The runner starts Airflow again. The next run closes the dead one and loads the backlog.
5. `uv run python -m drills reconcile` proves that nothing is missing or doubled.
6. Read the [postmortem](docs/postmortems/) and the change that it led to.

## Point it at your own pipelines

Adapters import runs from other platforms into the same tables, so the same rules and dashboard cover them:

```bash
python -m reliability.adapters dbt target/run_results.json --pipeline sales
python -m reliability.adapters databricks --job 123=sales --own-runs-only
python -m reliability.adapters adf --job CopyOrders=orders
```

Then add a target for the dataset in `monitoring/prometheus/freshness.rules.yml` and run
`python -m reliability.timescale`.

## Layout

| Path | What is in it |
|---|---|
| `pipelines/` | The three loads, their DAGs and the simulated sources |
| `reliability/` | Run log, exporter, notifier, shared checks, time scaling, adapters |
| `monitoring/` | Prometheus rules and their tests, alert routing, dashboard. `drill/` is generated |
| `drills/` | The runner, one file per drill, and the raw results |
| `docs/` | [SLOs](docs/slo.md), [runbook](docs/runbook.md), [postmortems](docs/postmortems/) |

## Limits

- **The results are incomplete.** See [What was measured](#what-was-measured).
- **The sources are simulated and the readers are invented**, so the freshness targets are examples, not requirements.
- **Drills run twelve times faster than production.** The production times in the table are scaled up, not observed.
- **A new Prometheus is jumpy.** Until its windows are full, it pages too early.
- **Blind time is not charged.** While the exporter or Prometheus is down, no minutes are counted as stale.
- **Freshness is not completeness.** A silent source leaves a dataset fresh and incomplete. Quality checks cover that.
- **The cost panel is a model, not a bill.** It multiplies compute time by a configurable rate.
