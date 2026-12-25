# Freshness SLOs

## The promise

| Dataset | Loaded every | At most this old | Objective, 30 days | Budget |
|---|---|---|---|---|
| `orders` | 15 minutes | 60 minutes | 99% of minutes | 432 stale minutes |
| `payments` | 5 minutes | 15 minutes | 99% of minutes | 432 stale minutes |
| `customers` | day | 26 hours | 99% of minutes | 432 stale minutes |

The targets are code: [`freshness.rules.yml`](../monitoring/prometheus/freshness.rules.yml).

**How they were chosen.** Each target leaves room for the schedule plus something going wrong once. Orders can miss
three runs and payments two before anybody is affected. Customers has one to two spare hours, because a snapshot can be
an hour old when it is loaded. Its retries are spread over 80 minutes instead of being used up at once. In a real team the number starts with the reader: how old can the data be
before a decision made with it is wrong? These readers are invented, so these numbers are too.

## What is measured

- **Age** is now minus `loaded_through`: the moment up to which the source was read completely, even if it had nothing
  new. The timestamp of the newest row would make every quiet night look like an outage.
- **Every minute** each dataset is fresh or stale. The SLI is the share of fresh minutes.
- `loaded_through` is committed together with the data. A rolled-back load cannot look fresh.
- **Freshness is not completeness.** A silent source or a quarantined file leaves a dataset fresh and incomplete. The
  quality checks cover that.

## The alerts

| Alert | Fires when | Response |
|---|---|---|
| `FreshnessBudgetFastBurn` | burn rate 14.4 over 1 h, or 6 over 6 h | page |
| `FreshnessBudgetSlowBurn` | burn rate 1 over 3 days | ticket |
| `FreshnessMetricMissing` | no signal for 5 minutes | page |
| `PipelineRunStuck` | a run takes over three times its usual duration, for 5 minutes | page |
| `PipelineFailing` | three failed runs in a row | page |
| `QualityCheckFailing` | an `error` check fails, or a `warn` check | page, or ticket |
| `HeartbeatLost` | the always-firing `Watchdog` stops arriving for 5 minutes | page |

A page means that a person is needed now. Everything else is a ticket.

`PipelineRunStuck`, `PipelineFailing` and `QualityCheckFailing` keep firing for 10 minutes after their cause is gone. Without that, a dead
exporter would announce every open problem as resolved, five minutes before `FreshnessMetricMissing` says otherwise.

**The target sets the floor.** A stalled `orders` load pages 60 minutes plus about 9 minutes after it stopped: it has
to become stale first, and then burn 2% of the budget. The cause alerts are there because of that floor, and the
freshness alerts stay because no list of causes is complete.

## When the budget is used up

1. No changes to that pipeline except those that make it more reliable.
2. The biggest consumer of the budget gets a postmortem, if it does not have one.
3. Work resumes when the 30-day budget is positive again, or when the target turns out to be wrong and is changed here
   in a reviewed commit.

## Is an alert worth having?

An alert that needs no action is a bug. Once a week, count what fired:

```promql
sum by (alertname) (count_over_time(
  (ALERTS{alertstate="firing"} unless ALERTS{alertstate="firing"} offset 1m)[7d:1m]
))
```

The notifier keeps every notification at <http://localhost:18090>. For each one, ask what somebody did because of it.
If the answer is "nothing" twice, change the rule.

## Known limits

- **A new Prometheus is jumpy.** Until a window is full, a few bad minutes are a large share of it. With one hour of
  history, the 6-hour rule fires after 4 stale minutes instead of 22. The drill runner waits for enough history.
- **A scrape reads the whole run history.** With 140,000 runs, about a year, it takes one to two seconds. It gives up
  after 2.5, so [delete old runs](runbook.md#old-runs) before that.
- **Blind time is not charged.** While the exporter or Prometheus is down, no minutes are counted as stale.
