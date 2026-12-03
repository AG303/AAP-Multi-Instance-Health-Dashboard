# KPI definitions

One site, one script, every AAP instance:

| Page | Audience | Content |
|---|---|---|
| `index.html` (Overview tab) | managers, on-call leads | Production and Non-production status, one panel per instance, scorecard, KPIs vs target per instance, trend charts with one line per instance, open issues across all instances (Production first) |
| `env/<name>.html` (one tab per instance: Test, QA, PROD Warren, PROD Milford) | platform engineers and support | every check for that instance with Red Hat guidance links, component tiles, trends, instance / instance group / EDA tables |

Every page carries the same tab bar (Overview plus one tab per instance with its current status dot), so
any instance is one click away. Targets come from `kpi_targets` in the config (defaults below) and apply
to every instance; per-instance `thresholds` change how each check is graded, not the targets.

## Shared definitions

| KPI | Definition | Default target |
|---|---|---|
| Status (RAG) | Red: any critical check fails (including "AAP API reachable"). Amber: any check fails, or a critical/major check warns. Green: otherwise. | Green |
| Production instances (green / amber / red) | Count of instances whose tier is `prod`/`production` in each status | all green |
| Health score | Weighted share of evaluated checks passing: ok = 1, warn = 0.5, fail = 0; weights critical 3, major 2, minor 1. `unknown` checks are excluded. | >= 90 |
| Average health score, all instances | Mean of the instance scores | >= 90 |
| Green days, last 30 | Share of the last 30 recorded days the instance was Green | >= 90% |
| Open critical issues, Production | Critical checks failing on Production instances (all instances in the subtitle) | 0 |

## Per-instance KPIs

| KPI | Definition | Default target | Why it matters |
|---|---|---|---|
| Job success rate, 24h and 30d | successful / (successful + failed + error); canceled jobs excluded. The overview card pools all instances. | >= 95% | Automation reliability seen by consumers |
| Jobs run, 24h and 30d | Finished controller jobs in the window | trend | Adoption and demand |
| Estimated hours saved, 30d | successful jobs x `minutes_saved_per_job` / 60 | trend | Business value (an estimate) |
| Peak capacity used | Highest non-container instance group consumed/total capacity | <= 80% | Early warning for scaling |
| Managed hosts / licensed | Subscription host usage | under license | Compliance and renewal planning |
| Subscription days left | Days until the subscription on that instance expires | >= 60 | Renewal lead time |
| Gateway certificate days left | Days until the platform gateway's TLS certificate expires | >= 30 | Avoids certificate outages |
| Active users, 30d | Gateway users with a login in the last 30 days | trend | Adoption |
| EDA activations running / enabled; rules fired 24h | Event-Driven Ansible usage and health | all enabled running | Event-driven coverage |
| Hub storage used | Pulp storage used | <= 80% | Content growth |

Instance pages add: API latency per service, job duration (average, p95), pending jobs, job event lag,
Redis callback queue, controller database connections, EDA and hub task trends, instance and instance
group tables, top failing templates, launch types and EDA activations.

## Freshness

Each instance panel and the scorecard show when that instance was last collected. A run with `--env`
refreshes only the named instances; the others keep their previous result. Any instance whose newest
result is older than `settings.stale_after_h` (default 26 h) gets a "stale" pill and is listed in a
banner at the top of the overview. History (`history.json`) records one entry per instance per day; the
last run of the day wins.

## Reading the trends

- Compare PROD Warren and PROD Milford: the same workload on both sites should give similar job
  success, duration and capacity lines. A gap that opens on one site points to that site's
  infrastructure (execution nodes, database, network), not to content.
- A failure that appears first on Test or QA and then on Production is usually a content or
  collection change being promoted; check the "Top failing job templates" table on each instance tab.
- A falling health score with stable job success usually means drift (subscription, certificate, hub
  storage, schedules) before users notice. Look at the open issues table.
- Rising p95 duration or pending jobs with flat volume points to capacity problems; compare
  capacity used and the instance table.
