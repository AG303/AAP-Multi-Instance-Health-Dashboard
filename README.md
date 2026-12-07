# AAP 2.6 Multi-Instance Health Dashboard

One Python script checks four independent Ansible Automation Platform 2.6 instances (Test, QA,
PROD Warren and PROD Milford), each with its own URL and its own read-only token, and publishes one
static site on one web server. It runs from cron or a systemd timer, or by hand at any time. It is AAP
only: no OpenShift or Kubernetes access is needed or used.

The repository is completely self-contained. Every metric is gathered by the collectors in
`collectors/`, which run automatically each time `aap_health_dashboard.py` runs. Nothing else has to
be cloned or installed: no other repository, project or third-party Python package.

## Overview tab

![Overview tab of the AAP 2.6 Multi-Instance Health Dashboard](docs/img/overview.png)

The Overview tab, generated from the test mock (62 days of history, version 3.1.0). The tab bar has
one tab per instance with its current status dot; below it are the summary cards, Production and
Non-production instance panels, the scorecard, KPIs vs target, trend charts with one line per
instance, and open issues across all instances.

## Instance tab

![QA instance tab with the check list, trends and diagnostics tables](docs/img/instance.png)

The QA instance tab (degraded in the mock): status chips, KPI cards, component summary, every check
with its hint and Red Hat guidance link, 62-day trends, and at the bottom the diagnostics tables
gathered by `collectors/` - platform services, long-running jobs, failed jobs with execution node
and explanation, failures by node, failed rulebook processes, hub tasks and the collectors that ran.
Tables are collapsible; empty ones stay closed.

## Features

- **One script, many instances.** `aap_health_dashboard.py` (Python 3.9+, standard library only)
  collects every instance in parallel. Each instance has a time budget, so one slow or unreachable
  instance never blocks the others.
- **One tab per instance.** The tab bar shows Overview, Test, QA, PROD Warren and PROD Milford, each with
  its current status dot. The Overview groups Production and Non-production and has the scorecard,
  KPIs vs target, trend charts with one line per instance, and the open issues list.
- **33 checks** across platform gateway, automation controller, Event-Driven Ansible and automation hub,
  with Red Hat guidance links (docs/CHECKS.md). New in this version: AAP API reachable, gateway
  TLS certificate expiry, and token file permissions.
- **Self-contained collectors.** `collectors/gateway.py`, `controller.py`, `eda.py` and `hub.py`
  gather every metric and diagnostic table for every instance on each run. They can also be run on
  their own (`python3 -m collectors`, raw JSON). See [Standalone](#standalone).
- **Diagnostics on every instance tab.** Platform services, instances and instance groups, pending and
  long-running jobs, failed jobs with execution node and explanation, failures by node, controller
  metrics, EDA activations and failed rulebook processes, hub workers and tasks, and which
  collectors ran.
- **Read-only.** GET requests only; one Platform Auditor token with scope Read per instance
  (docs/RBAC.md). Tokens are never logged or published.
- **Partial refreshes.** `--env prod-warren` refreshes one instance and keeps the others' last results;
  stale results are flagged.
- **Safe to schedule.** Lock file (an overlapping run exits 4), atomic page writes, daily log files,
  clear exit codes.
- **History.** Daily snapshots, `history.json`, `data/latest.json` and `data/checks_latest.csv`.

## Quick start (RHEL 9 / any systemd Linux)

```bash
unzip aap26-multi-instance-health-dashboard.zip && cd aap26-multi-instance-health-dashboard
sudo ./deploy/install.sh --scheduler cron --web nginx      # or --scheduler systemd, --web apache
sudo vi /etc/aap-health/environments.json                   # set the four aap_url values
sudo vi /etc/aap-health/aap-health.env                      # set AAP_TEST_TOKEN, AAP_QA_TOKEN, AAP_PROD_WARREN_TOKEN, AAP_PROD_MILFORD_TOKEN
sudo /opt/aap-health/bin/aap-health-run --check-config      # validates config and token sources
sudo /opt/aap-health/bin/aap-health-run                     # first run
# browse to https://<server>/  (nginx) or https://<server>/aap-health/ (Apache)
```

The schedule is 23:00 America/Chicago every night (`deploy/cron/aap-health-dashboard.cron` or
`deploy/systemd/aap-health-dashboard.timer`), with an optional hourly Production refresh line in the
cron file. Run it at any time with `sudo /opt/aap-health/bin/aap-health-run [--env NAME]` or
`sudo systemctl start aap-health-dashboard.service`. See docs/RUNBOOK.md.

Without installing anything:

```bash
export AAP_TEST_TOKEN=... AAP_QA_TOKEN=... AAP_PROD_WARREN_TOKEN=... AAP_PROD_MILFORD_TOKEN=...
cp environments.example.json environments.json && vi environments.json
python3 aap_health_dashboard.py -c environments.json -o ./site --serve 8080
```

## Layout

| Path | Purpose |
|---|---|
| `aap_health_dashboard.py` | entry point: config, scheduling, scoring and site generator; runs the collectors |
| `collectors/common.py` | GET-only HTTP client, token lookup, Prometheus parser, shared helpers |
| `collectors/gateway.py` | platform gateway: reachability, status, latency, token, least privilege, TLS, users |
| `collectors/controller.py` | automation controller: cluster, capacity, metrics, database load, jobs, content, license |
| `collectors/eda.py` | Event-Driven Ansible: status, activations, rulebook processes, projects |
| `collectors/hub.py` | automation hub: Pulp status, storage, workers, tasks, content |
| `collectors/__main__.py` | `python3 -m collectors`: run collectors on their own and print JSON |
| `environments.example.json` | four-instance config template |
| `bin/aap-health-run` | wrapper used by cron/systemd: runs as `aaphealth`, loads the env file, writes the daily log |
| `deploy/install.sh` | idempotent installer (`--scheduler cron|systemd|none`, `--web nginx|apache`, `--user`) |
| `deploy/cron/`, `deploy/systemd/` | nightly schedule (cron file, or service plus timer) |
| `deploy/web/` | nginx and Apache snippets: TLS, source IP allow list, security headers, no caching |
| `deploy/aap-health.env.example` | token and proxy variables |
| `docs/` | CHECKS, KPIS, RBAC, RUNBOOK |
| `tests/` | mock AAP (four instances), end-to-end test, standalone test |

Installed paths: code in `/opt/aap-health` (`aap_health_dashboard.py`, `collectors/`, `bin/`), config and tokens in `/etc/aap-health` (0750, env file 0600),
site in `/var/www/aap-health`, logs in `/var/log/aap-health`.

Site layout: `index.html` (Overview), `env/<name>.html` (one tab per instance), `history.json`,
`data/latest.json`, `data/checks_latest.csv`, `data/snapshots/<date>.json`.

## Standalone

`aap_health_dashboard.py` imports the `collectors` package from the folder it sits in, so it works
from any working directory, from cron or systemd and under `python3 -I`. Each run executes, per
instance:

1. `collectors/gateway.py` - always first; if the gateway cannot be reached, the other collectors
   are skipped and the instance is reported Red (other instances are unaffected).
2. `collectors/controller.py`
3. `collectors/eda.py` (skipped when `"eda_enabled": false`)
4. `collectors/hub.py` (skipped when `"hub_enabled": false`)

The "Collectors run" table on each instance tab, `--check-config` and `data/latest.json` show what
ran. To read raw data for one instance without writing a site (same config and token lookup):

```bash
cd /opt/aap-health      # or the repository folder
python3 -B -m collectors -c /etc/aap-health/environments.json -e qa
python3 -B -m collectors -c /etc/aap-health/environments.json -e prod-warren --only controller
```

If `collectors/` is missing next to the script, it exits 2 with a clear message.
`deploy/install.sh` installs the package and runs a start-up self-check.
`tests/test_standalone.py` proves this:

- every import is from the standard library or this repository;
- no file references scripts or paths from other repositories or projects;
- only `aap_health_dashboard.py` and `collectors/` are copied to an empty directory and run with
  `python3 -I` and a minimal environment against all four mock instances.

## Configuration

Top level: `dashboard_title`, `report_tz`, `redact`, `kpi_targets`, `thresholds` (global defaults),
`settings`, `environments`.

Per instance (`environments[]`):

| Key | Default | Meaning |
|---|---|---|
| `name` | required | short id used in `--env`, file names and the token variable |
| `label` | `name` | tab and panel title |
| `tier` | `name` | `prod`/`production` group under Production; anything else under Non-production |
| `site` | none | data center or location shown on the panel (Warren, Milford) |
| `enabled` | `true` | `false` removes the tab without deleting history |
| `aap_url` | required | platform gateway URL, for example `https://aap-prod-warren.example.com` |
| `aap_token_env` | `AAP_<NAME>_TOKEN` | variable holding the token (dashes become underscores) |
| `aap_token_file` | none | file holding the token (mode 0600); takes precedence over the variable |
| `verify_tls` / `ca_bundle` | `true` / system | TLS verification and an optional internal CA bundle |
| `database` | `operator-managed` | `external` or `installer-managed` make the operator DB envelope check informational |
| `eda_enabled` / `hub_enabled` | `true` | set `false` when the component is not installed |
| `thresholds` | global | per-instance overrides (Test and QA use looser ones in the example) |
| `timeout` / `retries` | 30 / 2 | per request |
| `time_budget_s` | `settings.instance_time_budget_s` (600) | cap on time spent on this instance |
| `gateway_prefix`, `controller_prefix`, `eda_prefix`, `hub_prefix` | AAP 2.6 defaults | API path prefixes |

`settings`: `only_tiers`, `minutes_saved_per_job`, `check_tls_cert`, `instance_time_budget_s`,
`stale_after_h`, `active_user_days`, `max_jobs`, `max_objects`.

Command line: `-c/--config` (or `AAP_HEALTH_CONFIG`), `-o/--out` (or `AAP_HEALTH_OUT`), `-e/--env`
(repeatable), `--check-config`, `--workers`, `--lock-file`, `--redact`, `--fail-on fail|warn`,
`--chart-days`, `--keep-days`, `--as-of`, `--serve PORT`, `-q`.

Exit codes: 0 all collected, 1 partial, 2 bad config or nothing collected, 3 `--fail-on` tripped,
4 another run holds the lock.

## Testing

```bash
bash tests/make_certs.sh                                   # self-signed certs for the mock (one time)
python3 tests/seed_history.py --days 60 --out /tmp/aap-health-site
python3 tests/test_standalone.py                           # self-contained install proof
python3 -m http.server -d /tmp/aap-health-site 8080        # browse the generated site
```

The test starts a mock AAP that serves four instances with different behaviour (Test uses a
superuser token and has no hub, QA is degraded with a near-expiry certificate, both Production
instances are healthy), each accepting only its own token. It builds 60 days of history and then
checks every token source, a single-instance refresh, a Milford outage (Red), the lock (exit 4),
`--check-config` with a missing token, that non-GET requests are never sent, and that the site has
five tabs and no OpenShift content. CI (`.github/workflows/ci.yml`) runs pyflakes, both tests and
`bash -n` on Python 3.10 and 3.12.

## Changes in 3.1.0

- Collection moved from the single script into the `collectors/` package in this repository
  (gateway, controller, EDA, hub). Statuses, scores and checks are unchanged.
- New diagnostics tables on every instance tab (see Features). Each check hint points to the
  matching table on the instance tab instead of outside scripts.
- `python3 -m collectors` runs collectors on their own; `--check-config` lists the collectors.
- `tests/test_standalone.py` and a CI step prove the repository needs nothing else.
- `deploy/install.sh` installs `collectors/` and self-checks; `bin/aap-health-run` never writes
  bytecode into the root-owned app folder.

## Changes from the AAP 2.6 Health Dashboard (v2)

| v2 | This version |
|---|---|
| AAP and OpenShift, two scripts plus a shared core | AAP only, one self-contained repository (script plus its own collectors) |
| Production only, GitHub Actions and Pages | any number of instances (four configured), one web server, cron or systemd |
| one token variable for all environments | one token per instance, from a file or variable |
| all environments on one page | Overview tab plus one tab per instance with status dots |
| — | AAP API reachable, TLS certificate and token file checks; partial refresh; stale flags; lock; `--check-config` |
