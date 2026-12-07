# Runbook - operating the dashboard and responding to findings

## Daily routine (support / on-call)

1. Open the Overview tab. Production (PROD Warren, PROD Milford) is shown first, then
   Non-production (Test, QA). Red on a Production instance is triaged the same day; Amber within the
   week. Test and QA findings go to the owning team's backlog unless they block a release.
2. Select the instance's tab (or its panel) for every check, the hint and the Red Hat guidance link.
3. Attach `data/checks_latest.csv` (all instances, one row per check) to the incident or change record.

## Common findings

| Check | Likely cause | First steps |
|---|---|---|
| `gateway.reachable` | Instance down, DNS, firewall, proxy or certificate trust problem between the dashboard server and that gateway | `curl -sv https://<aap_url>/api/gateway/v1/status/` from the dashboard server; check the gateway service; other instances are unaffected |
| `gateway.status` / `gateway.token_valid` | A platform service degraded, expired or revoked token | Platform services table; rotate that instance's read token (docs/RBAC.md) |
| `gateway.tls_cert` | Gateway certificate close to expiry | Renew the platform gateway certificate on that instance |
| `gateway.least_privilege` | The token belongs to a superuser | Replace it with a Platform Auditor, scope-read token |
| `controller.heartbeat`, `controller.instances` | Node down, database or Redis problem | Instances and Instance groups tables on the instance tab; controller logs |
| `controller.capacity` | Not enough capacity for the workload | Add execution capacity or rebalance instance groups |
| `controller.event_lag`, `controller.callback_queue` | Callback receiver backlog, slow database | Controller metrics table; database latency, callback receiver CPU |
| `controller.job_success` | Failing templates or one bad execution node | Failed jobs, Top failing job templates and Failures by execution node tables; engage template owners; check credential and inventory sync failures first |
| `controller.pending`, `controller.long_running` | No capacity in the instance group, stuck job | Pending and waiting jobs, Long-running jobs and Instance groups tables; cancel stuck jobs through normal change process |
| `controller.cleanup_jobs` | Cleanup schedules disabled | Re-enable the system job schedules |
| `controller.operator_db_load` | Operator-managed PostgreSQL beyond its recommended envelope | Plan an external database; set `"database": "external"` once moved |
| `eda.*` | Activation restart loops, decision environment pull failures | EDA activations and Failed rulebook processes tables; activation instance logs in the EDA UI |
| `hub.*` | Pulp workers offline, storage full, failing sync tasks | Hub workers and content apps and Hub tasks tables; storage usage |

Comparing tabs helps: the same failure on Test, QA and Production at once is usually shared content
or an external dependency (SCM, credentials, inventory source); a failure on one Production site only
is usually that site's infrastructure.

## Running the dashboard

| Task | Command |
|---|---|
| Run now, all instances | `sudo /opt/aap-health/bin/aap-health-run` or `sudo systemctl start aap-health-dashboard.service` |
| Refresh one instance | `sudo /opt/aap-health/bin/aap-health-run --env prod-milford` |
| Refresh Production only | `sudo /opt/aap-health/bin/aap-health-run --env prod-warren --env prod-milford` |
| Validate config and tokens | `sudo /opt/aap-health/bin/aap-health-run --check-config` |
| Logs | `/var/log/aap-health/aap-health-YYYYMMDD.log` (30 days); with systemd also `journalctl -u aap-health-dashboard` |
| Next scheduled run | cron: `/etc/cron.d/aap-health-dashboard`; systemd: `systemctl list-timers aap-health-dashboard.timer` |
| Add a fifth instance | add an entry to `/etc/aap-health/environments.json`, add `AAP_<NAME>_TOKEN` to the env file, run `--check-config`, then run; a new tab appears automatically |
| Raw collector data for one instance (JSON, writes nothing) | `sudo -u aaphealth bash -c 'set -a; . /etc/aap-health/aap-health.env; cd /opt/aap-health && python3 -B -m collectors -c /etc/aap-health/environments.json -e qa'` (add `--only controller` for one collector) |
| Retire an instance | set `"enabled": false` (its tab disappears on the next run; history is kept) |

Only one run can be active at a time. A cron run that starts while a manual run is still going exits
`4` and changes nothing; the next scheduled run picks up.

## When the dashboard itself fails

| Exit | Meaning | Action |
|---|---|---|
| 0 | every requested instance collected | none |
| 1 | partial: at least one instance or section failed; the site was still written | open the Overview banner "Data collection problems"; usually a token, network or disabled component (`hub_enabled` / `eda_enabled`) |
| 2 | bad config, unknown `--env` name, no instance could be collected, or the `collectors/` folder is missing next to the script | run `--check-config`; read the log; re-run `deploy/install.sh` if `collectors/` is missing |
| 3 | `--fail-on` tripped (only when you pass it) | expected when used for alerting |
| 4 | another run holds the lock | wait; if no run is active, check `/var/www/aap-health/.aap-health.lock` for a stuck PID |

A slow instance cannot block the run: each instance has a time budget
(`settings.instance_time_budget_s`, default 600 s), after which no new request is started for it.
Pages are written atomically, so the web server never serves a half-written page.
