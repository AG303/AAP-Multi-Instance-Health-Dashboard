# Health check catalog

Every check runs once per AAP instance (Test, QA, PROD Warren, PROD Milford, or whatever `environments.json` lists),
using that instance's own URL and read-only token. Every check is an HTTP GET against the AAP API; nothing reads
OpenShift, Kubernetes or Prometheus. The gateway TLS check opens a TLS handshake to the gateway host only.

Severity drives scoring (critical x3, major x2, minor x1) and the status of each instance: Red when any critical
check fails, Amber when any check fails or a critical/major check warns, otherwise Green. Thresholds are the
defaults below and can be overridden globally (`thresholds`) or per instance (`environments[].thresholds`), so
Test and QA can be held to looser limits than Production.

Checks that cannot be evaluated (403/404, component disabled) report `unknown` and are excluded from the score,
so a missing permission never looks like an outage. An instance that does not answer at all gets
`gateway.reachable = fail` (critical, so the instance is Red) and its remaining checks are skipped for that run;
the other instances are unaffected.

## Platform gateway

| Check ID | Title | Severity | Reference |
|---|---|---|---|
| `gateway.latency` | Gateway API response time | minor | [AAP 2.6 - Performance considerations](https://docs.redhat.com/en/documentation/red_hat_ansible_automation_platform/2.6/html-single/performance_considerations_for_operator_environments/index) |
| `gateway.least_privilege` | Dashboard token is read-only (least privilege) | minor |  |
| `gateway.reachable` | AAP API reachable | critical | [AAP 2.6 - Platform gateway OpenAPI (/api/gateway/v1/status/)](https://docs.redhat.com/en/documentation/red_hat_ansible_automation_platform/2.6/configure-con_gw_open_api_specification) |
| `gateway.status` | Gateway status endpoint (all services good) | critical | [AAP 2.6 - Platform gateway OpenAPI (/api/gateway/v1/status/)](https://docs.redhat.com/en/documentation/red_hat_ansible_automation_platform/2.6/configure-con_gw_open_api_specification) |
| `gateway.tls_cert` | Gateway TLS certificate not expiring | major |  |
| `gateway.token` | AAP API token configured (emitted only when the token is missing) | critical |  |
| `gateway.token_file` | Token file protected (emitted only when aap_token_file is group/world readable) | minor |  |
| `gateway.token_valid` | API token valid | critical |  |

## Automation controller

| Check ID | Title | Severity | Reference |
|---|---|---|---|
| `controller.callback_queue` | Redis callback receiver queue | major | [AAP 2.6 - Ensure system health through monitoring (metrics of interest)](https://docs.redhat.com/en/documentation/red_hat_ansible_automation_platform/2.6/observe-ensure_system_health_and_efficiency_through_monitoring) |
| `controller.capacity` | Instance group capacity headroom | major | [AAP 2.6 - Performance considerations](https://docs.redhat.com/en/documentation/red_hat_ansible_automation_platform/2.6/html-single/performance_considerations_for_operator_environments/index) |
| `controller.cleanup_jobs` | Cleanup management jobs scheduled and passing | minor | [AAP 2.6 - Tested deployment models (database limits)](https://docs.redhat.com/en/documentation/red_hat_ansible_automation_platform/2.6/plan-ref_ocp_a_env_a) |
| `controller.event_lag` | Job event processing lag | major | [AAP 2.6 - Ensure system health through monitoring (metrics of interest)](https://docs.redhat.com/en/documentation/red_hat_ansible_automation_platform/2.6/observe-ensure_system_health_and_efficiency_through_monitoring) |
| `controller.health_check_age` | Instance health checks recent | minor | [AAP 2.6 - Planning your cluster (ping, heartbeats, instances)](https://docs.redhat.com/en/documentation/red_hat_ansible_automation_platform/2.6/configure-planning_your_cluster) |
| `controller.heartbeat` | Instance heartbeats current (ping) | critical | [AAP 2.6 - Planning your cluster (ping, heartbeats, instances)](https://docs.redhat.com/en/documentation/red_hat_ansible_automation_platform/2.6/configure-planning_your_cluster) |
| `controller.host_usage` | Managed hosts within subscription | major | [Red Hat AAP life cycle](https://access.redhat.com/support/policy/updates/ansible-automation-platform) |
| `controller.instances` | Instances ready with no health-check errors | critical | [AAP 2.6 - Planning your cluster (ping, heartbeats, instances)](https://docs.redhat.com/en/documentation/red_hat_ansible_automation_platform/2.6/configure-planning_your_cluster) |
| `controller.inventory_sources` | Inventory source syncs healthy | minor | [AAP 2.6 - Ensure system health through monitoring (metrics of interest)](https://docs.redhat.com/en/documentation/red_hat_ansible_automation_platform/2.6/observe-ensure_system_health_and_efficiency_through_monitoring) |
| `controller.job_success` | Job success rate (24h) | major | [AAP 2.6 - Ensure system health through monitoring (metrics of interest)](https://docs.redhat.com/en/documentation/red_hat_ansible_automation_platform/2.6/observe-ensure_system_health_and_efficiency_through_monitoring) |
| `controller.long_running` | No runaway jobs (> 4h) | minor | [AAP 2.6 - Ensure system health through monitoring (metrics of interest)](https://docs.redhat.com/en/documentation/red_hat_ansible_automation_platform/2.6/observe-ensure_system_health_and_efficiency_through_monitoring) |
| `controller.operator_db_load` | Operator-managed database load within limits | major | [AAP 2.6 - Tested deployment models (database limits)](https://docs.redhat.com/en/documentation/red_hat_ansible_automation_platform/2.6/plan-ref_ocp_a_env_a) |
| `controller.pending` | No stuck pending jobs | major | [AAP 2.6 - Planning your cluster (ping, heartbeats, instances)](https://docs.redhat.com/en/documentation/red_hat_ansible_automation_platform/2.6/configure-planning_your_cluster) |
| `controller.projects` | Project syncs healthy | minor | [AAP 2.6 - Ensure system health through monitoring (metrics of interest)](https://docs.redhat.com/en/documentation/red_hat_ansible_automation_platform/2.6/observe-ensure_system_health_and_efficiency_through_monitoring) |
| `controller.schedules` | Schedules firing on time | major | [AAP 2.6 - Ensure system health through monitoring (metrics of interest)](https://docs.redhat.com/en/documentation/red_hat_ansible_automation_platform/2.6/observe-ensure_system_health_and_efficiency_through_monitoring) |
| `controller.subscription` | Subscription valid and compliant | critical | [Red Hat AAP life cycle](https://access.redhat.com/support/policy/updates/ansible-automation-platform) |

## Event-Driven Ansible

| Check ID | Title | Severity | Reference |
|---|---|---|---|
| `eda.activations` | Enabled rulebook activations running | major | [AAP 2.6 - EDA API root (status, activations, instances)](https://docs.redhat.com/en/documentation/red_hat_ansible_automation_platform/2.6/administer-assembly_simplified_event_routing) |
| `eda.failed_instances` | No failed rulebook processes (24h) | minor | [AAP 2.6 - EDA API root (status, activations, instances)](https://docs.redhat.com/en/documentation/red_hat_ansible_automation_platform/2.6/administer-assembly_simplified_event_routing) |
| `eda.projects` | EDA project imports healthy | minor | [AAP 2.6 - EDA API root (status, activations, instances)](https://docs.redhat.com/en/documentation/red_hat_ansible_automation_platform/2.6/administer-assembly_simplified_event_routing) |
| `eda.restarts` | Activations not restart-looping | minor | [AAP 2.6 - EDA API root (status, activations, instances)](https://docs.redhat.com/en/documentation/red_hat_ansible_automation_platform/2.6/administer-assembly_simplified_event_routing) |
| `eda.status` | EDA status endpoint | critical | [AAP 2.6 - EDA API root (status, activations, instances)](https://docs.redhat.com/en/documentation/red_hat_ansible_automation_platform/2.6/administer-assembly_simplified_event_routing) |

## Automation hub

| Check ID | Title | Severity | Reference |
|---|---|---|---|
| `hub.status` | Hub (Pulp) status: workers, content apps, DB, Redis | critical | [AAP 2.6 - Ensure system health through monitoring (metrics of interest)](https://docs.redhat.com/en/documentation/red_hat_ansible_automation_platform/2.6/observe-ensure_system_health_and_efficiency_through_monitoring) |
| `hub.storage` | Hub artifact storage free | major | [AAP 2.6 - Performance considerations](https://docs.redhat.com/en/documentation/red_hat_ansible_automation_platform/2.6/html-single/performance_considerations_for_operator_environments/index) |
| `hub.tasks_failed` | No failed hub tasks (24h) | minor | [AAP 2.6 - Ensure system health through monitoring (metrics of interest)](https://docs.redhat.com/en/documentation/red_hat_ansible_automation_platform/2.6/observe-ensure_system_health_and_efficiency_through_monitoring) |
| `hub.tasks_waiting` | Hub task queue draining | minor | [AAP 2.6 - Ensure system health through monitoring (metrics of interest)](https://docs.redhat.com/en/documentation/red_hat_ansible_automation_platform/2.6/observe-ensure_system_health_and_efficiency_through_monitoring) |

## Default thresholds

| Key | Default |
|---|---|
| `api_latency_warn_ms` | 1500 |
| `api_latency_fail_ms` | 5000 |
| `heartbeat_warn_s` | 300 |
| `heartbeat_fail_s` | 900 |
| `instance_health_check_stale_h` | 24 |
| `capacity_warn_pct` | 80 |
| `capacity_fail_pct` | 95 |
| `job_success_warn_pct` | 95 |
| `job_success_fail_pct` | 85 |
| `job_success_min_jobs` | 10 |
| `pending_warn_min` | 10 |
| `pending_fail_min` | 30 |
| `long_running_h` | 4 |
| `missed_schedule_grace_min` | 60 |
| `event_lag_warn_s` | 10 |
| `event_lag_fail_s` | 60 |
| `callback_queue_warn` | 10000 |
| `callback_queue_fail` | 100000 |
| `license_days_warn` | 60 |
| `license_days_fail` | 14 |
| `host_usage_warn_pct` | 90 |
| `host_usage_fail_pct` | 100 |
| `eda_restart_warn` | 5 |
| `hub_storage_warn_pct` | 80 |
| `hub_storage_fail_pct` | 90 |
| `hub_waiting_task_warn_min` | 30 |
| `cert_warn_days` | 30 |
| `cert_fail_days` | 7 |
| `db_connections_warn_pct` | 80 |
| `db_connections_fail_pct` | 95 |
| `operator_db_max_connections` | 100 |
| `operator_db_max_gb` | 100 |
| `operator_db_max_concurrent_jobs` | 100 |

## Settings

| Key | Default | Meaning |
|---|---|---|
| `minutes_saved_per_job` | `15` | Minutes of manual work one successful job replaces (hours-saved KPI) |
| `active_user_days` | `30` | Window for the active-users metric |
| `max_jobs` | `20000` | Cap on jobs read per run per instance |
| `max_objects` | `20000` | Cap on other list endpoints per run per instance |
| `check_tls_cert` | `true` | Read the gateway certificate expiry |
| `instance_time_budget_s` | `600` | Hard cap on time spent collecting one instance; no new request starts after it |
| `stale_after_h` | `26` | Overview flags an instance whose newest result is older than this |
| `only_tiers` | `[]` | Run only instances of these tiers; empty = every enabled instance |

## Red Hat references

- `aap_cluster`: [AAP 2.6 - Planning your cluster (ping, heartbeats, instances)](https://docs.redhat.com/en/documentation/red_hat_ansible_automation_platform/2.6/configure-planning_your_cluster)
- `aap_monitor`: [AAP 2.6 - Ensure system health through monitoring (metrics of interest)](https://docs.redhat.com/en/documentation/red_hat_ansible_automation_platform/2.6/observe-ensure_system_health_and_efficiency_through_monitoring)
- `aap_metrics`: [AAP 2.6 - Send metrics to system monitoring software](https://docs.redhat.com/en/documentation/red_hat_ansible_automation_platform/2.6/observe-assembly_controller_metrics)
- `aap_gw_status`: [AAP 2.6 - Platform gateway OpenAPI (/api/gateway/v1/status/)](https://docs.redhat.com/en/documentation/red_hat_ansible_automation_platform/2.6/configure-con_gw_open_api_specification)
- `aap_eda_api`: [AAP 2.6 - EDA API root (status, activations, instances)](https://docs.redhat.com/en/documentation/red_hat_ansible_automation_platform/2.6/administer-assembly_simplified_event_routing)
- `aap_topology`: [AAP 2.6 - Tested deployment models (database limits)](https://docs.redhat.com/en/documentation/red_hat_ansible_automation_platform/2.6/plan-ref_ocp_a_env_a)
- `aap_perf`: [AAP 2.6 - Performance considerations](https://docs.redhat.com/en/documentation/red_hat_ansible_automation_platform/2.6/html-single/performance_considerations_for_operator_environments/index)
- `aap_lifecycle`: [Red Hat AAP life cycle](https://access.redhat.com/support/policy/updates/ansible-automation-platform)
