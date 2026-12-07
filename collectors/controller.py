"""collectors/controller.py - automation controller collector.

Checks: ping heartbeats, instance health and health-check age, instance group capacity, job event
lag and Redis callback queue (/metrics/), operator-managed database load, 24h job success,
pending and long-running jobs, project / inventory source syncs, missed schedules, cleanup
management jobs, subscription and managed-host usage.
Diagnostics: instances, instance groups, pending and waiting jobs, long-running jobs, failed jobs
(24h) and failure analysis by template, callback receiver and dispatcher metrics, launch types.

Standalone:  python3 -m collectors -c environments.json -e qa --only controller
"""
import math
import re
import statistics
from collections import Counter, defaultdict
from datetime import timedelta

from .common import (ApiError, Collector, grade_high, grade_low, iso, num, parse_dt, pct, percentile,
                     prom_metrics, short)


class ControllerCollector(Collector):
    name = "controller"
    title = "Automation controller"

    def run(self):
        self.section("controller", "controller cluster and capacity", self.controller_cluster)
        self.section("controller", "controller metrics endpoint", self.controller_metrics)
        self.section("controller", "operator database load", self.controller_db_load)
        self.section("controller", "controller jobs", self.controller_jobs)
        self.section("controller", "controller content and schedules", self.controller_content)
        self.section("controller", "controller subscription", self.controller_license)

    def controller_cluster(self):
        t, a, c = self.t, self.aap, self.ctl
        ping, ms = a.get(c + "/ping/")
        self.m("ctl.latency_ms", ms)
        self.info["controller_version"] = ping.get("version")
        self.info["controller_ha"] = ping.get("ha")
        hb_bad, ages = [], []
        for inst in ping.get("instances") or []:
            hb = parse_dt(inst.get("heartbeat"))
            age = (self.now - hb).total_seconds() if hb else None
            if age is not None:
                ages.append(age)
            if inst.get("node_type") in ("control", "hybrid", "execution") and (
                    age is None or age >= t["heartbeat_warn_s"]):
                hb_bad.append("%s (%s)" % (inst.get("node"), "no heartbeat" if age is None else "%ds" % age))
        oldest = max(ages) if ages else None
        st = "ok" if not hb_bad else grade_high(oldest or 10 ** 9, t["heartbeat_warn_s"], t["heartbeat_fail_s"])
        self.add("controller.heartbeat", "controller", "Instance heartbeats current (ping)", st,
                 "%d instances" % len(ping.get("instances") or []), "; ".join(hb_bad) or
                 "oldest heartbeat %ss" % (int(oldest) if oldest is not None else "n/a"),
                 "Stale heartbeat = node lost; see 'Instances' on this tab and check the controller services on that node", "critical", "aap_cluster")

        insts = list(a.iter(c + "/instances/", max_items=2000))
        bad, stale, errors_ = [], [], []
        enabled = [i for i in insts if i.get("enabled", True) and i.get("node_type") != "hop"]
        for i in enabled:
            state = i.get("node_state") or "ready"
            if state not in ("ready", "installed", "provisioning"):
                bad.append("%s=%s" % (i.get("hostname"), state))
            if i.get("errors"):
                errors_.append("%s: %s" % (i.get("hostname"), short(i.get("errors"), 120)))
            lhc = parse_dt(i.get("last_health_check"))
            if lhc and (self.now - lhc).total_seconds() > t["instance_health_check_stale_h"] * 3600:
                stale.append(i.get("hostname"))
        self.m("ctl.instances", len(enabled))
        self.m("ctl.instances_unhealthy", len(bad) + len(errors_))
        self.add("controller.instances", "controller", "Instances ready with no health-check errors",
                 "fail" if (bad or errors_) else "ok", "%d/%d ready" % (len(enabled) - len(bad), len(enabled)),
                 "; ".join(bad + errors_) or "all enabled instances ready",
                 "See 'Instances' on this tab for the failing node and its health-check error",
                 "critical", "aap_cluster")
        self.add("controller.health_check_age", "controller", "Instance health checks recent",
                 "warn" if stale else "ok", "%d stale" % len(stale), ", ".join(stale[:10]) or
                 "all checked within %sh" % t["instance_health_check_stale_h"],
                 "Health checks run automatically; a stale one points at a stuck dispatcher", "minor",
                 "aap_cluster")
        jobs_running = sum(int(i.get("jobs_running") or 0) for i in insts)
        self.m("ctl.jobs_running", jobs_running)
        self.details["instances"] = [
            {"hostname": i.get("hostname"), "type": i.get("node_type"), "state": i.get("node_state"),
             "enabled": i.get("enabled"), "capacity": i.get("capacity"),
             "used": i.get("consumed_capacity"), "remaining_pct": i.get("percent_capacity_remaining"),
             "jobs_running": i.get("jobs_running"), "version": i.get("version"),
             "last_health_check": i.get("last_health_check")} for i in insts[:200]]

        groups = list(a.iter(c + "/instance_groups/", max_items=500))
        worst_pct, rows = None, []
        for g in groups:
            cap = g.get("capacity") or 0
            used = g.get("consumed_capacity") or 0
            used_pct = pct(used, cap) if cap else None
            if g.get("percent_capacity_remaining") is not None and cap:
                used_pct = round(100 - float(g["percent_capacity_remaining"]), 1)
            rows.append({"name": g.get("name"), "container_group": g.get("is_container_group"),
                         "capacity": cap, "used": used, "used_pct": used_pct,
                         "running": g.get("jobs_running"), "instances": g.get("instances")})
            if not g.get("is_container_group") and used_pct is not None:
                worst_pct = used_pct if worst_pct is None else max(worst_pct, used_pct)
        self.details["instance_groups"] = rows
        self.m("ctl.capacity_used_pct", worst_pct)
        self.add("controller.capacity", "controller", "Instance group capacity headroom",
                 grade_high(worst_pct, t["capacity_warn_pct"], t["capacity_fail_pct"]),
                 "%s%% used" % worst_pct if worst_pct is not None else "n/a",
                 "Highest non-container instance group. Container groups are not capacity bound.",
                 "Add control or execution capacity, or rebalance instance groups; "
                 "see 'Instance groups' on this tab", "major", "aap_perf")

    def controller_metrics(self):
        t = self.t
        text = self.aap.text(self.ctl + "/metrics/")
        pm = prom_metrics(text)

        def mx(name):
            vals = [v for _, v in pm.get(name, []) if not math.isnan(v)]
            return max(vals) if vals else None

        def sm(name):
            vals = [v for _, v in pm.get(name, []) if not math.isnan(v)]
            return sum(vals) if vals else None
        lag = mx("callback_receiver_event_processing_avg_seconds")
        queue = mx("callback_receiver_events_queue_size_redis")
        dbc = sm("awx_database_connections_total")
        self.m("ctl.event_lag_s", lag)
        self.m("ctl.callback_queue", queue)
        self.m("ctl.db_connections", dbc)
        self.m("ctl.sessions", sm("awx_sessions_total"))
        self.m("ctl.remaining_capacity", sm("awx_instance_remaining_capacity"))
        self.m("ctl.pending_metric", sm("awx_pending_jobs_total"))
        self.add("controller.event_lag", "controller", "Job event processing lag",
                 grade_high(lag, t["event_lag_warn_s"], t["event_lag_fail_s"]),
                 "%.2f s" % lag if lag is not None else "n/a",
                 "callback_receiver_event_processing_avg_seconds. Red Hat: a large number means high "
                 "lag; job output lags behind the job.",
                 "Add task capacity / callback receiver workers; reduce verbosity", "major", "aap_monitor")
        self.add("controller.callback_queue", "controller", "Redis callback receiver queue",
                 grade_high(queue, t["callback_queue_warn"], t["callback_queue_fail"]),
                 "%d events" % queue if queue is not None else "n/a",
                 "callback_receiver_events_queue_size_redis. Red Hat: a large queue risks Redis "
                 "running out of memory.",
                 "Check Redis memory and the callback receiver; see 'Controller metrics' on this tab",
                 "major", "aap_monitor")
        self.info["metrics_series"] = len(pm)
        # Diagnostics: every callback receiver, dispatcher, database and capacity metric the
        # controller exports, summed per metric (one row each) - replaces a separate checker script.
        rows = []
        for name in sorted(pm):
            if re.match(r"^(callback_receiver_|dispatcher_|awx_database_|awx_instance_|awx_pending_|"
                        r"awx_running_|awx_sessions_|awx_status_|subsystem_metrics_pipe_)", name):
                vals = [v for _, v in pm[name] if not math.isnan(v)]
                if vals:
                    rows.append({"metric": name, "series": len(vals), "max": max(vals), "sum": sum(vals)})
        self.details["controller_metrics"] = rows[:80]

    def controller_db_load(self):
        """Red Hat: the operator-deployed PostgreSQL is sized for max_connections 100 and up to
        100 concurrent jobs. Set "database": "external" (or "installer-managed") for instances
        that do not use the operator-deployed database; the check is then informational."""
        t = self.t
        mode = self.env.get("database", "operator-managed")
        if mode != "operator-managed":
            self.add("controller.operator_db_load", "controller", "Operator-managed database load within limits",
                     "ok", "%s database" % mode, "environments.json: database = %s" % mode, "", "minor",
                     "aap_topology")
            return
        reasons = []
        conns = self.metrics.get("ctl.db_connections")
        if conns is not None:
            p_ = pct(conns, t["operator_db_max_connections"])
            self.m("ctl.db_connections_pct", p_)
            if p_ >= t["db_connections_warn_pct"]:
                reasons.append("controller DB connections %d of %d" % (conns, t["operator_db_max_connections"]))
        cap = sum(int(r.get("capacity") or 0) for r in self.details.get("instance_groups") or []
                  if not r.get("container_group"))
        self.m("ctl.capacity_total", cap)
        if cap > t["operator_db_max_concurrent_jobs"]:
            reasons.append("controller capacity %d > %d concurrent jobs" % (cap, t["operator_db_max_concurrent_jobs"]))
        self.add("controller.operator_db_load", "controller", "Operator-managed database load within limits",
                 "warn" if reasons else "ok", "%s connections" % num(conns) if conns is not None else "n/a",
                 "; ".join(reasons) or "max_connections 100 and 100 concurrent jobs not exceeded",
                 "Red Hat: move to an external PostgreSQL when a limit is exceeded. Set \"database\": \"external\" "
                 "in environments.json when it already is.", "major", "aap_topology")

    def controller_jobs(self):
        t, a, c = self.t, self.aap, self.ctl
        s24, s30 = iso(self.since24), iso(self.since30)
        statuses = Counter()
        durations, launch = [], Counter()
        fail_by_tpl = Counter()
        failed_rows, fail_nodes = [], Counter()
        for j in a.iter(c + "/jobs/", {"finished__gt": s24, "order_by": "-finished"},
                        max_items=self.s["max_jobs"]):
            statuses[j.get("status")] += 1
            if j.get("elapsed") is not None:
                durations.append(float(j["elapsed"]))
            launch[j.get("launch_type") or "unknown"] += 1
            if j.get("status") in ("failed", "error"):
                fail_by_tpl[j.get("name") or "unknown"] += 1
                fail_nodes[j.get("execution_node") or "n/a"] += 1
                if len(failed_rows) < 50:
                    failed_rows.append({"id": j.get("id"), "name": j.get("name"), "status": j.get("status"),
                                        "finished": j.get("finished"), "launch_type": j.get("launch_type"),
                                        "node": j.get("execution_node") or "",
                                        "explanation": short(j.get("job_explanation") or "", 160)})
        ok_, failed = statuses["successful"], statuses["failed"] + statuses["error"]
        finished = ok_ + failed
        rate = pct(ok_, finished)
        self.m("ctl.jobs_24h", sum(statuses.values()))
        self.m("ctl.jobs_success_24h", ok_)
        self.m("ctl.jobs_failed_24h", failed)
        self.m("ctl.jobs_canceled_24h", statuses["canceled"])
        self.m("ctl.success_rate_24h", rate)
        self.m("ctl.job_avg_s", round(statistics.mean(durations), 1) if durations else None)
        self.m("ctl.job_p95_s", round(percentile(durations, 0.95), 1) if durations else None)
        self.details["launch_types"] = dict(launch)
        self.details["top_failing_templates"] = fail_by_tpl.most_common(10)
        self.details["failed_jobs"] = failed_rows
        self.details["failures_by_node"] = fail_nodes.most_common(10)
        if finished < t["job_success_min_jobs"]:
            st = "ok" if failed == 0 else "warn"
        else:
            st = ("ok" if rate >= t["job_success_warn_pct"] else
                  "warn" if rate >= t["job_success_fail_pct"] else "fail")
        self.add("controller.job_success", "controller", "Job success rate (24h)", st,
                 "%s%% of %d" % (rate, finished) if rate is not None else "no jobs",
                 "Top failing: " + ", ".join("%s (%d)" % kv for kv in fail_by_tpl.most_common(5))
                 if fail_by_tpl else "no failed jobs",
                 "See 'Failed jobs, 24h', 'Top failing job templates' and 'Failures by execution node' on this tab",
                 "major", "aap_monitor")
        # 30-day volume via counts (cheap)
        try:
            j30 = a.count(c + "/jobs/", {"finished__gt": s30})
            ok30 = a.count(c + "/jobs/", {"finished__gt": s30, "status": "successful"})
            f30 = a.count(c + "/jobs/", {"finished__gt": s30, "status__in": "failed,error"})
            self.m("ctl.jobs_30d", j30)
            self.m("ctl.success_rate_30d", pct(ok30, ok30 + f30))
            self.m("ctl.jobs_success_30d", ok30)
        except ApiError:
            pass
        try:
            self.m("ctl.workflow_jobs_24h", a.count(c + "/workflow_jobs/", {"finished__gt": s24}))
        except ApiError:
            pass
        # Pending / waiting now (stuck jobs)
        pend = list(a.iter(c + "/unified_jobs/", {"status__in": "pending,waiting", "order_by": "created"},
                           max_items=2000))
        oldest_min = None
        if pend:
            created = parse_dt(pend[0].get("created"))
            oldest_min = round((self.now - created).total_seconds() / 60.0, 1) if created else None
        self.m("ctl.pending", len(pend))
        self.details["pending_jobs"] = [
            {"id": j.get("id"), "name": j.get("name"), "type": j.get("type") or j.get("unified_job_type") or "",
             "status": j.get("status"), "created": j.get("created"),
             "waiting_min": round((self.now - parse_dt(j.get("created"))).total_seconds() / 60.0, 1)
             if parse_dt(j.get("created")) else None,
             "explanation": short(j.get("job_explanation") or "", 160)} for j in pend[:50]]
        self.m("ctl.oldest_pending_min", oldest_min)
        self.add("controller.pending", "controller", "No stuck pending jobs",
                 "ok" if not pend else grade_high(oldest_min or 0, t["pending_warn_min"], t["pending_fail_min"]),
                 "%d pending" % len(pend),
                 "oldest waiting %s min" % oldest_min if pend else "queue empty",
                 "Pending jobs mean no capacity or a blocked dependency; see 'Pending and waiting jobs' on this tab",
                 "major", "aap_cluster")
        running = list(a.iter(c + "/unified_jobs/", {"status": "running"}, max_items=2000))
        long_, long_rows = [], []
        for j in running:
            st_ = parse_dt(j.get("started"))
            if st_ and (self.now - st_).total_seconds() > t["long_running_h"] * 3600:
                long_.append("%s #%s (%.1fh)" % (j.get("name"), j.get("id"),
                                                  (self.now - st_).total_seconds() / 3600))
                long_rows.append({"id": j.get("id"), "name": j.get("name"), "started": j.get("started"),
                                  "hours": round((self.now - st_).total_seconds() / 3600, 1),
                                  "node": j.get("execution_node") or ""})
        self.details["long_running_jobs"] = long_rows[:50]
        self.m("ctl.long_running", len(long_))
        self.add("controller.long_running", "controller", "No runaway jobs (> %sh)" % t["long_running_h"],
                 "warn" if long_ else "ok", "%d" % len(long_), "; ".join(long_[:8]) or "none",
                 "Set job template timeouts; see 'Long-running jobs' on this tab", "minor", "aap_monitor")

    def controller_content(self):
        t, a, c = self.t, self.aap, self.ctl
        bad_proj = [p.get("name") for p in a.iter(c + "/projects/", {"status__in": "failed,error"}, max_items=500)]
        self.m("ctl.projects_failed", len(bad_proj))
        self.add("controller.projects", "controller", "Project syncs healthy",
                 "warn" if bad_proj else "ok", "%d failed" % len(bad_proj), ", ".join(bad_proj[:10]) or "none",
                 "Check SCM credentials and reachability from the controller and execution nodes", "minor", "aap_monitor")
        bad_inv = [i.get("name") for i in a.iter(c + "/inventory_sources/", {"status__in": "failed,error"},
                                                  max_items=500)]
        self.m("ctl.inventory_sources_failed", len(bad_inv))
        self.add("controller.inventory_sources", "controller", "Inventory source syncs healthy",
                 "warn" if bad_inv else "ok", "%d failed" % len(bad_inv), ", ".join(bad_inv[:10]) or "none",
                 "Check cloud credentials / source plugins", "minor", "aap_monitor")
        missed, enabled = [], 0
        grace = timedelta(minutes=t["missed_schedule_grace_min"])
        sched_by_ujt = defaultdict(list)
        for sc in a.iter(c + "/schedules/", {"enabled": "true"}, max_items=self.s["max_objects"]):
            enabled += 1
            sched_by_ujt[sc.get("unified_job_template")].append(sc)
            nr = parse_dt(sc.get("next_run"))
            if nr and nr < self.now - grace:
                missed.append(sc.get("name"))
        self.m("ctl.schedules_enabled", enabled)
        self.m("ctl.schedules_missed", len(missed))
        self.add("controller.schedules", "controller", "Schedules firing on time",
                 "warn" if missed else "ok", "%d missed of %d" % (len(missed), enabled),
                 ", ".join(missed[:10]) or "no enabled schedule has a next_run in the past",
                 "A next_run in the past means the dispatcher/scheduler is not running them", "major",
                 "aap_monitor")
        # Built-in cleanup management jobs keep the database small (Red Hat default schedules)
        sjt = list(a.iter(c + "/system_job_templates/", max_items=50))
        unscheduled = [s.get("name") for s in sjt
                       if s.get("job_type") in ("cleanup_jobs", "cleanup_activitystream", "cleanup_sessions",
                                                "cleanup_tokens")
                       and not sched_by_ujt.get(s.get("id"))]
        failed_sys = a.count(c + "/system_jobs/", {"finished__gt": iso(self.now - timedelta(days=7)),
                                                    "status__in": "failed,error"})
        st = "warn" if (unscheduled or failed_sys) else ("ok" if sjt else "unknown")
        self.add("controller.cleanup_jobs", "controller", "Cleanup management jobs scheduled and passing", st,
                 "%d unscheduled, %d failed (7d)" % (len(unscheduled), failed_sys),
                 ", ".join(unscheduled) or "job, activity stream, session and token cleanup scheduled",
                 "Re-enable the default management job schedules; unbounded job events grow the database",
                 "minor", "aap_topology")
        for key, path in (("job_templates", "/job_templates/"), ("workflow_templates", "/workflow_job_templates/"),
                          ("inventories", "/inventories/"), ("hosts", "/hosts/"), ("projects", "/projects/"),
                          ("credentials", "/credentials/"), ("execution_environments", "/execution_environments/")):
            try:
                self.m("ctl." + key, a.count(c + path))
            except ApiError:
                pass

    def controller_license(self):
        t = self.t
        cfg = self.aap.json(self.ctl + "/config/")
        li = cfg.get("license_info") or {}
        self.info["subscription"] = li.get("subscription_name") or li.get("product_name")
        self.info["controller_version"] = self.info.get("controller_version") or cfg.get("version")
        remaining = li.get("time_remaining")
        days = round(float(remaining) / 86400.0, 1) if remaining not in (None, "") else None
        self.m("ctl.license_days_left", days)
        compliant = li.get("compliant")
        st = grade_low(days, t["license_days_warn"], t["license_days_fail"])
        if compliant is False or li.get("date_expired"):
            st = "fail"
        self.add("controller.subscription", "controller", "Subscription valid and compliant", st,
                 "%s days left" % days if days is not None else "n/a",
                 "compliant=%s, %s" % (compliant, li.get("subscription_name") or "subscription"),
                 "Renew or refresh the subscription manifest under Settings > Subscription", "critical",
                 "aap_lifecycle")
        licensed = li.get("instance_count")
        used = li.get("current_instances") if li.get("current_instances") is not None else li.get("automated_instances")
        self.m("ctl.hosts_licensed", licensed)
        self.m("ctl.hosts_used", used)
        usage = pct(used or 0, licensed) if licensed else None
        self.m("ctl.host_usage_pct", usage)
        self.add("controller.host_usage", "controller", "Managed hosts within subscription",
                 grade_high(usage, t["host_usage_warn_pct"], t["host_usage_fail_pct"]),
                 "%s / %s" % (used, licensed) if licensed else "n/a", "%s%% of licensed nodes used" % usage
                 if usage is not None else "", "Delete stale hosts (host metrics) or expand the subscription",
                 "major", "aap_lifecycle")
