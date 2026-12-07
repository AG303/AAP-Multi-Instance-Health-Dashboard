"""collectors/eda.py - Event-Driven Ansible collector (skipped when "eda_enabled": false).

Checks: EDA status endpoint and latency, enabled rulebook activations running, restart loops,
failed rulebook processes (24h), project imports. Metrics: activations, rules fired (24h),
decision environments, event streams.
Diagnostics: activations table and failed rulebook processes (24h).

Standalone:  python3 -m collectors -c environments.json -e prod-milford --only eda
"""
from .common import ApiError, Collector, grade_high, parse_dt, short


class EdaCollector(Collector):
    name = "eda"
    title = "Event-Driven Ansible"
    enabled_key = "eda_enabled"

    def run(self):
        self.section("eda", "event-driven ansible", self.eda_checks)

    def eda_checks(self):
        t, a, e = self.t, self.aap, self.eda
        try:
            data, ms = a.get(e + "/status/")
            good = str((data or {}).get("status", "")).lower() == "good"
            st = "ok" if good else "fail"
            if good:
                st = grade_high(ms, t["api_latency_warn_ms"], t["api_latency_fail_ms"])
            self.m("eda.latency_ms", ms)
            self.add("eda.status", "eda", "EDA status endpoint", st, (data or {}).get("status", "error"),
                     "%s ms" % ms if ms else "HTTP 500 - database or Redis connection failure",
                     "A slow or HTTP 500 response points at the EDA database or Redis", "critical", "aap_eda_api")
        except ApiError as exc:
            self.add("eda.status", "eda", "EDA status endpoint", "fail", "error", short(exc),
                     "Check the EDA API service, its database and Redis", "critical", "aap_eda_api")
        acts = list(a.iter(e + "/activations/", max_items=self.s["max_objects"]))
        enabled = [x for x in acts if x.get("is_enabled")]
        running = [x for x in enabled if x.get("status") == "running"]
        broken, degraded, restarts = [], [], []
        for x in enabled:
            stx = x.get("status")
            if stx in ("failed", "error", "unresponsive", "workers offline"):
                broken.append("%s=%s" % (x.get("name"), stx))
            elif stx not in ("running", "starting", "pending"):
                degraded.append("%s=%s" % (x.get("name"), stx))
            if int(x.get("restart_count") or 0) >= t["eda_restart_warn"]:
                restarts.append("%s (%s)" % (x.get("name"), x.get("restart_count")))
        self.m("eda.activations", len(acts))
        self.m("eda.activations_enabled", len(enabled))
        self.m("eda.activations_running", len(running))
        self.m("eda.activations_unhealthy", len(broken) + len(degraded))
        self.add("eda.activations", "eda", "Enabled rulebook activations running",
                 "fail" if broken else ("warn" if degraded else "ok"),
                 "%d/%d running" % (len(running), len(enabled)), "; ".join(broken + degraded) or "all running",
                 "See 'EDA activations' and 'Failed rulebook processes, 24h' on this tab",
                 "major", "aap_eda_api")
        self.add("eda.restarts", "eda", "Activations not restart-looping", "warn" if restarts else "ok",
                 "%d" % len(restarts), ", ".join(restarts[:10]) or "none",
                 "Review the rulebook process logs for the activation", "minor", "aap_eda_api")
        failed24, failed_rows = 0, []
        names = {x.get("id"): x.get("name") for x in acts}
        for inst in a.iter(e + "/activation-instances/", {"status": "failed"}, max_items=5000):
            ts = parse_dt(inst.get("ended_at") or inst.get("started_at"))
            if ts and ts >= self.since24:
                failed24 += 1
                if len(failed_rows) < 50:
                    failed_rows.append({"id": inst.get("id"),
                                        "activation": names.get(inst.get("activation_id")) or inst.get("name") or "",
                                        "ended": inst.get("ended_at") or inst.get("started_at"),
                                        "message": short(inst.get("status_message") or "", 160)})
        self.details["eda_failed_processes"] = failed_rows
        self.m("eda.failed_instances_24h", failed24)
        self.add("eda.failed_instances", "eda", "No failed rulebook processes (24h)",
                 "warn" if failed24 else "ok", "%d" % failed24, "", "Inspect activation-instance logs",
                 "minor", "aap_eda_api")
        fired = 0
        try:
            for r in a.iter(e + "/audit-rules/", max_items=20000):
                ts = parse_dt(r.get("fired_at"))
                if ts and ts >= self.since24:
                    fired += 1
        except ApiError:
            fired = None
        self.m("eda.rules_fired_24h", fired)
        bad_proj = [p.get("name") for p in a.iter(e + "/projects/", max_items=1000)
                    if p.get("import_state") == "failed"]
        self.m("eda.projects_failed", len(bad_proj))
        self.add("eda.projects", "eda", "EDA project imports healthy", "warn" if bad_proj else "ok",
                 "%d failed" % len(bad_proj), ", ".join(bad_proj[:10]) or "none",
                 "Re-sync the project; check the SCM credential", "minor", "aap_eda_api")
        for key, path in (("decision_environments", "/decision-environments/"),
                          ("event_streams", "/event-streams/")):
            try:
                self.m("eda." + key, a.count(e + path))
            except ApiError:
                pass
        self.details["eda_activations"] = [
            {"name": x.get("name"), "enabled": x.get("is_enabled"), "status": x.get("status"),
             "restarts": x.get("restart_count"), "message": short(x.get("status_message"), 120)}
            for x in acts[:200]]
