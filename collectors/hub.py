"""collectors/hub.py - automation hub collector (skipped when "hub_enabled": false).

Checks: Pulp status (workers, content apps, database, Redis), artifact storage, failed tasks
(24h), waiting tasks. Metrics: latency, collections, execution environment repositories.
Diagnostics: online workers and failed / waiting hub tasks.

Standalone:  python3 -m collectors -c environments.json -e prod-warren --only hub
"""
from .common import ApiError, Collector, gib, grade_high, iso, parse_dt, pct, short


class HubCollector(Collector):
    name = "hub"
    title = "Automation hub"
    enabled_key = "hub_enabled"

    def run(self):
        self.section("hub", "automation hub", self.hub_checks)

    def hub_checks(self):
        t, a, h = self.t, self.aap, self.hub
        st_, ms = a.get(h + "/pulp/api/v3/status/")
        self.m("hub.latency_ms", ms)
        workers = st_.get("online_workers") or []
        apps = st_.get("online_content_apps") or []
        db = (st_.get("database_connection") or {}).get("connected")
        redis = (st_.get("redis_connection") or {}).get("connected")
        problems = []
        if not workers:
            problems.append("no online workers")
        if not apps:
            problems.append("no online content apps")
        if db is False:
            problems.append("database disconnected")
        if redis is False:
            problems.append("redis disconnected")
        self.m("hub.workers", len(workers))
        self.details["hub_workers"] = [{"name": w.get("name"), "last_heartbeat": w.get("last_heartbeat") or "",
                                        "kind": "worker"} for w in workers[:50]] + [
            {"name": c.get("name"), "last_heartbeat": c.get("last_heartbeat") or "", "kind": "content app"}
            for c in apps[:50]]
        self.m("hub.content_apps", len(apps))
        self.add("hub.status", "hub", "Hub (Pulp) status: workers, content apps, DB, Redis",
                 "fail" if problems else "ok", "%d workers, %d content apps" % (len(workers), len(apps)),
                 "; ".join(problems) or "database and redis connected",
                 "Check the hub worker and content services; see 'Hub workers and content apps' on this tab",
                 "critical", "aap_monitor")
        storage = st_.get("storage") or {}
        if storage.get("total"):
            used_pct = pct(storage.get("used") or 0, storage["total"])
            self.m("hub.storage_used_pct", used_pct)
            self.m("hub.storage_free_gb", gib(storage.get("free")))
            self.add("hub.storage", "hub", "Hub artifact storage free",
                     grade_high(used_pct, t["hub_storage_warn_pct"], t["hub_storage_fail_pct"]),
                     "%s%% used" % used_pct, "%s GiB free" % gib(storage.get("free")),
                     "Expand hub file storage or run orphan cleanup", "major", "aap_perf")
        tasks = h + "/pulp/api/v3/tasks/"
        failed = a.count(tasks, {"state": "failed", "finished_at__gte": iso(self.since24)}, style="pulp")
        self.m("hub.tasks_failed_24h", failed)
        rows = []
        if failed:
            for tk in a.iter(tasks, {"state": "failed", "finished_at__gte": iso(self.since24), "ordering": "-finished_at"},
                             page_size=25, max_items=25, style="pulp"):
                err = tk.get("error") if isinstance(tk.get("error"), dict) else {}
                rows.append({"name": tk.get("name") or tk.get("pulp_href"), "state": "failed",
                             "time": tk.get("finished_at"), "worker": tk.get("worker") or "",
                             "error": short(err.get("description") or "", 160)})
        self.add("hub.tasks_failed", "hub", "No failed hub tasks (24h)", "warn" if failed else "ok",
                 "%d" % failed, "sync, import and signing tasks",
                 "See 'Hub tasks' on this tab for the failing tasks", "minor", "aap_monitor")
        waiting = list(a.iter(tasks, {"state": "waiting", "ordering": "pulp_created"}, page_size=50,
                              max_items=500, style="pulp"))
        oldest = None
        if waiting:
            created = parse_dt(waiting[0].get("pulp_created"))
            oldest = round((self.now - created).total_seconds() / 60.0, 1) if created else None
        self.m("hub.tasks_waiting", len(waiting))
        for tk in waiting[:25]:
            rows.append({"name": tk.get("name") or tk.get("pulp_href"), "state": "waiting",
                         "time": tk.get("pulp_created"), "worker": "", "error": ""})
        self.details["hub_tasks"] = rows
        self.add("hub.tasks_waiting", "hub", "Hub task queue draining",
                 "warn" if oldest and oldest >= t["hub_waiting_task_warn_min"] else "ok",
                 "%d waiting" % len(waiting), "oldest %s min" % oldest if oldest else "",
                 "Waiting tasks with workers online usually mean a stuck worker; restart the hub worker service",
                 "minor", "aap_monitor")
        for key, path in (("collections", "/v3/plugin/ansible/search/collection-versions/"),
                          ("ee_repositories", "/v3/plugin/execution-environments/repositories/")):
            try:
                self.m("hub." + key, a.count(h + path, style="pulp"))
            except ApiError:
                pass
