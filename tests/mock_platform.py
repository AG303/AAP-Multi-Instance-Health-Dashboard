#!/usr/bin/env python3
"""
Mock AAP 2.6 APIs for testing aap_health_dashboard.py offline against four instances.

One HTTPS server serves every instance, selected by the first path segment:
  /<instance>/api/...   platform gateway, controller, EDA and hub APIs
Instances and their behaviour:
  test          small, one controller node, superuser token (least-privilege warning), no hub
  qa            degraded: failures, stuck jobs, EDA problems, hub storage near full
  prod-warren   healthy, three nodes, occasional blips
  prod-milford  healthy, three nodes, different daily data and blips

Each instance only accepts its own token ("token-<instance>"), so a config that mixes up
URLs and tokens fails with HTTP 401 the way a real deployment would.

The mock is read-only like the dashboard: any method other than GET returns 405.
The simulated "now" is set with GET /_mock/day?date=YYYY-MM-DD (22:00 America/Chicago);
GET /_mock/down?instance=<name>&on=1 makes an instance return 503 (outage test).
Data is deterministic per instance and day so seeded history looks like real trends.

  python3 tests/mock_platform.py --port 9443 --cert tests/certs/server.pem --key tests/certs/server.key
"""
import argparse
import json
import random
import ssl
import sys
import threading
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlencode, urlparse

UTC = timezone.utc
STATE = {"now": datetime.now(UTC).replace(microsecond=0), "down": set()}
LOCK = threading.Lock()
CTX = threading.local()  # per request: the instance name, mixed into every random seed
# Behaviour profiles (the generators below branch on these keys) and the instances using them.
ENV_PROFILE = {
    "prod": {"jobs": 420, "success": 0.985, "instances": 3, "superuser": False, "degraded": False},
    "nonprod": {"jobs": 160, "success": 0.90, "instances": 2, "superuser": False, "degraded": True},
    "dev": {"jobs": 55, "success": 0.95, "instances": 1, "superuser": True, "degraded": False},
}
INSTANCES = {"test": "dev", "qa": "nonprod", "prod-warren": "prod", "prod-milford": "prod"}


def iso(dt):
    return dt.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def day_index(now):
    return (now.date() - datetime(2026, 1, 1).date()).days


def rng(env, now, salt=""):
    return random.Random("%s|%s|%s|%s" % (getattr(CTX, "instance", env), env, now.date().isoformat(), salt))


def blip(env, now, every, salt):
    """True on roughly 1 day in `every` (deterministic per instance)."""
    return rng(env, now, salt).randrange(every) == 0



# --------------------------------------------------------------------------- #
# Data generation
# --------------------------------------------------------------------------- #
def jobs_24h(env, now):
    p = ENV_PROFILE[env]
    r = rng(env, now, "jobs")
    n = int(p["jobs"] * r.uniform(0.85, 1.15))
    rate = p["success"]
    if env == "prod" and blip(env, now, 11, "badjobs"):
        rate = 0.93
    if env == "nonprod" and blip(env, now, 4, "goodday"):
        rate = 0.965
    names = ["Patch Linux", "Deploy App", "Compliance Scan", "Backup Config", "Restart Service",
             "Provision VM", "Network Config Push", "Certificate Renewal", "Cleanup Temp", "Inventory Refresh"]
    out = []
    for i in range(n):
        fin = now - timedelta(seconds=r.randint(60, 86000))
        x = r.random()
        st = "successful" if x < rate else ("failed" if x < rate + (1 - rate) * 0.85 else "error")
        if r.random() < 0.01:
            st = "canceled"
        tpl = names[r.randrange(len(names))] if st == "successful" else names[r.choice([0, 1, 1, 5, 6])]
        el = round(r.lognormvariate(4.3, 0.8), 2)
        out.append({"id": 100000 + day_index(now) * 1000 + i, "name": tpl, "status": st, "elapsed": el,
                    "finished": iso(fin), "started": iso(fin - timedelta(seconds=el)), "created": iso(fin - timedelta(seconds=el + 3)),
                    "launch_type": r.choice(["scheduled", "scheduled", "manual", "workflow", "webhook", "relaunch"]),
                    "execution_node": "exec-%d.example.com" % (1 + i % ENV_PROFILE[env]["instances"]),
                    "job_explanation": "" if st in ("successful", "canceled") else
                    ("Task failed: unreachable host" if st == "failed" else "Job terminated: receptor error")})
    out.sort(key=lambda j: j["finished"], reverse=True)
    return out


def controller(env, now):
    p = ENV_PROFILE[env]
    r = rng(env, now, "ctl")
    insts, groups = [], []
    for i in range(p["instances"]):
        cap = 120 if env == "prod" else 60
        used = int(cap * r.uniform(0.25, 0.55))
        if env == "nonprod" and blip(env, now, 3, "cap"):
            used = int(cap * 0.86)
        state = "ready"
        errors = ""
        if env == "nonprod" and blip(env, now, 9, "inst") and i == 1:
            state, errors = "unavailable", "Failed to connect to receptor"
        hb = now - timedelta(seconds=r.randint(5, 50))
        insts.append({"id": i + 1, "hostname": "%s-controller-task-%d" % (env, i), "node_type": "control",
                      "node_state": state, "enabled": True, "errors": errors, "capacity": cap,
                      "consumed_capacity": used, "percent_capacity_remaining": round(100 - used * 100.0 / cap, 1),
                      "jobs_running": r.randint(0, 9), "version": "4.7.4",
                      "last_health_check": iso(now - timedelta(minutes=r.randint(1, 600))), "heartbeat": iso(hb)})
    tc = sum(i["capacity"] for i in insts)
    tu = sum(i["consumed_capacity"] for i in insts)
    groups.append({"id": 1, "name": "controlplane", "is_container_group": False, "capacity": tc,
                   "consumed_capacity": tu, "percent_capacity_remaining": round(100 - tu * 100.0 / tc, 1),
                   "jobs_running": sum(i["jobs_running"] for i in insts), "instances": len(insts)})
    groups.append({"id": 2, "name": "default", "is_container_group": True, "capacity": 0, "consumed_capacity": 0,
                   "percent_capacity_remaining": 100, "jobs_running": r.randint(3, 25), "instances": 0})
    return insts, groups


def pending(env, now):
    r = rng(env, now, "pend")
    if env == "nonprod" and blip(env, now, 3, "stuck"):
        return [{"id": 9001, "name": "Patch Linux", "type": "job", "status": "pending",
                 "created": iso(now - timedelta(minutes=47)),
                 "job_explanation": "No instance group with capacity available"},
                {"id": 9002, "name": "Deploy App", "type": "workflow_job", "status": "waiting",
                 "created": iso(now - timedelta(minutes=8))}]
    if r.random() < 0.3:
        return [{"id": 9003, "name": "Inventory Refresh", "type": "inventory_update", "status": "pending",
                 "created": iso(now - timedelta(minutes=2))}]
    return []


def running(env, now):
    out = [{"id": 9100, "name": "Compliance Scan", "status": "running", "started": iso(now - timedelta(minutes=12))}]
    if env == "nonprod":
        out.append({"id": 9101, "name": "Provision VM", "status": "running", "started": iso(now - timedelta(hours=6.5)),
                    "execution_node": "exec-2.example.com"})
    return out


def schedules(env, now):
    out = []
    for i in range(30 if env == "prod" else 14):
        out.append({"id": i + 1, "name": "sched-%02d" % i, "unified_job_template": 100 + i, "enabled": True,
                    "next_run": iso(now + timedelta(hours=1 + i))})
    if env == "nonprod" and blip(env, now, 2, "missed"):
        out[3]["next_run"] = iso(now - timedelta(hours=5))
    # management job schedules (system job templates 1-4)
    for sid in (1, 2, 3, 4):
        if env == "dev" and sid == 2:
            continue
        out.append({"id": 900 + sid, "name": "Cleanup %d" % sid, "unified_job_template": sid, "enabled": True,
                    "next_run": iso(now + timedelta(days=1))})
    return out


def metrics_text(env, now):
    r = rng(env, now, "metrics")
    lag = r.uniform(0.2, 1.5)
    queue = r.randint(0, 300)
    if env == "nonprod" and blip(env, now, 3, "lag"):
        lag, queue = r.uniform(12, 25), r.randint(12000, 30000)
    dbc = r.randint(30, 55) if env != "dev" else r.randint(70, 90)
    lines = [
        "# HELP awx_system_info AWX System Information",
        'awx_system_info{install_uuid="x",insights_analytics="false",license_type="enterprise",tower_url_base="https://x",tower_version="4.7.4"} 1.0',
        "awx_database_connections_total %d" % dbc,
        'awx_sessions_total{type="all"} %d' % r.randint(20, 90),
        "awx_pending_jobs_total %d" % len(pending(env, now)),
        'awx_status_total{status="successful"} 1234.0',
        'awx_status_total{status="failed"} 21.0',
    ]
    for i in range(ENV_PROFILE[env]["instances"]):
        node = "%s-controller-task-%d" % (env, i)
        lines += ['awx_instance_remaining_capacity{hostname="%s"} %d' % (node, r.randint(40, 90)),
                  'callback_receiver_event_processing_avg_seconds{node="%s"} %.3f' % (node, lag * r.uniform(0.7, 1.0)),
                  'callback_receiver_events_queue_size_redis{node="%s"} %d' % (node, queue),
                  'callback_receiver_events_insert_db{node="%s"} %d' % (node, r.randint(10 ** 5, 10 ** 6))]
    return "\n".join(lines) + "\n"


def activations(env, now):
    names = ["dynatrace-problems", "servicenow-incidents", "alertmanager-webhook", "kafka-events", "splunk-alerts",
             "vm-drift"]
    out = []
    for i, n in enumerate(names[: (6 if env == "prod" else 4)]):
        st, rc = "running", 0
        if env == "nonprod" and i == 2 and not blip(env, now, 3, "eda-ok"):
            st, rc = "failed", 7
        if env == "nonprod" and i == 3 and blip(env, now, 2, "eda-restart"):
            rc = 6
        out.append({"id": i + 1, "name": n, "is_enabled": True, "status": st, "restart_count": rc,
                    "status_message": "Activation failed: rulebook process exited (code 1)" if st == "failed" else ""})
    out.append({"id": 99, "name": "retired-rulebook", "is_enabled": False, "status": "stopped", "restart_count": 0,
                "status_message": ""})
    return out


def activation_instances(env, now):
    out = []
    if env == "nonprod":
        r = rng(env, now, "ai")
        for i in range(r.randint(1, 6)):
            out.append({"id": 500 + i, "status": "failed", "activation_id": 3,
                        "ended_at": iso(now - timedelta(hours=r.randint(1, 20))),
                        "status_message": "Rulebook process exited with code 1"})
    out.append({"id": 10, "status": "failed", "ended_at": iso(now - timedelta(days=12))})
    return out


def audit_rules(env, now):
    r = rng(env, now, "rules")
    n = {"prod": 140, "nonprod": 60, "dev": 12}[env]
    n = int(n * r.uniform(0.6, 1.4))
    return [{"id": i, "name": "rule-%d" % (i % 9), "fired_at": iso(now - timedelta(minutes=r.randint(1, 1430)))}
            for i in range(n)] + [{"id": 99999, "name": "old", "fired_at": iso(now - timedelta(days=3))}]


def hub_status(env, now):
    r = rng(env, now, "hub")
    total = 500 * 1024 ** 3
    used_frac = 0.55 + day_index(now) * 0.0006 if env == "prod" else 0.81 + day_index(now) * 0.0002
    workers = [{"name": "w%d" % i, "last_heartbeat": iso(now - timedelta(seconds=5 + i))} for i in range(2)]
    if env == "nonprod" and blip(env, now, 10, "hubdown"):
        workers = []
    return {"versions": [{"component": "galaxy", "version": "4.11.0"}], "online_workers": workers,
            "online_content_apps": [{"name": "c%d" % i, "last_heartbeat": iso(now - timedelta(seconds=7 + i))}
                                    for i in (1, 2)],
            "database_connection": {"connected": True}, "redis_connection": {"connected": True},
            "storage": {"total": total, "used": int(total * min(used_frac, 0.97)),
                        "free": int(total * (1 - min(used_frac, 0.97)))}, "_r": r.random()}


def hub_tasks(env, now, state):
    r = rng(env, now, "hubtasks" + state)
    if state == "failed":
        n = r.randint(2, 7) if env == "nonprod" else (1 if r.random() < 0.15 else 0)
        return [{"pulp_href": "/t/%d" % i, "name": "galaxy_ng.app.tasks.sync.sync", "state": "failed",
                 "finished_at": iso(now - timedelta(hours=2 + i)), "worker": "/w/%d" % (i % 2),
                 "error": {"description": "Remote returned 503 for collection index"}} for i in range(n)]
    if state == "waiting":
        if env == "nonprod" and blip(env, now, 4, "hubwait"):
            return [{"pulp_href": "/t/w1", "name": "pulpcore.app.tasks.orphan.orphan_cleanup", "state": "waiting",
                     "pulp_created": iso(now - timedelta(minutes=55))}]
        return []
    return []


class Handler(BaseHTTPRequestHandler):
    server_version = "mock-aap/2.0"

    def log_message(self, *a):
        pass

    def _send(self, code, body, ctype="application/json"):
        data = body if isinstance(body, bytes) else (body if isinstance(body, str) else json.dumps(body)).encode()
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_POST(self):  # noqa: N802 - read-only mock
        self._send(405, {"detail": "read-only mock"})
    do_PUT = do_PATCH = do_DELETE = do_POST

    def page(self, items, q, base):
        size = int(q.get("page_size", ["25"])[0])
        pg = int(q.get("page", ["1"])[0])
        chunk = items[(pg - 1) * size: pg * size]
        nxt = None
        if pg * size < len(items):
            qq = {k: v[0] for k, v in q.items()}
            qq["page"] = pg + 1
            nxt = base + "?" + urlencode(qq)
        return {"count": len(items), "next": nxt, "previous": None, "results": chunk}

    def pulp(self, items, q, base):
        lim = int(q.get("limit", ["100"])[0])
        off = int(q.get("offset", ["0"])[0])
        nxt = None
        if off + lim < len(items):
            qq = {k: v[0] for k, v in q.items()}
            qq["offset"] = off + lim
            nxt = base + "?" + urlencode(qq)
        return {"count": len(items), "next": nxt, "previous": None, "results": items[off: off + lim],
                "meta": {"count": len(items)}, "links": {"next": nxt}, "data": items[off: off + lim]}

    def do_GET(self):  # noqa: N802
        u = urlparse(self.path)
        q = parse_qs(u.query)
        parts = u.path.split("/", 2)
        if u.path == "/_mock/day":
            with LOCK:
                d = datetime.strptime(q["date"][0], "%Y-%m-%d")
                # 22:00 America/Chicago ~= 04:00 UTC next day (CST); close enough for the mock
                STATE["now"] = (d + timedelta(hours=28)).replace(tzinfo=UTC)
            return self._send(200, {"now": iso(STATE["now"])})
        if u.path == "/_mock/down":
            name, on = q["instance"][0], q.get("on", ["1"])[0] == "1"
            with LOCK:
                (STATE["down"].add if on else STATE["down"].discard)(name)
            return self._send(200, {"down": sorted(STATE["down"])})
        if len(parts) < 3:
            return self._send(404, {"detail": "not found"})
        seg, rest = parts[1], "/" + parts[2]
        if seg not in INSTANCES:
            return self._send(404, {"detail": "not found"})
        if seg in STATE["down"]:
            return self._send(503, {"detail": "service unavailable (mock outage)"})
        if self.headers.get("Authorization", "") != "Bearer token-" + seg:
            return self._send(401, {"detail": "Invalid token."})
        CTX.instance = seg
        try:
            return self.aap(INSTANCES[seg], rest, q, STATE["now"], rest.split("?")[0])
        except Exception as exc:  # noqa: BLE001
            return self._send(500, {"detail": str(exc)})

    # ---- AAP ---------------------------------------------------------------- #
    def aap(self, env, path, q, now, base):
        p = ENV_PROFILE[env]
        G, C, E, H = "/api/gateway/v1", "/api/controller/v2", "/api/eda/v1", "/api/galaxy"
        if path == G + "/status/":
            eda = "good"
            if env == "nonprod" and blip(env, now, 10, "gweda"):
                eda = "bad"
            return self._send(200, {"status": "good" if eda == "good" else "degraded", "services": [
                {"service_name": "controller", "status": "good", "url": "https://controller.internal:8443"}, {"service_name": "eda", "status": eda, "url": "https://eda.internal:8443"},
                {"service_name": "hub", "status": "good", "url": "https://hub.internal:8443"},
                {"service_name": "redis", "status": "good", "response": {"mode": "cluster" if env == "prod" else "standalone"}}]})
        if path == G + "/me/":
            return self._send(200, {"count": 1, "results": [{"username": "aap-health-auditor" if not p["superuser"] else "admin",
                                                             "is_superuser": p["superuser"], "is_system_auditor": not p["superuser"]}]})
        if path == G + "/users/":
            r = rng(env, now, "users")
            n = {"prod": 240, "nonprod": 90, "dev": 25}[env]
            users = [{"id": i, "username": "u%d" % i, "last_login": iso(now - timedelta(days=r.randint(0, 120)))
                      if r.random() < 0.9 else None} for i in range(n)]
            return self._send(200, self.page(users, q, base))
        if path == G + "/organizations/":
            return self._send(200, self.page([{"id": i} for i in range(6)], q, base))
        if path == C + "/ping/":
            insts, _ = controller(env, now)
            return self._send(200, {"version": "4.7.4", "ha": len(insts) > 1, "active_node": insts[0]["hostname"],
                                    "instances": [{"node": i["hostname"], "node_type": "control", "heartbeat": i["heartbeat"],
                                                   "capacity": i["capacity"], "version": "4.7.4"} for i in insts]})
        if path == C + "/instances/":
            return self._send(200, self.page(controller(env, now)[0], q, base))
        if path == C + "/instance_groups/":
            return self._send(200, self.page(controller(env, now)[1], q, base))
        if path == C + "/metrics/":
            return self._send(200, metrics_text(env, now), "text/plain; version=0.0.4")
        if path in (C + "/jobs/", C + "/workflow_jobs/"):
            fg = q.get("finished__gt", [None])[0]
            since = datetime.fromisoformat(fg.replace("Z", "+00:00")) if fg else None
            if since and (now - since) > timedelta(days=2):
                # 30-day counts (synthetic)
                r = rng(env, now, "30d")
                total = int(p["jobs"] * 30 * r.uniform(0.95, 1.05))
                st = q.get("status", [None])[0]
                stin = q.get("status__in", [None])[0]
                rate = p["success"] + (0.005 if env == "nonprod" else 0)
                if st == "successful":
                    total = int(total * rate)
                elif stin:
                    total = int(total * (1 - rate))
                return self._send(200, {"count": total, "next": None, "results": []})
            jobs = jobs_24h(env, now)
            if path.endswith("workflow_jobs/"):
                jobs = jobs[: len(jobs) // 8]
            if since:
                jobs = [j for j in jobs if j["finished"] > iso(since)]
            return self._send(200, self.page(jobs, q, base))
        if path == C + "/unified_jobs/":
            st = q.get("status", [None])[0]
            stin = q.get("status__in", [""])[0]
            if st == "running":
                return self._send(200, self.page(running(env, now), q, base))
            if "pending" in stin:
                return self._send(200, self.page(pending(env, now), q, base))
            return self._send(200, self.page([], q, base))
        if path == C + "/projects/":
            items = [{"id": i, "name": "project-%d" % i, "status": "successful"} for i in range(12)]
            if env == "nonprod" and blip(env, now, 3, "proj"):
                items[2]["status"] = "failed"
            if "status__in" in q:
                items = [i for i in items if i["status"] in q["status__in"][0].split(",")]
            return self._send(200, self.page(items, q, base))
        if path == C + "/inventory_sources/":
            items = [{"id": 1, "name": "vmware-dc1", "status": "successful"}, {"id": 2, "name": "aws-prod", "status": "successful"}]
            if env == "nonprod":
                items[1]["status"] = "failed"
            if "status__in" in q:
                items = [i for i in items if i["status"] in q["status__in"][0].split(",")]
            return self._send(200, self.page(items, q, base))
        if path == C + "/schedules/":
            return self._send(200, self.page(schedules(env, now), q, base))
        if path == C + "/system_job_templates/":
            return self._send(200, self.page([{"id": 1, "name": "Cleanup Job Details", "job_type": "cleanup_jobs"},
                                              {"id": 2, "name": "Cleanup Activity Stream", "job_type": "cleanup_activitystream"},
                                              {"id": 3, "name": "Cleanup Expired Sessions", "job_type": "cleanup_sessions"},
                                              {"id": 4, "name": "Cleanup Expired OAuth 2 Tokens", "job_type": "cleanup_tokens"}], q, base))
        if path == C + "/system_jobs/":
            return self._send(200, self.page([], q, base))
        counts = {"job_templates": 180, "workflow_job_templates": 24, "inventories": 30, "hosts": 2400,
                  "credentials": 60, "execution_environments": 8}
        for k, v in counts.items():
            if path == "%s/%s/" % (C, k):
                v = v if env == "prod" else v // 3
                return self._send(200, {"count": v, "next": None, "results": []})
        if path == C + "/config/":
            days = {"prod": 240, "nonprod": 45, "dev": 240}[env] - (day_index(now) - 300)
            lic = {"prod": 3000, "nonprod": 500, "dev": 100}[env]
            used = {"prod": 2310, "nonprod": 480, "dev": 40}[env] + day_index(now) // 10
            return self._send(200, {"version": "4.7.4", "license_info": {
                "compliant": used <= lic, "time_remaining": max(days, 0) * 86400, "date_expired": days <= 0,
                "instance_count": lic, "current_instances": used, "subscription_name": "Red Hat Ansible Automation Platform, Premium"}})
        if path == E + "/status/":
            return self._send(200, {"status": "good"})
        if path == E + "/activations/":
            return self._send(200, self.page(activations(env, now), q, base))
        if path == E + "/activation-instances/":
            items = activation_instances(env, now)
            if "status" in q:
                items = [i for i in items if i["status"] == q["status"][0]]
            return self._send(200, self.page(items, q, base))
        if path == E + "/audit-rules/":
            return self._send(200, self.page(audit_rules(env, now), q, base))
        if path == E + "/projects/":
            items = [{"id": 1, "name": "eda-rulebooks", "import_state": "completed"}]
            if env == "nonprod":
                items.append({"id": 2, "name": "eda-sandbox", "import_state": "failed"})
            return self._send(200, self.page(items, q, base))
        if path in (E + "/decision-environments/", E + "/event-streams/"):
            return self._send(200, {"count": 3, "next": None, "results": []})
        if path == H + "/pulp/api/v3/status/":
            if env == "dev":
                return self._send(404, {"detail": "not found"})
            return self._send(200, hub_status(env, now))
        if path == H + "/pulp/api/v3/tasks/":
            return self._send(200, self.pulp(hub_tasks(env, now, q.get("state", [""])[0]), q, base))
        if path == H + "/v3/plugin/ansible/search/collection-versions/":
            return self._send(200, self.pulp([{}] * (310 if env == "prod" else 120), q, base))
        if path == H + "/v3/plugin/execution-environments/repositories/":
            return self._send(200, self.pulp([{}] * 9, q, base))
        return self._send(404, {"detail": "not found: " + path})

class QuietServer(ThreadingHTTPServer):
    daemon_threads = True

    def handle_error(self, request, client_address):
        exc = sys.exc_info()[1]
        if isinstance(exc, (BrokenPipeError, ConnectionResetError, ssl.SSLError, TimeoutError)):
            return
        super().handle_error(request, client_address)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--port", type=int, default=9443)
    ap.add_argument("--cert", required=True)
    ap.add_argument("--key", required=True)
    args = ap.parse_args()
    srv = QuietServer(("127.0.0.1", args.port), Handler)
    ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    ctx.load_cert_chain(args.cert, args.key)
    srv.socket = ctx.wrap_socket(srv.socket, server_side=True)
    print("mock AAP on https://127.0.0.1:%d" % args.port, file=sys.stderr, flush=True)
    srv.serve_forever()


if __name__ == "__main__":
    main()

