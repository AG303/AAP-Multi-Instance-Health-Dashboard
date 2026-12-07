#!/usr/bin/env python3
"""
aap_health_dashboard.py - AAP 2.6 multi-instance health dashboard (AAP only, one script).

Checks several independent Ansible Automation Platform 2.6 instances - for example Test, QA,
PROD Warren and PROD Milford - each with its own URL and its own read-only token, and writes
ONE static website (no JavaScript, no CDN) to a web server document root:

  <out>/index.html               overview: every instance side by side - status, KPIs vs target,
                                 trends, open issues; Production and Non-production grouped
  <out>/env/<name>.html          engineering / support detail per instance
  <out>/history.json             one entry per day per instance (drives every chart)
  <out>/data/latest.json         newest result for every instance (merged across partial runs)
  <out>/data/checks_latest.csv   every check of every instance, one row each
  <out>/data/snapshots/<date>.json

Only AAP APIs are used (platform gateway, automation controller, Event-Driven Ansible and
automation hub). Nothing is read from OpenShift, Kubernetes or Prometheus.

Checks per instance (each cites the Red Hat guidance it implements; see docs/CHECKS.md)
  Platform gateway  status endpoint (controller / hub / EDA / Redis), API latency, token validity,
                    least privilege, TLS certificate expiry, active users, organizations
  Controller        ping + heartbeats, instance health / errors / capacity, instance groups,
                    metrics endpoint (job event lag, Redis callback queue, DB connections),
                    operator-managed database load, 24h job success / duration / volume, pending
                    and long-running jobs, project and inventory sync failures, missed schedules,
                    cleanup management jobs, subscription
  Event-Driven      status, activation health and restarts, failed rulebook processes, rules
  Ansible           fired, project import failures
  Automation hub    Pulp status (workers, content apps, DB, Redis, storage), failed and waiting
                    tasks, content counts

Self-contained: every metric is gathered by the collectors package in this repository, which
runs automatically on every dashboard run - nothing else needs to be installed or cloned:
  collectors/common.py      GET-only HTTP client, token lookup, shared helpers
  collectors/gateway.py     platform gateway (runs first; gates the others when unreachable)
  collectors/controller.py  automation controller
  collectors/eda.py         Event-Driven Ansible   (skipped when "eda_enabled": false)
  collectors/hub.py         automation hub         (skipped when "hub_enabled": false)
Each collector can also be run on its own and prints raw JSON (no website written):
  python3 -m collectors -c environments.json -e qa [--only controller]

Read-only by design: HTTP GET only (enforced in the Http class), bearer token only. Give each
instance its own OAuth token with scope "read" for a user with the Platform Auditor role. The
token for an instance is read from, in order: "aap_token_file" (a 0600 file), the environment
variable named by "aap_token_env" (default AAP_<NAME>_TOKEN, e.g. AAP_PROD_WARREN_TOKEN), then
the JSON object in AAP_HEALTH_SECRETS_JSON.

Instances are collected in parallel; a slow or unreachable instance is bounded by
settings.instance_time_budget_s and never blocks or breaks the others. A run with --env
refreshes only those instances; the overview keeps the last result of the others and marks
results older than settings.stale_after_h as stale.

Usage
  python3 aap_health_dashboard.py -c environments.json -o /var/www/aap-health
  python3 aap_health_dashboard.py -c environments.json -o /var/www/aap-health --env prod-warren
  python3 aap_health_dashboard.py -c environments.json --check-config
  python3 aap_health_dashboard.py -c environments.json -o site --serve 8080     (local preview)

Exit codes: 0 every instance collected; 1 partial (site still written); 2 nothing collected or
bad config; 3 --fail-on tripped; 4 another run holds the lock.

Requirements: Python 3.9+, standard library only. Runs on any Linux web server (cron or systemd).
"""
import argparse
import csv
import html
import io
import json
import math
import os
import re
import statistics
import sys
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta
from pathlib import Path

try:
    import fcntl  # POSIX only; the lock is skipped on platforms without it
except ImportError:  # pragma: no cover
    fcntl = None

# The collectors package lives next to this file and is part of this repository. Import it by
# path so the dashboard works from any working directory, under cron/systemd and with python -I.
HERE = os.path.dirname(os.path.abspath(__file__))
if HERE not in sys.path:
    sys.path.insert(0, HERE)
try:
    import collectors
    from collectors.common import UTC, VERSION, iso, log, num, parse_dt, pct, resolve_token, short
except ImportError as _exc:  # pragma: no cover - only when the install is incomplete
    sys.stderr.write("aap_health_dashboard.py: the collectors/ package must sit next to this script (%s): %s\n"
                     % (HERE, _exc))
    sys.exit(2)


SCRIPT = "aap_health_dashboard.py"

# --------------------------------------------------------------------------- #
# Red Hat guidance each check implements (rendered as "Ref" links)
# --------------------------------------------------------------------------- #
DOC = "https://docs.redhat.com/en/documentation/red_hat_ansible_automation_platform/2.6/"
SOURCES = {
    "aap_cluster": ("AAP 2.6 - Planning your cluster (ping, heartbeats, instances)",
                    DOC + "configure-planning_your_cluster"),
    "aap_monitor": ("AAP 2.6 - Ensure system health through monitoring (metrics of interest)",
                    DOC + "observe-ensure_system_health_and_efficiency_through_monitoring"),
    "aap_metrics": ("AAP 2.6 - Send metrics to system monitoring software",
                    DOC + "observe-assembly_controller_metrics"),
    "aap_gw_status": ("AAP 2.6 - Platform gateway OpenAPI (/api/gateway/v1/status/)",
                      DOC + "configure-con_gw_open_api_specification"),
    "aap_eda_api": ("AAP 2.6 - EDA API root (status, activations, instances)",
                    DOC + "administer-assembly_simplified_event_routing"),
    "aap_topology": ("AAP 2.6 - Tested deployment models (database limits)",
                     DOC + "plan-ref_ocp_a_env_a"),
    "aap_perf": ("AAP 2.6 - Performance considerations",
                     DOC + "html-single/performance_considerations_for_operator_environments/index"),
    "aap_lifecycle": ("Red Hat AAP life cycle",
                      "https://access.redhat.com/support/policy/updates/ansible-automation-platform"),
}

# --------------------------------------------------------------------------- #
# Defaults (override in the config file: "thresholds", "kpi_targets", per instance)
# --------------------------------------------------------------------------- #
DEFAULT_THRESHOLDS = {
    "api_latency_warn_ms": 1500, "api_latency_fail_ms": 5000,
    "heartbeat_warn_s": 300, "heartbeat_fail_s": 900,
    "instance_health_check_stale_h": 24,
    "capacity_warn_pct": 80, "capacity_fail_pct": 95,
    "job_success_warn_pct": 95, "job_success_fail_pct": 85, "job_success_min_jobs": 10,
    "pending_warn_min": 10, "pending_fail_min": 30,
    "long_running_h": 4,
    "missed_schedule_grace_min": 60,
    "event_lag_warn_s": 10, "event_lag_fail_s": 60,
    "callback_queue_warn": 10000, "callback_queue_fail": 100000,
    "license_days_warn": 60, "license_days_fail": 14,
    "host_usage_warn_pct": 90, "host_usage_fail_pct": 100,
    "eda_restart_warn": 5,
    "hub_storage_warn_pct": 80, "hub_storage_fail_pct": 90,
    "hub_waiting_task_warn_min": 30,
    "cert_warn_days": 30, "cert_fail_days": 7,
    "db_connections_warn_pct": 80, "db_connections_fail_pct": 95,
    "operator_db_max_connections": 100, "operator_db_max_gb": 100,
    "operator_db_max_concurrent_jobs": 100,
}
DEFAULT_KPI_TARGETS = {
    "health_score": 90,           # % weighted checks passing
    "job_success_pct": 95,        # 24h and 30d
    "green_days_pct": 90,         # share of the last 30 days the instance was green
    "capacity_used_pct": 80,      # max control capacity used (lower is better)
    "license_days_left": 60,
    "cert_min_days": 30,
    "open_critical": 0,
}
DEFAULT_SETTINGS = {
    "minutes_saved_per_job": 15,  # for the "estimated hours saved" KPI; tune per org
    "active_user_days": 30,
    "max_jobs": 20000,
    "max_objects": 20000,
    "check_tls_cert": True,        # read the gateway certificate expiry (TLS handshake only)
    "instance_time_budget_s": 600,  # hard cap on the time spent collecting one instance
    "stale_after_h": 26,           # overview flags an instance whose newest result is older
    # Run only instances whose tier is listed (e.g. ["prod"]). Empty = every enabled instance.
    "only_tiers": [],
}
TIER_GROUPS = (("Production", ("prod", "production")),)  # everything else is "Non-production"

SEVERITY_WEIGHT = {"critical": 3, "major": 2, "minor": 1}
STATUS_RANK = {"fail": 0, "warn": 1, "unknown": 2, "ok": 3}
STATUS_VALUE = {"ok": 1.0, "warn": 0.5, "fail": 0.0}
COMPONENTS = [
    ("gateway", "Platform gateway"), ("controller", "Automation controller"),
    ("eda", "Event-Driven Ansible"), ("hub", "Automation hub"),
]
COMPONENT_LABEL = dict(COMPONENTS)


def worst(statuses):
    known = [s for s in statuses if s]
    return min(known, key=lambda s: STATUS_RANK[s]) if known else "unknown"


# --------------------------------------------------------------------------- #
# Scoring, snapshot, history
# --------------------------------------------------------------------------- #
def score_checks(checks):
    num_, den = 0.0, 0.0
    for c in checks:
        if c["status"] in STATUS_VALUE:
            w = SEVERITY_WEIGHT.get(c["severity"], 1)
            num_ += STATUS_VALUE[c["status"]] * w
            den += w
    return round(num_ * 100.0 / den, 1) if den else None


def rag(checks, collected):
    if not collected:
        return "unknown"
    if any(c["status"] == "fail" and c["severity"] == "critical" for c in checks):
        return "red"
    # Amber: any failure, or a warning on a critical/major check. Minor warnings alone stay green
    # (they are still listed as open issues for engineers).
    if any(c["status"] == "fail" or (c["status"] == "warn" and c["severity"] != "minor") for c in checks):
        return "amber"
    return "green"


def build_snapshot(env, col, now, settings, headline=None):
    checks = sorted(col.checks, key=lambda c: (STATUS_RANK[c["status"]], -SEVERITY_WEIGHT[c["severity"]],
                                               [k for k, _ in COMPONENTS].index(c["component"])
                                               if c["component"] in COMPONENT_LABEL else 9, c["id"]))
    counts = Counter(c["status"] for c in checks)
    collected = any(c["status"] != "unknown" for c in checks)
    score = score_checks(checks)
    m = dict(col.metrics)
    m["health_score"] = score
    for s_ in ("ok", "warn", "fail", "unknown"):
        m["checks_" + s_] = counts.get(s_, 0)
    m["open_critical"] = sum(1 for c in checks if c["status"] == "fail" and c["severity"] == "critical")
    if m.get("ctl.jobs_success_30d") is not None:
        m["est_hours_saved_30d"] = round(m["ctl.jobs_success_30d"] * settings["minutes_saved_per_job"] / 60.0, 1)
    if m.get("ctl.jobs_success_24h") is not None:
        m["est_hours_saved_24h"] = round(m["ctl.jobs_success_24h"] * settings["minutes_saved_per_job"] / 60.0, 1)
    comp_status = {}
    for key, _ in COMPONENTS:
        cs = [c["status"] for c in checks if c["component"] == key]
        if cs:
            comp_status[key] = {"status": worst([s for s in cs if s != "unknown"]) if any(
                s != "unknown" for s in cs) else "unknown", "ok": cs.count("ok"), "warn": cs.count("warn"),
                "fail": cs.count("fail"), "unknown": cs.count("unknown")}
    return {"name": env["name"], "label": env.get("label", env["name"]), "tier": env.get("tier", ""),
            "collected_at": iso(now), "status": rag(checks, collected), "score": score,
            "components": comp_status, "checks": checks, "metrics": m, "details": col.details,
            "info": col.info, "errors": col.errors, "headline": headline(col, m, settings) if headline else []}


_RX_URL = re.compile(r"https?://[^\s\"'<>]+")
_RX_IP = re.compile(r"\b(?:\d{1,3}\.){3}\d{1,3}\b")
_RX_FQDN = re.compile(r"\b(?:[a-zA-Z0-9-]+\.){2,}[a-zA-Z]{2,}\b")


def redact_value(v):
    if isinstance(v, str):
        v = _RX_URL.sub("<url>", v)
        v = _RX_IP.sub("<ip>", v)
        v = _RX_FQDN.sub(lambda mm: mm.group(0).split(".")[0] + ".<domain>", v)
        return v
    if isinstance(v, list):
        return [redact_value(x) for x in v]
    if isinstance(v, tuple):
        return tuple(redact_value(x) for x in v)
    if isinstance(v, dict):
        return {k: redact_value(x) for k, x in v.items()}
    return v


def load_json(path, default):
    try:
        with open(path, encoding="utf-8") as fh:
            return json.load(fh)
    except (OSError, ValueError):
        return default


def write_json(path, data):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".tmp")
    with open(tmp, "w", encoding="utf-8") as fh:
        json.dump(data, fh, indent=1, sort_keys=True, default=str)
    os.replace(tmp, path)


def previous_snapshot(out, today):
    snaps = sorted(p for p in (Path(out) / "data" / "snapshots").glob("*.json") if p.stem < today)
    return load_json(snaps[-1], {}) if snaps else {}


def update_history(out, today, snapshots, keep_days):
    hist = load_json(Path(out) / "history.json", {"version": 1, "days": {}})
    hist.setdefault("days", {})
    day = hist["days"].setdefault(today, {})
    for s in snapshots:
        day[s["name"]] = {"status": s["status"], "score": s["score"], "metrics": s["metrics"],
                          "label": s["label"], "tier": s["tier"]}
    cutoff = (datetime.strptime(today, "%Y-%m-%d") - timedelta(days=keep_days)).strftime("%Y-%m-%d")
    hist["days"] = {d: v for d, v in sorted(hist["days"].items()) if d >= cutoff}
    hist["updated"] = today
    write_json(Path(out) / "history.json", hist)
    return hist


def series(hist, env, key, dates):
    out = []
    for d in dates:
        e = (hist["days"].get(d) or {}).get(env)
        if not e:
            out.append(None)
        elif key in ("score", "status"):
            out.append(e.get(key))
        else:
            out.append((e.get("metrics") or {}).get(key))
    return out


def green_days(hist, env, dates, key_="status"):
    vals = [s for s in series(hist, env, key_, dates) if s]
    return (sum(1 for s in vals if s == "green"), len(vals))


# --------------------------------------------------------------------------- #
# HTML rendering (static, no JavaScript)
# --------------------------------------------------------------------------- #
CSS = """
:root{--bg:#f6f7f9;--card:#fff;--ink:#1c2230;--muted:#5d6678;--line:#e1e5ec;
--good:#17794a;--warn:#a96a00;--bad:#b83227;--neutral:#5d6678;--goodbg:#e4f4ea;--warnbg:#fdf0d5;--badbg:#fbe6e3;--neutralbg:#eceff3;
--s0:#1b66c9;--s1:#c4600c;--s2:#7a43b6;--s3:#0f8a8a;--s4:#b8327a;--s5:#5b6b00;--link:#1b66c9}
@media (prefers-color-scheme:dark){:root{--bg:#10141c;--card:#181e29;--ink:#e8ecf3;--muted:#9aa4b6;--line:#2a3243;
--good:#5fd29a;--warn:#f0b950;--bad:#ff8b7d;--neutral:#9aa4b6;--goodbg:#173626;--warnbg:#3b2f12;--badbg:#401e1a;--neutralbg:#232b3a;
--s0:#6aa6f5;--s1:#f0944a;--s2:#b48cf0;--s3:#4fd1d1;--s4:#f07ab8;--s5:#c3d64a;--link:#8ab8ff}}
*{box-sizing:border-box}body{margin:0;background:var(--bg);color:var(--ink);
font:14px/1.45 -apple-system,BlinkMacSystemFont,"Segoe UI",Roboto,Helvetica,Arial,sans-serif}
a{color:var(--link)}.wrap{max-width:1280px;margin:0 auto;padding:20px 20px 48px}
header{display:flex;flex-wrap:wrap;justify-content:space-between;align-items:flex-end;gap:12px;margin-bottom:16px}
h1{font-size:22px;margin:0}h2{font-size:16px;margin:0 0 4px}h3{font-size:14px;margin:12px 0 2px}.sub{color:var(--muted);font-size:12.5px}
.chips{display:flex;gap:8px;flex-wrap:wrap}.chip{border:1px solid var(--line);background:var(--card);border-radius:999px;padding:4px 12px;font-size:12.5px}
.chip b{font-weight:600}.dot{display:inline-block;width:9px;height:9px;border-radius:50%;margin-right:6px;background:var(--neutral)}
.dot.green{background:var(--good)}.dot.amber{background:var(--warn)}.dot.red{background:var(--bad)}
.banner{border-radius:8px;padding:10px 14px;margin-bottom:14px;border:1px solid var(--line)}
.banner.bad{background:var(--badbg);border-color:var(--bad)}.banner.warn{background:var(--warnbg);border-color:var(--warn)}
.banner ul{margin:4px 0 0 18px;padding:0}
.hero{display:grid;grid-template-columns:repeat(auto-fit,minmax(170px,1fr));gap:12px;margin-bottom:16px}
.card{background:var(--card);border:1px solid var(--line);border-radius:10px;padding:14px 16px}
.hero .card .v{font-size:27px;font-weight:650;line-height:1.1}.hero .card .l{color:var(--muted);font-size:12.5px;margin-top:4px}
.hero .card .t{color:var(--muted);font-size:11.5px;margin-top:2px}
.v.good{color:var(--good)}.v.warn{color:var(--warn)}.v.bad{color:var(--bad)}
section.card{margin-bottom:16px}.grid2{display:grid;grid-template-columns:repeat(auto-fit,minmax(400px,1fr));gap:16px}
.grid3{display:grid;grid-template-columns:repeat(auto-fit,minmax(200px,1fr));gap:10px;margin-top:8px}
.tile{border:1px solid var(--line);border-radius:8px;padding:10px 12px;border-left:5px solid var(--neutral)}
.tile.ok{border-left-color:var(--good)}.tile.warn{border-left-color:var(--warn)}.tile.fail{border-left-color:var(--bad)}
.tile b{display:block;margin-bottom:2px}
table{width:100%;border-collapse:collapse;margin-top:8px}th,td{padding:6px 8px;text-align:left;border-bottom:1px solid var(--line);vertical-align:top}
th{font-size:12px;color:var(--muted);font-weight:600}td.n,th.n{text-align:right;font-variant-numeric:tabular-nums}
tr:last-child td{border-bottom:0}td:first-child{white-space:nowrap}td.small{font-size:12.5px;color:var(--muted);max-width:420px}
.pill{display:inline-block;border-radius:999px;padding:1px 9px;font-size:12px;font-weight:600;white-space:nowrap}
.pill.ok,.pill.green{background:var(--goodbg);color:var(--good)}.pill.warn,.pill.amber{background:var(--warnbg);color:var(--warn)}
.pill.fail,.pill.red{background:var(--badbg);color:var(--bad)}.pill.unknown{background:var(--neutralbg);color:var(--neutral)}
.sev{font-size:11.5px;color:var(--muted);text-transform:uppercase;letter-spacing:.03em}
details{border:1px solid var(--line);border-radius:8px;margin-top:10px;padding:2px 12px;background:var(--card)}
summary{cursor:pointer;padding:8px 0;font-weight:600}.muted{color:var(--muted)}
svg text{fill:var(--muted);font-size:11px}svg .grid{stroke:var(--line)}svg .tgt{stroke:var(--muted);stroke-dasharray:4 4;fill:none}
""" + "".join("svg .l%d{stroke:var(--s%d);fill:none;stroke-width:2}svg .p%d{fill:var(--s%d)}.sw%d{background:var(--s%d)}\n"
              % (i, i, i, i, i, i) for i in range(6)) + """
.key{display:flex;flex-wrap:wrap;gap:6px 14px;font-size:12.5px;margin-top:4px}.sw{display:inline-block;width:10px;height:10px;border-radius:2px;margin-right:5px}
footer{color:var(--muted);font-size:12px;margin-top:20px}footer p{margin:4px 0}
.scroll{overflow-x:auto}.scroll.tall{max-height:380px;overflow:auto;border-top:1px solid var(--line)}
.scroll.tall th{position:sticky;top:0;background:var(--card);box-shadow:0 1px 0 var(--line)}
.spark polyline{stroke:var(--s0);fill:none;stroke-width:1.6}
.nav{display:flex;flex-wrap:wrap;gap:4px;border-bottom:1px solid var(--line);margin-bottom:16px}
.nav a{padding:8px 14px;text-decoration:none;color:var(--muted);border:1px solid transparent;border-bottom:0;
border-radius:8px 8px 0 0;margin-bottom:-1px;font-size:13px}
.nav a.on{background:var(--card);border-color:var(--line);color:var(--ink);font-weight:600}
.dom .domhead{display:flex;justify-content:space-between;align-items:center;gap:8px}
.dom .domscore{display:flex;align-items:center;gap:10px;margin:8px 0 2px}.dom .domscore .v{font-size:34px;font-weight:650}
.dom .v.good{color:var(--good)}.dom .v.warn{color:var(--warn)}.dom .v.bad{color:var(--bad)}
table.facts td{padding:5px 0}table.facts td.n{padding-left:12px}
"""

STATUS_LABEL = {"ok": "OK", "warn": "Warning", "fail": "Fail", "unknown": "Unknown",
                "green": "Green", "amber": "Amber", "red": "Red"}


def esc(x):
    return html.escape("" if x is None else str(x))


def pill(status):
    return '<span class="pill %s">%s</span>' % (esc(status), STATUS_LABEL.get(status, esc(status)))


def nice_max(v):
    if v <= 5:
        return 5
    mag = 10 ** (len(str(int(v))) - 1)
    for mm in (1, 2, 2.5, 5, 10):
        if v <= mm * mag:
            return mm * mag
    return 10 * mag


def svg_lines(labels, series_, width=620, height=220, ymax=None, ymin=0, unit="", target=None):
    """ymin="auto" zooms the y axis to the data (in steps of 10) - used for percentage KPIs."""
    """series_: list of (name, index, values). Gaps (None) are skipped."""
    pl, pr, pt, pb = 50, 14, 12, 28
    vals = [v for _, _, vs in series_ for v in vs if v is not None]
    top = ymax if ymax else nice_max(max(vals + [1] + ([target] if target else [])))
    if ymin == "auto":
        lo = min(vals + ([target] if target is not None else [])) if vals else 0
        bot = max(0, int(math.floor((lo - 5) / 10.0)) * 10)
    else:
        bot = ymin
    rng = (top - bot) or 1
    iw, ih = width - pl - pr, height - pt - pb
    n = max(len(labels), 2)
    X = lambda i: pl + iw * i / (n - 1)  # noqa: E731
    Y = lambda v: pt + ih - ih * (min(max(v, bot), top) - bot) / rng  # noqa: E731
    out = ['<svg viewBox="0 0 %d %d" width="100%%" role="img" aria-label="trend chart">' % (width, height)]
    for frac in (0, 0.5, 1):
        y = pt + ih - ih * frac
        out.append('<line class="grid" x1="%d" x2="%d" y1="%.1f" y2="%.1f"/>' % (pl, width - pr, y, y))
        out.append('<text x="%d" y="%.1f" text-anchor="end">%s%s</text>' % (pl - 6, y + 4, num(bot + rng * frac), unit))
    if target is not None:
        out.append('<line class="tgt" x1="%d" x2="%d" y1="%.1f" y2="%.1f"><title>target %s%s</title></line>'
                   % (pl, width - pr, Y(target), Y(target), target, unit))
    if labels:
        for i in sorted({0, len(labels) // 2, len(labels) - 1}):
            out.append('<text x="%.1f" y="%d" text-anchor="middle">%s</text>' % (X(i), height - 8, esc(labels[i][5:])))
    for name, idx, vs in series_:
        segs, cur = [], []
        for i, v in enumerate(vs):
            if v is None:
                if cur:
                    segs.append(cur)
                cur = []
            else:
                cur.append((X(i), Y(v)))
        if cur:
            segs.append(cur)
        for seg in segs:
            if len(seg) > 1:
                out.append('<polyline class="l%d" points="%s"/>' % (idx % 6, " ".join("%.1f,%.1f" % p for p in seg)))
        r = 3 if len(labels) <= 45 else 1.8
        for i, v in enumerate(vs):
            if v is not None:
                out.append('<circle class="p%d" cx="%.1f" cy="%.1f" r="%s"><title>%s %s: %s%s</title></circle>'
                           % (idx % 6, X(i), Y(v), r, esc(name), esc(labels[i]), num(v), unit))
    out.append("</svg>")
    return "".join(out)


def sparkline(values, width=110, height=26, top=100):
    pts = [(i, v) for i, v in enumerate(values) if v is not None]
    if len(pts) < 2:
        return '<span class="muted">&mdash;</span>'
    n = max(len(values) - 1, 1)
    p = " ".join("%.1f,%.1f" % (2 + (width - 4) * i / n, height - 2 - (height - 4) * min(v, top) / top) for i, v in pts)
    return '<svg class="spark" viewBox="0 0 %d %d" width="%d" height="%d"><polyline points="%s"/></svg>' % (
        width, height, width, height, p)


def key(names):
    return '<div class="key">%s</div>' % "".join(
        '<span><span class="sw sw%d"></span>%s</span>' % (i % 6, esc(n)) for i, n in enumerate(names))


def table(headers, rows, num_cols=(), tall=False):
    h = "".join('<th class="%s">%s</th>' % ("n" if i in num_cols else "", t) for i, t in enumerate(headers))
    body = "".join("<tr>%s</tr>" % "".join(
        '<td class="%s">%s</td>' % ("n" if i in num_cols else "", c) for i, c in enumerate(r)) for r in rows)
    if not rows:
        body = '<tr><td colspan="%d" class="muted">No data</td></tr>' % len(headers)
    return '<div class="scroll%s"><table><thead><tr>%s</tr></thead><tbody>%s</tbody></table></div>' % (
        " tall" if tall else "", h, body)


def card(value, label, cls="", target=""):
    return '<div class="card"><div class="v %s">%s</div><div class="l">%s</div>%s</div>' % (
        cls, value, label, '<div class="t">%s</div>' % target if target else "")


def vs_target(value, target, higher_is_better=True):
    if value is None or target is None:
        return ""
    ok = value >= target if higher_is_better else value <= target
    return "good" if ok else "bad"


def src_link(key_):
    title, url = SOURCES.get(key_, ("", ""))
    if not url:
        return ""
    return '<a href="%s" title="%s" rel="noopener">Ref</a>' % (esc(url), esc(title))


# --------------------------------------------------------------------------- #
# Site layout - one static site for every instance, served as-is by nginx/Apache
#   <out>/index.html            overview of all instances
#   <out>/env/<name>.html       engineering detail per instance
#   <out>/history.json, data/latest.json, data/checks_latest.csv, data/snapshots/
# --------------------------------------------------------------------------- #
NAV_CSS = """
.nav{display:flex;flex-wrap:wrap;gap:4px;border-bottom:1px solid var(--line);margin-bottom:16px}
.nav a{padding:8px 14px;text-decoration:none;color:var(--muted);border:1px solid transparent;border-bottom:0;
border-radius:8px 8px 0 0;margin-bottom:-1px;font-size:13px}
.nav a.on{background:var(--card);border-color:var(--line);color:var(--ink);font-weight:600}
.dom .domhead{display:flex;justify-content:space-between;align-items:center;gap:8px}
.dom .domscore{display:flex;align-items:center;gap:10px;margin:8px 0 2px}.dom .domscore .v{font-size:34px;font-weight:650}
.dom .v.good{color:var(--good)}.dom .v.warn{color:var(--warn)}.dom .v.bad{color:var(--bad)}
table.facts td{padding:5px 0}table.facts td.n{padding-left:12px}
.group{margin:6px 0 10px}.group h2{font-size:15px;margin:0 0 8px}
.inst{display:grid;grid-template-columns:repeat(auto-fit,minmax(300px,1fr));gap:16px;margin-bottom:16px}
.inst .card{margin:0}.tag{font-size:11.5px;color:var(--muted);border:1px solid var(--line);border-radius:999px;padding:0 8px;margin-left:6px}
"""


def tier_group(s):
    tier = (s.get("tier") or "").lower()
    for label, tiers in TIER_GROUPS:
        if tier in tiers:
            return label
    return "Non-production"


def age_hours(s, now):
    dt = parse_dt(s.get("collected_at"))
    return (now - dt).total_seconds() / 3600.0 if dt else None


def is_stale(s, now, settings):
    h = age_hours(s, now)
    return h is not None and h > float(settings.get("stale_after_h") or 26)


def local_time(s, cfg):
    dt = parse_dt(s.get("collected_at"))
    if not dt:
        return "n/a"
    return dt.astimezone(cfg.get("_tz") or UTC).strftime("%Y-%m-%d %H:%M %Z")


def kcell(v, tgt=None, hib=True, suffix=""):
    """KPI cell: green / red pill when a target exists."""
    if v is None:
        return '<span class="muted">&mdash;</span>'
    cls = {"good": "ok", "bad": "fail"}.get(vs_target(v, tgt, hib) if tgt is not None else "", "")
    return '<span class="pill %s">%s</span>' % (cls, num(v, suffix)) if cls else num(v, suffix)


def status_card(snaps, label):
    if not snaps:
        return card("&mdash;", label)
    if len(snaps) == 1:
        st = snaps[0]["status"]
        return card(STATUS_LABEL.get(st, st), label, {"green": "good", "amber": "warn", "red": "bad"}.get(st, ""))
    st = Counter(s["status"] for s in snaps)
    return card("%d / %d / %d" % (st["green"], st["amber"], st["red"]), label + " (green / amber / red)",
                "bad" if st["red"] else ("warn" if st["amber"] or st["unknown"] else "good"),
                "%d unknown" % st["unknown"] if st["unknown"] else "")


def green_cell(hist, s, dates30, target):
    g, n = green_days(hist, s["name"], dates30)
    return kcell(pct(g, n), target, True, "%") + (' <span class="muted">(%d/%d)</span>' % (g, n) if n else "")


def common_kpis(spec, snaps, hist, dates30, cfg):
    t = cfg["kpi_targets"]
    return [("%s health score" % spec.short, ">= %s" % t["health_score"],
             [kcell(s["score"], t["health_score"]) for s in snaps]),
            ("Green days, last 30", ">= %s%%" % t["green_days_pct"],
             [green_cell(hist, s, dates30, t["green_days_pct"]) for s in snaps])]


def nav(active, root, snaps):
    """Tabs: Overview, then one tab per AAP instance (with its current status dot)."""
    links = [("overview", "index.html", "Overview", "")]
    links += [("env-" + s["name"], "env/%s.html" % s["name"], s["label"],
               '<span class="dot %s" title="%s"></span>' % (esc(s["status"]), esc(STATUS_LABEL.get(s["status"], ""))))
              for s in snaps]
    return '<nav class="nav" aria-label="AAP instances">%s</nav>' % "".join(
        '<a class="%s" href="%s%s"%s>%s%s</a>' % ("on" if k == active else "", root, href,
                                                ' aria-current="page"' if k == active else "", dot, esc(lbl))
        for k, href, lbl, dot in links)


def page_header(title_html, sub_html, chips_html=""):
    return ('<header><div><h1>%s</h1><div class="sub">%s</div></div><div class="chips">%s</div></header>'
            % (title_html, sub_html, chips_html))


def footer(cfg, settings, args, data_root):
    srcs = " &middot; ".join('<a href="%s" rel="noopener">%s</a>' % (esc(u), esc(t))
                            for k, (t, u) in SOURCES.items() if u)
    data = ('Data: <a href="%sdata/latest.json">latest.json</a> &middot; <a href="%sdata/checks_latest.csv">checks CSV</a>'
            ' &middot; <a href="%shistory.json">history.json</a>. ' % (data_root, data_root, data_root))
    hours = "Hours saved is an estimate: successful jobs x %s minutes. " % settings["minutes_saved_per_job"]
    return ('<footer><p>%s v%s. Read-only: every call is an HTTP GET to the AAP API with a per-instance read-only '
            'token. %s%s</p><p>%sHealth checks follow Red Hat guidance: %s</p></footer>' % (
                SCRIPT, VERSION, data, "Hostnames and URLs are redacted." if args.redact else "", hours, srcs))


def page(title, body):
    return ('<!doctype html><html lang="en"><head><meta charset="utf-8"><meta name="viewport" '
            'content="width=device-width,initial-scale=1"><title>%s</title><style>%s%s</style></head>'
            '<body><div class="wrap">%s</div></body></html>' % (esc(title), CSS, NAV_CSS, body))


def instance_panel(s, hist, dates30, cfg, now):
    t, M = cfg["kpi_targets"], s["metrics"]
    g, n = green_days(hist, s["name"], dates30)
    stale = is_stale(s, now, cfg["settings"])
    facts = "".join('<tr><td>%s</td><td class="n">%s</td></tr>' % (esc(a), esc(b).replace("&amp;mdash;", "&mdash;"))
                    for a, b in s.get("headline") or [])
    return ('<section class="card dom"><div class="domhead"><h2>%s<span class="tag">%s</span></h2>%s</div>'
            '<div class="domscore"><span class="v %s">%s</span><span class="muted"> health score &middot; target %s'
            '</span>%s</div><div class="sub">%d ok, %d warn, %d fail, %d unknown &middot; green %s of last %s days '
            '&middot; %d open critical</div><div class="sub">collected %s%s</div><table class="facts">%s</table>'
            '<p><a href="env/%s.html"><b>Open %s detail</b></a></p></section>' % (
                esc(s["label"]), esc(s.get("tier") or "-"), pill(s["status"]), vs_target(s["score"], t["health_score"]),
                num(s["score"]), t["health_score"], sparkline(series(hist, s["name"], "score", dates30)),
                M.get("checks_ok", 0), M.get("checks_warn", 0), M.get("checks_fail", 0), M.get("checks_unknown", 0),
                num(g), num(n), M.get("open_critical", 0), esc(local_time(s, cfg)),
                ' <span class="pill warn">stale</span>' if stale else "", facts, esc(s["name"]), esc(s["label"])))


def render_overview(spec, snaps, hist, cfg, now, now_local, args):
    """One page for every instance: status, KPIs vs target, trends, open issues."""
    settings = cfg["settings"]
    all_dates = sorted(hist["days"])
    dates, dates30 = all_dates[-args.chart_days:], all_dates[-30:]
    title = cfg.get("dashboard_title", "AAP 2.6 Multi-Instance Health")
    chips = '<span class="chip"><b>Refreshed this run</b> %s</span>' % esc(
        ", ".join(meta_label for meta_label in args._refreshed) or "none")
    P = [nav("overview", "", snaps),
         page_header(esc(title), "%d Ansible Automation Platform instances &middot; AAP APIs only &middot; generated %s "
                     "&middot; %d days of history" % (len(snaps), esc(now_local.strftime("%Y-%m-%d %H:%M %Z")),
                                                       len(all_dates)), chips)]
    problems = ["<b>%s</b> %s: %s" % (esc(s["label"]), esc(e["section"]), esc(e["error"])) for s in snaps
                for e in s["errors"]]
    if problems:
        P.append('<div class="banner warn"><b>Data collection problems</b> - affected checks are reported as Unknown.'
                 '<ul>%s</ul></div>' % "".join("<li>%s</li>" % p for p in problems[:16]))
    stale = [s for s in snaps if is_stale(s, now, settings)]
    if stale:
        P.append('<div class="banner warn"><b>Stale results</b> - not refreshed in the last %s hours: %s.</div>' % (
            num(settings["stale_after_h"]), ", ".join("%s (collected %s)" % (esc(s["label"]), esc(local_time(s, cfg)))
                                                     for s in stale)))
    P.append('<div class="hero">%s</div>' % "".join(spec.hero_cards(snaps, cfg)))
    groups = []
    for label in [g for g, _ in TIER_GROUPS] + ["Non-production"]:
        members = [s for s in snaps if tier_group(s) == label]
        if members:
            groups.append('<div class="group"><h2>%s</h2><div class="inst">%s</div></div>' % (
                esc(label), "".join(instance_panel(s, hist, dates30, cfg, now) for s in members)))
    P.append("".join(groups))
    rows = []
    for s in snaps:
        g, n = green_days(hist, s["name"], dates30)
        issues = sum(1 for c in s["checks"] if c["status"] in ("fail", "warn"))
        rows.append(['<a href="env/%s.html"><b>%s</b></a>' % (esc(s["name"]), esc(s["label"])), esc(s["tier"]),
                     pill(s["status"]), num(s["score"]), sparkline(series(hist, s["name"], "score", dates30))]
                    + spec.scorecard_cells(s, cfg) + ["%s / %s" % (num(g), num(n)), num(issues)])
    head = ["Instance", "Tier", "Status", "Score", "Score, 30d"] + list(spec.scorecard_headers) + \
        ["Green days", "Open issues"]
    nums = (3,) + tuple(5 + i for i in spec.scorecard_nums) + (len(head) - 2, len(head) - 1)
    P.append('<section class="card"><h2>Instance scorecard</h2><div class="sub">Status is Red when any critical check '
             'fails, Amber when any check fails or a critical/major check warns, otherwise Green. Each instance is '
             'scored against its own thresholds. Select an instance for engineering detail.</div>%s</section>'
             % table(head, rows, nums))
    names = [s["label"] for s in snaps]
    krows = [[esc(lbl), '<span class="muted">%s</span>' % esc(tgt)] + cells
             for lbl, tgt, cells in spec.kpi_rows(snaps, hist, dates30, cfg)]
    P.append('<section class="card"><h2>Key performance indicators vs target</h2><div class="sub">For management '
             'review. Green pill = target met, red pill = target missed.</div>%s</section>' % table(
                 ["KPI", "Target"] + [esc(n) for n in names], krows))
    charts = []
    for title_, key_, unit, ymax, target, sub, ymin in spec.charts(cfg):
        sers = [(s["label"], i, series(hist, s["name"], key_, dates)) for i, s in enumerate(snaps)]
        charts.append('<section class="card"><h2>%s</h2><div class="sub">%s</div>%s%s</section>' % (
            esc(title_), esc(sub), svg_lines(dates, sers, ymax=ymax, ymin=ymin, unit=unit, target=target), key(names)))
    P.append('<div class="grid2">%s</div>' % "".join(charts))
    issues = [(STATUS_RANK[c["status"]], -SEVERITY_WEIGHT[c["severity"]], s, c) for s in snaps for c in s["checks"]
              if c["status"] in ("fail", "warn")]
    issues.sort(key=lambda x: (x[0], x[1], tier_group(x[2]) != "Production", x[2]["label"]))
    P.append('<section class="card"><h2>Open issues, all instances</h2><div class="sub">Failures first, then warnings, '
             'by severity; Production first.</div>%s</section>' % table(
                 ["Instance", "Status", "Severity", "Component", "Check", "Value", "What to do"],
                 [['<a href="env/%s.html">%s</a>' % (esc(s["name"]), esc(s["label"])), pill(c["status"]),
                   '<span class="sev">%s</span>' % esc(c["severity"]), esc(COMPONENT_LABEL.get(c["component"])),
                   esc(c["title"]), esc(c["value"]), '<span class="muted">%s</span>' % esc(c["hint"] or c["detail"])]
                  for _, _, s, c in issues[:120]], tall=True))
    P.append(footer(cfg, settings, args, ""))
    return page(title, "".join(P))


def render_env(spec, s, snaps, hist, cfg, now, args):
    """Engineering / support detail for one instance."""
    t = cfg["kpi_targets"]
    dates = sorted(hist["days"])[-args.chart_days:]
    M, info = s["metrics"], s["info"]
    P = [nav("env-" + s["name"], "../", snaps)]
    chips = "".join('<span class="chip"><b>%s</b> %s</span>' % (lbl, esc(info[k])) for lbl, k in spec.env_chips
                    if info.get(k))
    P.append(page_header('<span class="dot %s"></span>%s - AAP health' % (s["status"], esc(s["label"])),
                         "%s &middot; %s &middot; engineering detail &middot; collected %s%s" % (
                             esc(tier_group(s)), esc(s["tier"]), esc(local_time(s, cfg)),
                             ' <span class="pill warn">stale</span>' if is_stale(s, now, cfg["settings"]) else ""),
                         chips))
    if s["errors"]:
        P.append('<div class="banner warn"><b>Collection problems</b><ul>%s</ul></div>' % "".join(
            "<li>%s: %s</li>" % (esc(e["section"]), esc(e["error"])) for e in s["errors"]))
    cards = [card(num(s["score"]), "%s health score" % spec.short, vs_target(s["score"], t["health_score"]),
                  "target %s" % t["health_score"]),
             card("%d / %d / %d" % (M.get("checks_ok", 0), M.get("checks_warn", 0), M.get("checks_fail", 0)),
                  "Checks ok / warn / fail", "", "%d unknown" % M.get("checks_unknown", 0))]
    P.append('<div class="hero">%s</div>' % "".join(cards + spec.env_cards(s, cfg)))
    tiles = []
    for k, lbl in COMPONENTS:
        c = s["components"].get(k)
        if c:
            tiles.append('<div class="tile %s"><b>%s</b>%s <span class="muted">%d ok, %d warn, %d fail, %d unknown'
                         '</span></div>' % (c["status"], esc(lbl), pill(c["status"]), c["ok"], c["warn"], c["fail"],
                                            c["unknown"]))
    P.append('<section class="card"><h2>Components</h2><div class="grid3">%s</div></section>' % "".join(tiles))
    for k, lbl in COMPONENTS:
        rows = [[pill(c["status"]), '<span class="sev">%s</span>' % esc(c["severity"]), esc(c["title"]), esc(c["value"]),
                 '<span class="muted">%s</span>' % esc(c["detail"]), '<span class="muted">%s</span>' % esc(c["hint"]),
                 src_link(c.get("source"))] for c in s["checks"] if c["component"] == k]
        if rows:
            P.append('<section class="card"><h2>%s checks</h2>%s</section>' % (esc(lbl), table(
                ["Status", "Severity", "Check", "Value", "Detail", "What to do", "Guidance"], rows)))
    charts = []
    for title_, keys, unit, ymax, target, ymin in spec.env_charts(cfg):
        sers = [(lbl, i, series(hist, s["name"], k_, dates)) for i, (lbl, k_) in enumerate(keys)]
        if any(v is not None for _, _, vs in sers for v in vs):
            charts.append('<section class="card"><h2>%s</h2>%s%s</section>' % (
                esc(title_), svg_lines(dates, sers, ymax=ymax, ymin=ymin, unit=unit, target=target),
                key([lbl for lbl, _ in keys])))
    P.append('<h2 style="margin:18px 0 8px">Trends (%d days)</h2><div class="grid2">%s</div>' % (
        len(dates), "".join(charts)))
    parts = ['<details><summary>%s (%d)</summary>%s</details>' % (esc(title_), len(rows), table(
        headers, rows, nums, tall=True)) for title_, headers, rows, nums in spec.env_details(s)]
    P.append('<section class="card"><h2>Diagnostics for platform engineers and support</h2><p class="sub">Gathered on every run by the collectors in this repository (collectors/*.py).</p>%s</section>' % "".join(parts))
    P.append(footer(cfg, cfg["settings"], args, "../"))
    return page("%s - AAP health" % s["label"], "".join(P))


def write_text(path, text):
    """Atomic write so the web server never serves a half-written page."""
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name("." + path.name + ".tmp")
    tmp.write_text(text, encoding="utf-8")
    os.chmod(tmp, 0o644)
    os.replace(tmp, path)


def write_csv(path, snaps):
    buf = io.StringIO()
    w = csv.writer(buf)
    w.writerow(["instance", "label", "tier", "collected_at", "component", "check_id", "title", "status", "severity",
                "value", "detail", "hint", "guidance_url"])
    for s in snaps:
        for c in s["checks"]:
            w.writerow([s["name"], s["label"], s["tier"], s["collected_at"], c["component"], c["id"], c["title"],
                        c["status"], c["severity"], c["value"], c["detail"], c["hint"],
                        SOURCES.get(c.get("source"), ("", ""))[1]])
    write_text(path, buf.getvalue())


# --------------------------------------------------------------------------- #
# Config and main
# --------------------------------------------------------------------------- #
def load_config(path):
    with open(path, encoding="utf-8") as fh:
        cfg = json.load(fh)
    envs = cfg.get("environments") or cfg.get("instances") or []
    if not envs:
        raise ValueError("config has no environments")
    cfg["environments"] = envs
    seen, urls = set(), {}
    for e in envs:
        if not e.get("name") or not re.match(r"^[a-z0-9][a-z0-9_-]*$", e["name"]):
            raise ValueError("each instance needs a lowercase name (letters, digits, - or _): %r" % e.get("name"))
        if e["name"] in seen:
            raise ValueError("duplicate instance name %s" % e["name"])
        seen.add(e["name"])
        e.setdefault("label", e["name"])
        e.setdefault("tier", e["name"])
        if e.get("enabled", True) and not e.get("aap_url"):
            raise ValueError("instance %s has no aap_url" % e["name"])
        u = (e.get("aap_url") or "").rstrip("/").lower()
        if u and u in urls and e.get("enabled", True):
            log("warning: instances %s and %s use the same aap_url" % (urls[u], e["name"]))
        urls.setdefault(u, e["name"])
    cfg["thresholds"] = dict(DEFAULT_THRESHOLDS, **(cfg.get("thresholds") or {}))
    cfg["kpi_targets"] = dict(DEFAULT_KPI_TARGETS, **(cfg.get("kpi_targets") or {}))
    cfg["settings"] = dict(DEFAULT_SETTINGS, **(cfg.get("settings") or {}))
    for k in DEFAULT_SETTINGS:
        if k in cfg:
            cfg["settings"][k] = cfg[k]
    return cfg


def report_now(cfg, as_of):
    tz = UTC
    try:
        from zoneinfo import ZoneInfo  # Python 3.9+
        tz = ZoneInfo(cfg.get("report_tz", "UTC"))
    except Exception:  # noqa: BLE001
        tz = UTC
    cfg["_tz"] = tz
    if as_of:
        local = datetime.strptime(as_of, "%Y-%m-%d").replace(hour=22, tzinfo=tz)
    else:
        local = datetime.now(tz)
    cfg["_now"] = iso(local.astimezone(UTC))
    return local.astimezone(UTC), local


def serve(out, port):
    import functools
    import http.server
    handler = functools.partial(http.server.SimpleHTTPRequestHandler, directory=str(out))
    log("Serving %s on http://0.0.0.0:%d/ (Ctrl+C to stop)" % (out, port))
    http.server.ThreadingHTTPServer(("0.0.0.0", port), handler).serve_forever()


def shown_environments(cfg):
    """Instances that belong on the site: enabled, filtered by settings.only_tiers."""
    envs = [e for e in cfg["environments"] if e.get("enabled", True)]
    tiers = cfg["settings"].get("only_tiers")
    if tiers:
        envs = [e for e in envs if e.get("tier") in tiers]
    return envs


def select_environments(cfg, only):
    """Instances to collect now: --env names (must exist) or every shown instance."""
    if not only:
        return shown_environments(cfg)
    names = {e["name"] for e in cfg["environments"]}
    unknown = [n for n in only if n not in names]
    if unknown:
        raise ValueError("unknown instance(s) %s; configured: %s" % (", ".join(unknown), ", ".join(sorted(names))))
    return [e for e in cfg["environments"] if e["name"] in only]


def failed_snapshot(env, now, msg):
    chk = {"id": "gateway.collect.instance", "component": "gateway", "title": "Collect: instance", "status": "unknown",
           "severity": "minor", "value": "error", "detail": short(msg, 600),
           "hint": "Run with --env %s without -q to see the traceback" % env["name"], "source": ""}
    return {"name": env["name"], "label": env.get("label", env["name"]), "tier": env.get("tier", ""),
            "collected_at": iso(now), "status": "unknown", "score": None, "components": {}, "checks": [chk],
            "metrics": {"health_score": None, "checks_ok": 0, "checks_warn": 0, "checks_fail": 0,
                        "checks_unknown": 1, "open_critical": 0},
            "details": {}, "info": {}, "errors": [{"component": "gateway", "section": "instance", "error": short(msg)}],
            "headline": []}


def collect_env(spec, env, cfg, now, prev, quiet):
    """Collect one instance. Never raises: a broken instance becomes an Unknown snapshot."""
    try:
        t = dict(cfg["thresholds"], **(env.get("thresholds") or {}))
        settings = dict(cfg["settings"])
        for k in ("minutes_saved_per_job", "check_tls_cert"):
            if k in env:
                settings[k] = env[k]
        col = collectors.run_instance(env, settings, t, now, prev, quiet)
        return build_snapshot(env, col, now, settings, spec.headline)
    except Exception as exc:  # noqa: BLE001 - isolate instances from each other
        log("  [%s] collector crashed: %s" % (env["name"], exc))
        return failed_snapshot(env, now, "%s: %s" % (type(exc).__name__, exc))


def acquire_lock(path):
    """Non-blocking exclusive lock so cron and manual runs never overlap. Returns the handle or None."""
    if fcntl is None:
        return open(os.devnull, "w")
    Path(path).parent.mkdir(parents=True, exist_ok=True)
    fh = open(path, "a+")
    try:
        fcntl.flock(fh, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError:
        fh.close()
        return None
    fh.seek(0)
    fh.truncate()
    fh.write("%d %s\n" % (os.getpid(), iso(datetime.now(UTC))))
    fh.flush()
    return fh


def check_config(cfg):
    """Print each instance, its URL and where its token comes from (never the token). 0 = ready."""
    shown = {e["name"] for e in shown_environments(cfg)}
    ok = True
    print("%-14s %-16s %-6s %-8s %-44s %s" % ("NAME", "LABEL", "TIER", "RUN", "AAP URL", "TOKEN"))
    for e in cfg["environments"]:
        tok, where, warn = resolve_token(e)
        run = "yes" if e["name"] in shown else "no"
        state = ("found in %s" % where) if tok else ("MISSING (%s)" % where)
        if run == "yes" and not tok:
            ok = False
        print("%-14s %-16s %-6s %-8s %-44s %s%s" % (e["name"], short(e["label"], 16), e.get("tier", ""), run,
                                                  short(e.get("aap_url", ""), 44), state,
                                                  ("; WARNING " + warn) if warn else ""))
        if e.get("ca_bundle") and not os.path.exists(e["ca_bundle"]):
            print("%-14s ca_bundle %s does not exist" % ("", e["ca_bundle"]))
            ok = False
    print()
    print("Collectors run for every instance (all part of this repository):")
    for name, path, title in collectors.describe():
        print("  %-11s %-24s %s" % (name, title, os.path.relpath(path, HERE)))
    print("config OK" if ok else "config has problems (see above)")
    return 0 if ok else 2


def run_dashboard(spec, argv=None):
    ap = argparse.ArgumentParser(description="AAP multi-instance daily health dashboard (read-only, AAP APIs only)")
    ap.add_argument("-c", "--config", default=os.environ.get("AAP_HEALTH_CONFIG", "environments.json"))
    ap.add_argument("-o", "--out", default=os.environ.get("AAP_HEALTH_OUT", "site"),
                    help="web server document root for the dashboard (e.g. /var/www/aap-health)")
    ap.add_argument("-e", "--env", action="append", help="only refresh these instance names (repeatable)")
    ap.add_argument("--as-of", help="YYYY-MM-DD: label the run with this date (tests / backfill)")
    ap.add_argument("--chart-days", type=int, default=90, help="days shown on trend charts (default 90)")
    ap.add_argument("--keep-days", type=int, default=400, help="days kept in history and snapshots")
    ap.add_argument("--redact", action="store_true", help="mask hostnames, URLs and IPs in published output")
    ap.add_argument("--fail-on", choices=["fail", "warn"], help="exit 3 when an instance is red (fail) or amber+")
    ap.add_argument("--workers", type=int, default=4, help="instances collected in parallel (default 4)")
    ap.add_argument("--lock-file", help="default <out>/.aap-health.lock")
    ap.add_argument("--check-config", action="store_true", help="validate the config and token sources, then exit")
    ap.add_argument("--serve", type=int, metavar="PORT", help="serve the site after writing it (local preview)")
    ap.add_argument("-q", "--quiet", action="store_true")
    ap.add_argument("--version", action="version", version=VERSION)
    args = ap.parse_args(argv)
    try:
        cfg = load_config(args.config)
        envs = select_environments(cfg, args.env)
    except (OSError, ValueError) as exc:
        log("config error: %s" % exc)
        return 2
    if args.check_config:
        return check_config(cfg)
    if args.redact or cfg.get("redact"):
        args.redact = True
    if not envs:
        log("no instances to check (check enabled / settings.only_tiers / --env)")
        return 2
    out = Path(args.out)
    lock = acquire_lock(args.lock_file or out / ".aap-health.lock")
    if lock is None:
        log("another run is in progress (lock %s held); nothing done" % (args.lock_file or out / ".aap-health.lock"))
        return 4
    try:
        return _run(spec, cfg, envs, args, out)
    finally:
        lock.close()


def _run(spec, cfg, envs, args, out):
    now, now_local = report_now(cfg, args.as_of)
    today = now_local.strftime("%Y-%m-%d")
    prev = previous_snapshot(out, today)
    prev_envs = {e["name"]: e for e in prev.get("environments") or []}
    existing = {e["name"]: e for e in (load_json(out / "data" / "latest.json", {}) or {}).get("environments") or []}
    log("%s %s - %s - %s" % (SCRIPT, VERSION, today, ", ".join(e["name"] for e in envs)), args.quiet)
    with ThreadPoolExecutor(max_workers=max(1, min(args.workers, len(envs)))) as pool:
        futs = [pool.submit(collect_env, spec, e, cfg, now, prev_envs.get(e["name"]), args.quiet) for e in envs]
        fresh = [f.result() for f in futs]
    if args.redact:
        fresh = [redact_value(s) for s in fresh]
    # Merge: instances not refreshed this run keep their newest result so the overview stays complete.
    by_name = dict(existing)
    by_name.update({s["name"]: s for s in fresh})
    order = [e["name"] for e in cfg["environments"]]
    shown = {e["name"] for e in shown_environments(cfg)} | {s["name"] for s in fresh}
    meta = {e["name"]: e for e in cfg["environments"]}
    snaps = []
    for name in order:
        if name in shown and name in by_name:
            s = by_name[name]
            s["label"], s["tier"] = meta[name].get("label", name), meta[name].get("tier", s.get("tier", ""))
            snaps.append(s)
    snapshot = {"date": today, "generated": iso(now), "version": VERSION, "dashboard": "aap-multi-instance",
                "refreshed": [s["name"] for s in fresh], "environments": snaps}
    write_json(out / "data" / "latest.json", snapshot)
    write_json(out / "data" / "snapshots" / ("%s.json" % today), snapshot)
    cutoff = (datetime.strptime(today, "%Y-%m-%d") - timedelta(days=args.keep_days)).strftime("%Y-%m-%d")
    for p in (out / "data" / "snapshots").glob("*.json"):
        if p.stem < cutoff:
            p.unlink()
    hist = update_history(out, today, fresh, args.keep_days)
    args._refreshed = [s["label"] for s in fresh]
    write_text(out / "index.html", render_overview(spec, snaps, hist, cfg, now, now_local, args))
    names = {s["name"] for s in snaps}
    for s in snaps:
        write_text(out / "env" / ("%s.html" % s["name"]), render_env(spec, s, snaps, hist, cfg, now, args))
    for p in (out / "env").glob("*.html"):
        if p.stem not in names:
            p.unlink()
    write_csv(out / "data" / "checks_latest.csv", snaps)
    write_text(out / ".nojekyll", "")
    for s in fresh:
        log("  %-14s %-7s score %-5s  ok %d  warn %d  fail %d  unknown %d" % (
            s["name"], s["status"], s["score"], s["metrics"]["checks_ok"], s["metrics"]["checks_warn"],
            s["metrics"]["checks_fail"], s["metrics"]["checks_unknown"]), args.quiet)
    log("Wrote %s (%d instances, %d refreshed)" % (out / "index.html", len(snaps), len(fresh)), args.quiet)
    code = None
    if args.fail_on:
        bad = {"fail": ("red",), "warn": ("red", "amber")}[args.fail_on]
        if any(s["status"] in bad for s in fresh):
            code = 3
    if args.serve:
        serve(out, args.serve)
    if code:
        return code
    collected = [s for s in fresh if s["status"] != "unknown"]
    if not collected:
        return 2
    if len(collected) < len(fresh) or any(s["errors"] for s in fresh):
        return 1
    return 0


# --------------------------------------------------------------------------- #
# Dashboard definition
# --------------------------------------------------------------------------- #
class AapDashboard:
    """What the overview and instance pages show. One object, used by run_dashboard()."""
    label = "Ansible Automation Platform"
    short = "AAP"
    env_chips = (("Site", "site"), ("Controller", "controller_version"), ("API user", "api_user"), ("Redis", "redis_mode"),
                 ("Subscription", "subscription"), ("Certificate expires", "cert_expires"),
                 ("Token from", "token_source"))

    def headline(self, col, m, settings):
        return [("Job success, 24h", num(m.get("ctl.success_rate_24h"), "%")),
                ("Jobs, 24h", num(m.get("ctl.jobs_24h"))),
                ("Est. hours saved, 30d", num(m.get("est_hours_saved_30d"))),
                ("Peak capacity used", num(m.get("ctl.capacity_used_pct"), "%")),
                ("Subscription days left", num(m.get("ctl.license_days_left"))),
                ("Controller", col.info.get("controller_version") or "n/a")]

    def hero_cards(self, snaps, cfg):
        t, settings = cfg["kpi_targets"], cfg["settings"]
        S = lambda k: sum(s["metrics"].get(k) or 0 for s in snaps)  # noqa: E731
        scores = [s["score"] for s in snaps if s["score"] is not None]
        avg = round(statistics.mean(scores), 1) if scores else None
        succ, failed = S("ctl.jobs_success_24h"), S("ctl.jobs_failed_24h")
        rate = pct(succ, succ + failed)
        crit = S("open_critical")
        prod = [s for s in snaps if tier_group(s) == "Production"]
        nonprod = [s for s in snaps if tier_group(s) != "Production"]
        prod_crit = sum(s["metrics"].get("open_critical") or 0 for s in prod)
        one = len(snaps) == 1
        return [status_card(prod, "Production instances"),
                status_card(nonprod, "Non-production instances"),
                card(num(prod_crit), "Open critical issues, Production", "bad" if prod_crit else "good",
                     "%s across all instances" % num(crit)),
                card(num(avg), "AAP health score" if one else "Average health score, all instances",
                     vs_target(avg, t["health_score"]), "target %s" % t["health_score"]),
                card(num(rate, "%"), "Job success rate, 24h", vs_target(rate, t["job_success_pct"]),
                     "target %s%% &middot; %s jobs" % (t["job_success_pct"], num(S("ctl.jobs_24h")))),
                card(num(round(S("est_hours_saved_30d"))), "Estimated hours saved, 30d", "",
                     "%s min per successful job (estimate)" % settings["minutes_saved_per_job"])]

    scorecard_headers = ("Success 24h", "Jobs 24h", "Capacity used", "Subscription days", "Cert days",
                         "Controller", "Collected")
    scorecard_nums = (0, 1, 2, 3, 4)

    def scorecard_cells(self, s, cfg):
        M = s["metrics"]
        return [num(M.get("ctl.success_rate_24h"), "%"), num(M.get("ctl.jobs_24h")),
                num(M.get("ctl.capacity_used_pct"), "%"), num(M.get("ctl.license_days_left")),
                num(M.get("gw.cert_days_left")), esc(s["info"].get("controller_version") or "n/a"),
                esc(local_time(s, cfg)) + (' <span class="pill warn">stale</span>' if is_stale(
                    s, parse_dt(cfg.get("_now")) or datetime.now(UTC), cfg["settings"]) else "")]

    def kpi_rows(self, snaps, hist, dates30, cfg):
        t, th = cfg["kpi_targets"], cfg["thresholds"]
        M = lambda s, k: s["metrics"].get(k)  # noqa: E731
        return common_kpis(self, snaps, hist, dates30, cfg) + [
            ("Job success rate, 24h", ">= %s%%" % t["job_success_pct"],
             [kcell(M(s, "ctl.success_rate_24h"), t["job_success_pct"], True, "%") for s in snaps]),
            ("Job success rate, 30d", ">= %s%%" % t["job_success_pct"],
             [kcell(M(s, "ctl.success_rate_30d"), t["job_success_pct"], True, "%") for s in snaps]),
            ("Jobs run, 30d", "", [kcell(M(s, "ctl.jobs_30d")) for s in snaps]),
            ("Est. hours saved, 30d", "estimate", [kcell(M(s, "est_hours_saved_30d")) for s in snaps]),
            ("Peak capacity used", "<= %s%%" % t["capacity_used_pct"],
             [kcell(M(s, "ctl.capacity_used_pct"), t["capacity_used_pct"], False, "%") for s in snaps]),
            ("Managed hosts / licensed", "",
             ["%s / %s" % (num(M(s, "ctl.hosts_used")), num(M(s, "ctl.hosts_licensed"))) for s in snaps]),
            ("Subscription days left", ">= %s" % t["license_days_left"],
             [kcell(M(s, "ctl.license_days_left"), t["license_days_left"]) for s in snaps]),
            ("Gateway certificate days left", ">= %s" % t["cert_min_days"],
             [kcell(M(s, "gw.cert_days_left"), t["cert_min_days"]) for s in snaps]),
            ("Active users, 30d", "", [kcell(M(s, "gw.users_active_30d")) for s in snaps]),
            ("EDA activations running / enabled", "",
             ["%s / %s" % (num(M(s, "eda.activations_running")), num(M(s, "eda.activations_enabled")))
              for s in snaps]),
            ("EDA rules fired, 24h", "", [kcell(M(s, "eda.rules_fired_24h")) for s in snaps]),
            ("Hub storage used", "<= %s%%" % th["hub_storage_warn_pct"],
             [kcell(M(s, "hub.storage_used_pct"), th["hub_storage_warn_pct"], False, "%") for s in snaps]),
            ("Open critical issues", "= %s" % t["open_critical"],
             [kcell(M(s, "open_critical"), t["open_critical"], False) for s in snaps]),
        ]

    def charts(self, cfg):
        t, settings = cfg["kpi_targets"], cfg["settings"]
        return [
            ("AAP health score", "score", "", 100, t["health_score"], "Weighted share of AAP checks passing; "
             "dashed = target", "auto"),
            ("Job success rate, 24h", "ctl.success_rate_24h", "%", 100, t["job_success_pct"],
             "Successful / (successful + failed + error)", "auto"),
            ("Jobs per day", "ctl.jobs_24h", "", None, None, "Jobs finished in the 24h before each run", 0),
            ("Estimated hours saved per day", "est_hours_saved_24h", "h", None, None,
             "Successful jobs x %s min" % settings["minutes_saved_per_job"], 0),
            ("Active users, 30d", "gw.users_active_30d", "", None, None, "Users who logged in within 30 days", 0),
            ("Peak instance group capacity used", "ctl.capacity_used_pct", "%", 100, t["capacity_used_pct"],
             "Highest non-container instance group", 0),
        ]

    def env_cards(self, s, cfg):
        t, th = cfg["kpi_targets"], cfg["thresholds"]
        M = s["metrics"]
        return [
            card(num(M.get("ctl.success_rate_24h"), "%"), "Job success, 24h",
                 vs_target(M.get("ctl.success_rate_24h"), t["job_success_pct"]), "%s jobs" % num(M.get("ctl.jobs_24h"))),
            card(num(M.get("ctl.capacity_used_pct"), "%"), "Peak capacity used",
                 vs_target(M.get("ctl.capacity_used_pct"), t["capacity_used_pct"], False)),
            card(num(M.get("ctl.pending")), "Jobs pending now", "warn" if M.get("ctl.pending") else "good",
                 "oldest %s min" % num(M.get("ctl.oldest_pending_min")) if M.get("ctl.pending") else ""),
            card(num(M.get("ctl.event_lag_s"), "s"), "Job event lag"),
            card(num(M.get("eda.activations_running")), "EDA activations running", "",
                 "of %s enabled" % num(M.get("eda.activations_enabled"))),
            card(num(M.get("hub.storage_used_pct"), "%"), "Hub storage used",
                 vs_target(M.get("hub.storage_used_pct"), th["hub_storage_warn_pct"], False)),
        ]

    def env_charts(self, cfg):
        t = cfg["kpi_targets"]
        return [
            ("AAP health score", [("score", "score")], "", 100, t["health_score"], "auto"),
            ("Jobs per day", [("finished", "ctl.jobs_24h"), ("failed", "ctl.jobs_failed_24h")], "", None, None, 0),
            ("Job success rate", [("24h", "ctl.success_rate_24h"), ("30d", "ctl.success_rate_30d")], "%", 100,
             t["job_success_pct"], "auto"),
            ("Capacity and queue", [("capacity used %", "ctl.capacity_used_pct"), ("pending jobs", "ctl.pending")],
             "", None, None, 0),
            ("Job duration (s)", [("average", "ctl.job_avg_s"), ("p95", "ctl.job_p95_s")], "s", None, None, 0),
            ("API latency (ms)", [("gateway", "gw.latency_ms"), ("controller", "ctl.latency_ms"),
                                  ("EDA", "eda.latency_ms"), ("hub", "hub.latency_ms")], "ms", None, None, 0),
            ("Job event lag (s)", [("callback lag", "ctl.event_lag_s")], "s", None, None, 0),
            ("Redis callback queue", [("events queued", "ctl.callback_queue")], "", None, None, 0),
            ("Database connections", [("controller connections", "ctl.db_connections")], "", None, None, 0),
            ("Event-Driven Ansible", [("running activations", "eda.activations_running"),
                                      ("failed processes", "eda.failed_instances_24h"),
                                      ("rules fired", "eda.rules_fired_24h")], "", None, None, 0),
            ("Automation hub", [("storage used %", "hub.storage_used_pct"), ("failed tasks", "hub.tasks_failed_24h"),
                                ("waiting tasks", "hub.tasks_waiting")], "", None, None, 0),
        ]

    def env_details(self, s):
        """Diagnostics tables on each instance tab - all gathered by the collectors/ package."""
        D = s["details"]
        R = lambda k: D.get(k) or []  # noqa: E731

        def T(v):  # API timestamps -> "YYYY-MM-DD HH:MM UTC"
            dt = parse_dt(v) if v else None
            return esc(dt.astimezone(UTC).strftime("%Y-%m-%d %H:%M UTC") if dt else (v or ""))
        return [
            ("Platform services", ["Service", "Status", "URL", "Detail"],
             [[esc(r["service"]), pill("ok" if r["status"] in ("good", "ok", "healthy", "online") else "fail"),
               esc(r["url"]), esc(r["detail"])] for r in R("platform_services")], ()),
            ("Instances", ["Hostname", "Type", "State", "Capacity", "Used", "Remaining %", "Jobs", "Last health check"],
             [[esc(r["hostname"]), esc(r["type"]), esc(r["state"]), num(r["capacity"]), num(r["used"]),
               num(r["remaining_pct"]), num(r["jobs_running"]), T(r["last_health_check"])]
              for r in R("instances")], (3, 4, 5, 6)),
            ("Instance groups", ["Name", "Container group", "Capacity", "Used", "Used %", "Running"],
             [[esc(r["name"]), esc(r["container_group"]), num(r["capacity"]), num(r["used"]), num(r["used_pct"], "%"),
               num(r["running"])] for r in R("instance_groups")], (2, 3, 4, 5)),
            ("Pending and waiting jobs", ["Job", "Name", "Type", "Status", "Created", "Waiting (min)", "Explanation"],
             [[esc(str(r["id"])), esc(r["name"]), esc(r["type"]), esc(r["status"]), T(r["created"]),
               num(r["waiting_min"]), esc(r["explanation"])] for r in R("pending_jobs")], (5,)),
            ("Long-running jobs", ["Job", "Name", "Started", "Hours", "Execution node"],
             [[esc(str(r["id"])), esc(r["name"]), T(r["started"]), num(r["hours"]), esc(r["node"])]
              for r in R("long_running_jobs")], (3,)),
            ("Failed jobs, 24h", ["Job", "Template", "Status", "Finished", "Launch type", "Execution node",
                                  "Explanation"],
             [[esc(str(r["id"])), esc(r["name"]), esc(r["status"]), T(r["finished"]), esc(r["launch_type"]),
               esc(r["node"]), esc(r["explanation"])] for r in R("failed_jobs")], ()),
            ("Top failing job templates, 24h", ["Template", "Failures"],
             [[esc(n), num(c)] for n, c in R("top_failing_templates")], (1,)),
            ("Failures by execution node, 24h", ["Execution node", "Failures"],
             [[esc(n), num(c)] for n, c in R("failures_by_node")], (1,)),
            ("Launch types, 24h", ["Launch type", "Jobs"],
             [[esc(k_), num(v)] for k_, v in sorted((D.get("launch_types") or {}).items(), key=lambda x: -x[1])],
             (1,)),
            ("Controller metrics", ["Metric", "Series", "Max", "Sum"],
             [[esc(r["metric"]), num(r["series"]), num(r["max"]), num(r["sum"])] for r in R("controller_metrics")],
             (1, 2, 3)),
            ("EDA activations", ["Name", "Enabled", "Status", "Restarts", "Message"],
             [[esc(r["name"]), esc(r["enabled"]), esc(r["status"]), num(r["restarts"]), esc(r["message"])]
              for r in R("eda_activations")], (3,)),
            ("Failed rulebook processes, 24h", ["Instance", "Activation", "Ended", "Message"],
             [[esc(str(r["id"])), esc(r["activation"]), T(r["ended"]), esc(r["message"])]
              for r in R("eda_failed_processes")], ()),
            ("Hub workers and content apps", ["Name", "Kind", "Last heartbeat"],
             [[esc(r["name"]), esc(r["kind"]), T(r["last_heartbeat"])] for r in R("hub_workers")], ()),
            ("Hub tasks", ["Task", "State", "Time", "Worker", "Error"],
             [[esc(r["name"]), esc(r["state"]), T(r["time"]), esc(r["worker"]), esc(r["error"])]
              for r in R("hub_tasks")], ()),
            ("Collectors run", ["Collector", "Script", "Status", "Seconds"],
             [[esc(r["collector"]), esc("collectors/%s.py" % r["collector"]), esc(r["status"]), num(r["seconds"])]
              for r in R("collectors")], (3,)),
        ]




def main(argv=None):
    return run_dashboard(AapDashboard(), argv)


if __name__ == "__main__":
    sys.exit(main())
