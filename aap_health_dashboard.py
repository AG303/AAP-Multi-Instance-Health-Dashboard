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
import socket
import ssl
import statistics
import sys
import tempfile
import time
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from pathlib import Path
from urllib import error, parse, request

try:
    import fcntl  # POSIX only; the lock is skipped on platforms without it
except ImportError:  # pragma: no cover
    fcntl = None


VERSION = "3.0.0"
UTC = timezone.utc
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
    "toolkit": ("AAP 2.6 Troubleshooting Toolkit (this project)", ""),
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


# --------------------------------------------------------------------------- #
# Small helpers
# --------------------------------------------------------------------------- #
def log(msg, quiet=False):
    if not quiet:
        print(msg, file=sys.stderr, flush=True)


def parse_dt(value):
    if not value or not isinstance(value, str):
        return None
    v = value.strip().replace("Z", "+00:00")
    m = re.match(r"^(\d{4}-\d{2}-\d{2})[T ](\d{2}:\d{2}:\d{2})(\.\d+)?(.*)$", v)
    if not m:
        try:
            return datetime.strptime(v[:10], "%Y-%m-%d").replace(tzinfo=UTC)
        except ValueError:
            return None
    frac = (m.group(3) or "")[:7]
    tz = m.group(4) or "+00:00"
    try:
        dt = datetime.fromisoformat("%sT%s%s%s" % (m.group(1), m.group(2), frac, tz))
    except ValueError:
        return None
    return dt if dt.tzinfo else dt.replace(tzinfo=UTC)


def iso(dt):
    return dt.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ") if dt else None


def pct(part, whole):
    return round(part * 100.0 / whole, 1) if whole else None


def percentile(values, q):
    vals = sorted(v for v in values if v is not None)
    if not vals:
        return None
    k = (len(vals) - 1) * q
    lo, hi = int(math.floor(k)), int(math.ceil(k))
    return vals[lo] if lo == hi else vals[lo] + (vals[hi] - vals[lo]) * (k - lo)


def worst(statuses):
    known = [s for s in statuses if s]
    return min(known, key=lambda s: STATUS_RANK[s]) if known else "unknown"


def grade_high(value, warn, fail):
    """Higher is worse."""
    if value is None:
        return "unknown"
    return "fail" if value >= fail else ("warn" if value >= warn else "ok")


def grade_low(value, warn, fail):
    """Lower is worse."""
    if value is None:
        return "unknown"
    return "fail" if value <= fail else ("warn" if value <= warn else "ok")


def gib(b):
    return round(b / 1024.0 ** 3, 2) if b is not None else None


def short(text, n=240):
    text = re.sub(r"\s+", " ", str(text or "")).strip()
    return text if len(text) <= n else text[:n - 1] + "..."


# --------------------------------------------------------------------------- #
# HTTP client (read-only, AAP APIs only)
# --------------------------------------------------------------------------- #
class ApiError(Exception):
    def __init__(self, msg, code=None):
        super().__init__(msg)
        self.code = code


class Http:
    """Read-only HTTP client.

    Only GET is implemented - there is deliberately no post/put/patch/delete method, and
    urlopen() is always given a Request with method="GET". Authentication is a bearer token
    only (no passwords), so a read-scoped AAP token for a Platform Auditor user is enough.
    One client per AAP instance; each carries its own token, CA bundle and time budget.
    """
    METHOD = "GET"

    def __init__(self, label, base, token=None, verify=True, ca_bundle=None, timeout=30, retries=2,
                 deadline=None):
        base = (base or "").strip().rstrip("/")
        if base and not re.match(r"^https?://", base, flags=re.I):
            base = "https://" + base
        self.label, self.base = label, base
        self.token = token
        self.timeout, self.retries = timeout, retries
        if verify:
            self.ctx = ssl.create_default_context(cafile=ca_bundle) if ca_bundle else ssl.create_default_context()
        else:
            self.ctx = ssl.create_default_context()
            self.ctx.check_hostname = False
            self.ctx.verify_mode = ssl.CERT_NONE
        self.requests = 0
        self.ok = 0  # successful responses (used for the "API reachable" check)
        self.truncated = set()
        self.deadline = deadline  # time.monotonic() value after which no new request is started

    def _headers(self, accept):
        h = {"Accept": accept, "User-Agent": "aap-health-dashboard/" + VERSION}
        if self.token:
            h["Authorization"] = "Bearer " + self.token
        return h

    def url(self, path, params=None):
        u = path if re.match(r"^https?://", path) else self.base + path
        if params:
            u += ("&" if "?" in u else "?") + parse.urlencode(params, doseq=True)
        return u

    def get(self, path, params=None, accept="application/json", raw=False):
        """Returns (body, latency_ms). Raises ApiError."""
        u = self.url(path, params)
        last, code = None, None
        for attempt in range(self.retries + 1):
            t0 = time.monotonic()
            if self.deadline and t0 > self.deadline:
                raise ApiError("%s: instance time budget exhausted (settings.instance_time_budget_s)" % self.label,
                               None)
            try:
                self.requests += 1
                req = request.Request(u, headers=self._headers(accept), method=self.METHOD)
                with request.urlopen(req, timeout=self.timeout, context=self.ctx) as resp:
                    body = resp.read().decode("utf-8", "replace")
                    ms = round((time.monotonic() - t0) * 1000.0, 1)
                    self.ok += 1
                    return (body if raw else json.loads(body)), ms
            except error.HTTPError as exc:
                code = exc.code
                if exc.code in (401, 403, 404):
                    hint = {401: "token rejected", 403: "permission denied",
                            404: "not found (component not installed or wrong path)"}[exc.code]
                    raise ApiError("HTTP %d %s: %s" % (exc.code, hint, u), exc.code)
                last = "HTTP %d" % exc.code
                if exc.code == 500 and attempt == self.retries:
                    try:
                        body = exc.read().decode("utf-8", "replace")
                        return (body if raw else json.loads(body)), None
                    except Exception:  # noqa: BLE001
                        pass
            except (error.URLError, OSError, ValueError) as exc:
                last = str(getattr(exc, "reason", exc))
            if attempt < self.retries:
                time.sleep(min(2 ** attempt, 6))
        raise ApiError("%s (%s after %d attempts)" % (u, last, self.retries + 1), code)

    def json(self, path, params=None):
        return self.get(path, params)[0]

    def text(self, path, params=None, accept="text/plain"):
        return self.get(path, params, accept=accept, raw=True)[0]

    def count(self, path, params=None, style="drf"):
        q = dict(params or {})
        if style == "pulp":
            q["limit"] = 1
        else:
            q["page_size"] = 1
        data = self.json(path, q)
        if "meta" in data and isinstance(data["meta"], dict):
            return int(data["meta"].get("count", 0))
        return int(data.get("count", 0))

    def iter(self, path, params=None, page_size=200, max_items=None, style="drf"):
        """DRF (controller/gateway/eda: page_size + next) or pulp (limit/offset + next)."""
        q = dict(params or {})
        if style == "pulp":
            q["limit"] = page_size
        else:
            q["page_size"] = page_size
        u, seen = self.url(path, q), 0
        while u:
            data = self.json(u)
            items = data.get("results")
            if items is None:
                items = data.get("data", [])
            for item in items:
                yield item
                seen += 1
                if max_items and seen >= max_items:
                    self.truncated.add(path)
                    return
            nxt = data.get("next") or ((data.get("links") or {}).get("next"))
            if nxt and not re.match(r"^https?://", nxt):
                nxt = self.base + (nxt if nxt.startswith("/") else "/" + nxt)
            u = nxt


def tls_expiry(host, port=443, timeout=10):
    """Return (not_after datetime, issuer, subject) for host:port - works for untrusted certs."""
    ctx = ssl.create_default_context()
    ctx.check_hostname = False
    ctx.verify_mode = ssl.CERT_NONE
    with socket.create_connection((host, port), timeout=timeout) as sock:
        with ctx.wrap_socket(sock, server_hostname=host) as tls:
            der = tls.getpeercert(binary_form=True)
    pem = ssl.DER_cert_to_PEM_cert(der)
    fd, path = tempfile.mkstemp(suffix=".pem")
    try:
        with os.fdopen(fd, "w") as fh:
            fh.write(pem)
        info = ssl._ssl._test_decode_cert(path)  # noqa: SLF001 - stdlib only, no cryptography lib
    finally:
        os.unlink(path)
    not_after = datetime.fromtimestamp(ssl.cert_time_to_seconds(info["notAfter"]), UTC)

    def name(seq):
        return ", ".join("%s=%s" % kv for rdn in seq or () for kv in rdn)
    return not_after, name(info.get("issuer")), name(info.get("subject"))


def prom_metrics(text):
    """Parse Prometheus text exposition -> {metric: [(labels dict, value)]}."""
    out = defaultdict(list)
    for line in (text or "").splitlines():
        if not line or line.startswith("#"):
            continue
        m = re.match(r"^([a-zA-Z_:][a-zA-Z0-9_:]*)(\{(.*)\})?\s+([-+0-9.eEInfNa]+)", line)
        if not m:
            continue
        labels = dict(re.findall(r'(\w+)="((?:[^"\\]|\\.)*)"', m.group(3) or ""))
        try:
            out[m.group(1)].append((labels, float(m.group(4))))
        except ValueError:
            pass
    return out


# --------------------------------------------------------------------------- #
# Secrets
# --------------------------------------------------------------------------- #
def default_token_env(name):
    return "AAP_" + re.sub(r"[^A-Z0-9]", "_", name.upper()) + "_TOKEN"


def lookup_secret(name):
    """Environment variable first, then the JSON blob in AAP_HEALTH_SECRETS_JSON."""
    if not name:
        return None
    if os.environ.get(name):
        return os.environ[name].strip()
    blob = os.environ.get("AAP_HEALTH_SECRETS_JSON")
    if blob:
        try:
            val = json.loads(blob).get(name)
            return val.strip() if isinstance(val, str) and val.strip() else None
        except ValueError:
            return None
    return None


def resolve_token(env):
    """Token for one instance -> (token or None, human-readable source, warning or "").

    Order: aap_token_file, then the variable in aap_token_env (default AAP_<NAME>_TOKEN),
    then AAP_HEALTH_SECRETS_JSON. The token itself is never logged or written to the site.
    """
    warn = ""
    path = env.get("aap_token_file")
    if path:
        try:
            st = os.stat(path)
            if st.st_mode & 0o077:
                warn = "token file %s is readable by group/other (chmod 600)" % path
            with open(path, encoding="utf-8") as fh:
                tok = fh.read().strip()
            if tok:
                return tok, "file " + path, warn
            warn = "token file %s is empty" % path
        except OSError as exc:
            warn = "token file %s unreadable: %s" % (path, exc.strerror or exc)
    var = env.get("aap_token_env") or default_token_env(env["name"])
    tok = lookup_secret(var)
    if tok:
        return tok, "variable " + var, warn
    where = ("file %s or " % path if path else "") + "variable " + var
    return None, where, warn


# --------------------------------------------------------------------------- #
# Collector base - one instance per environment, subclassed by each dashboard
# --------------------------------------------------------------------------- #
class BaseCollector:
    """Holds the checks, metrics and details collected for one environment.

    Subclasses build their own read-only Http clients in setup() and implement run().
    """

    def __init__(self, env, settings, thresholds, now, previous, quiet=False):
        self.env, self.s, self.t, self.now = env, settings, thresholds, now
        self.prev = previous or {}
        self.quiet = quiet
        self.checks, self.metrics, self.details, self.errors = [], {}, {}, []
        self.info = {}
        self.verify = env.get("verify_tls", True)
        self.ca = env.get("ca_bundle")
        self.timeout = int(env.get("timeout", 30))
        budget = float(env.get("time_budget_s") or settings.get("instance_time_budget_s") or 0)
        self.deadline = time.monotonic() + budget if budget > 0 else None
        self.since24 = now - timedelta(hours=24)
        self.since30 = now - timedelta(days=30)
        self.setup()

    def setup(self):
        pass

    def run(self):
        raise NotImplementedError

    # ---- bookkeeping -------------------------------------------------------- #
    def add(self, cid, comp, title, status, value="", detail="", hint="", sev="major", src=""):
        self.checks.append({"id": cid, "component": comp, "title": title, "status": status,
                            "severity": sev, "value": "" if value is None else str(value),
                            "detail": short(detail, 600), "hint": hint, "source": src})

    def m(self, key, value):
        if value is not None:
            self.metrics[key] = round(value, 3) if isinstance(value, float) else value

    def section(self, comp, title, fn):
        t0 = time.monotonic()
        try:
            fn()
        except ApiError as exc:
            self._section_error(comp, title, exc, exc.code)
        except Exception as exc:  # noqa: BLE001 - one broken section must not kill the run
            self._section_error(comp, title, exc, None)
        log("    %-10s %-38s %5.1fs" % (comp, title, time.monotonic() - t0), self.quiet)

    def _section_error(self, comp, title, exc, code):
        msg = short(exc, 300)
        rbac = code in (401, 403)
        self.errors.append({"component": comp, "section": title, "error": msg})
        hint = ("Grant the Platform Auditor role and use a read-scoped token (docs/RBAC.md)" if rbac else
                "Check connectivity, DNS, proxy and the aap_url of this instance in environments.json")
        self.add("%s.collect.%s" % (comp, re.sub(r"\W+", "_", title.lower())), comp,
                 "Collect: " + title, "unknown", "error", msg, hint, "minor")

    def optional(self, comp, cid, title, fn, src, sev="minor"):
        """Optional checks: a 403 or 404 becomes 'unknown', never a failure."""
        try:
            fn()
        except ApiError as exc:
            if exc.code in (401, 403):
                self.add(cid, comp, title, "unknown", "no access", short(exc, 200),
                         "Optional check: the token's user needs the Platform Auditor role (docs/RBAC.md)",
                         sev, src)
            elif exc.code == 404:
                self.add(cid, comp, title, "unknown", "not available", short(exc, 200),
                         "API not present on this cluster", sev, src)
            else:
                self.errors.append({"component": comp, "section": title, "error": short(exc, 300)})
                self.add(cid, comp, title, "unknown", "error", short(exc, 200), "", sev, src)
        except Exception as exc:  # noqa: BLE001
            self.errors.append({"component": comp, "section": title, "error": short(exc, 300)})
            self.add(cid, comp, title, "unknown", "error", short(exc, 200), "", sev, src)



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


def num(x, suffix=""):
    if x is None:
        return "&mdash;"
    if isinstance(x, float):
        if math.isnan(x):
            return "&mdash;"
        if x == int(x) and abs(x) < 1e15:
            return "{:,}{}".format(int(x), suffix)
        return "{:,.1f}{}".format(x, suffix)
    return "{:,}{}".format(x, suffix)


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
    P.append('<section class="card"><h2>Detail for platform engineers and support</h2>%s</section>' % "".join(parts))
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
        col = spec.collector(env, settings, t, now, prev, quiet).run()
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


class AapCollector(BaseCollector):
    def setup(self):
        env = self.env
        token, self.token_source, self.token_warning = resolve_token(env)
        self.aap = Http(env["name"], env["aap_url"], token, self.verify, self.ca, self.timeout,
                        int(env.get("retries", 2)), self.deadline)
        self.ctl = env.get("controller_prefix", "/api/controller/v2")
        self.eda = env.get("eda_prefix", "/api/eda/v1")
        self.hub = env.get("hub_prefix", "/api/galaxy")
        self.gw = env.get("gateway_prefix", "/api/gateway/v1")

    def run(self):
        log("  [%s] collecting %s" % (self.env["name"], self.aap.base), self.quiet)
        self.info["token_source"] = self.token_source
        if self.env.get("site"):
            self.info["site"] = self.env["site"]
        if not self.aap.token:
            self.add("gateway.token", "gateway", "AAP API token configured", "fail", "missing",
                     "No token in %s" % self.token_source,
                     "Create a read-scoped token for this instance's Platform Auditor user (docs/RBAC.md)", "critical")
            return self
        if self.token_warning:
            self.add("gateway.token_file", "gateway", "Token file protected", "warn", "permissions",
                     self.token_warning, "chown aaphealth and chmod 600 the token file", "minor")
        if self.s.get("check_tls_cert", True) and self.aap.base.lower().startswith("https://"):
            self.section("gateway", "gateway TLS certificate", self.gateway_tls)
        self.section("gateway", "gateway status and identity", self.gateway)
        if not self.aap.ok:
            err = next((e["error"] for e in self.errors), "no response")
            self.add("gateway.reachable", "gateway", "AAP API reachable", "fail", "unreachable", err,
                     "Instance down or unreachable from the dashboard server: check DNS, firewall, proxy, the "
                     "platform gateway and aap_url. Remaining checks were skipped for this run.", "critical",
                     "aap_gw_status")
            return self
        self.add("gateway.reachable", "gateway", "AAP API reachable", "ok", "%s" % self.aap.base.split("://")[-1],
                 "", "", "critical", "aap_gw_status")
        self.section("controller", "controller cluster and capacity", self.controller_cluster)
        self.section("controller", "controller metrics endpoint", self.controller_metrics)
        self.section("controller", "operator database load", self.controller_db_load)
        self.section("controller", "controller jobs", self.controller_jobs)
        self.section("controller", "controller content and schedules", self.controller_content)
        self.section("controller", "controller subscription", self.controller_license)
        if self.env.get("eda_enabled", True):
            self.section("eda", "event-driven ansible", self.eda_checks)
        if self.env.get("hub_enabled", True):
            self.section("hub", "automation hub", self.hub_checks)
        return self

    def gateway_tls(self):
        """Expiry of the certificate the platform gateway presents (TLS handshake only, no HTTP)."""
        t = self.t
        u = parse.urlparse(self.aap.base)
        host, port = u.hostname, u.port or 443
        not_after, issuer, _subject = tls_expiry(host, port, self.timeout)
        days = round((not_after - self.now).total_seconds() / 86400.0, 1)
        self.m("gw.cert_days_left", days)
        self.info["cert_expires"] = not_after.strftime("%Y-%m-%d")
        self.add("gateway.tls_cert", "gateway", "Gateway TLS certificate not expiring",
                 grade_low(days, t["cert_warn_days"], t["cert_fail_days"]), "%s days" % num(days),
                 "expires %s; issuer %s" % (iso(not_after), issuer),
                 "Renew the platform gateway certificate before it expires", "major", "")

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

    # ======================================================================= #
    # Platform gateway
    # ======================================================================= #
    def gateway(self):
        t, a = self.t, self.aap
        data, ms = a.get(self.gw + "/status/")
        self.m("gw.latency_ms", ms)
        services = data.get("services") or []
        if isinstance(services, dict):
            services = [dict(v, service_name=k) if isinstance(v, dict) else {"service_name": k, "status": v}
                        for k, v in services.items()]
        bad = []
        for svc in services:
            name = svc.get("service_name") or svc.get("name") or "service"
            st = str(svc.get("status", "")).lower()
            if name.lower() == "redis":
                mode = (svc.get("response") or {}).get("mode") or svc.get("mode")
                if mode:
                    self.info["redis_mode"] = mode
            if st not in ("good", "ok", "healthy", "online"):
                bad.append("%s=%s" % (name, st or "unknown"))
        top = str(data.get("status", "good" if not bad else "degraded")).lower()
        status = "ok" if not bad and top in ("good", "ok", "healthy") else "fail"
        self.add("gateway.status", "gateway", "Gateway status endpoint (all services good)", status,
                 top, "; ".join(bad) or "%d services reporting good" % len(services),
                 "Run python/01_aap_api_health_check.py and check the failing services", "critical",
                 "aap_gw_status")
        self.m("gw.services_down", len(bad))
        self.add("gateway.latency", "gateway", "Gateway API response time",
                 grade_high(ms, t["api_latency_warn_ms"], t["api_latency_fail_ms"]), "%s ms" % ms,
                 "warn >= %s ms, fail >= %s ms" % (t["api_latency_warn_ms"], t["api_latency_fail_ms"]),
                 "Check gateway pod CPU/memory and the database; see Performance considerations", "minor",
                 "aap_perf")
        me = a.json(self.gw + "/me/")
        user = (me.get("results") or [me])[0] if isinstance(me, dict) else {}
        self.info["api_user"] = user.get("username")
        self.add("gateway.token_valid", "gateway", "API token valid", "ok", user.get("username") or "valid",
                 "", "", "critical")
        if user.get("is_superuser"):
            self.add("gateway.least_privilege", "gateway", "Dashboard token is read-only (least privilege)",
                     "warn", "superuser",
                     "The dashboard token belongs to a superuser. Every call is a GET, so a read-scoped "
                     "token for a Platform Auditor user is enough.",
                     "Create an Auditor user and a token with scope=read (docs/RBAC.md)", "minor")
        else:
            self.add("gateway.least_privilege", "gateway", "Dashboard token is read-only (least privilege)",
                     "ok", "auditor" if user.get("is_system_auditor") else "non-admin", "", "", "minor")
        total = active = 0
        cutoff = self.now - timedelta(days=int(self.s["active_user_days"]))
        for u in a.iter(self.gw + "/users/", max_items=self.s["max_objects"]):
            total += 1
            ll = parse_dt(u.get("last_login"))
            if ll and ll >= cutoff:
                active += 1
        self.m("gw.users_total", total)
        self.m("gw.users_active_30d", active)
        try:
            self.m("gw.orgs", a.count(self.gw + "/organizations/"))
        except ApiError:
            pass

    # ======================================================================= #
    # Automation controller
    # ======================================================================= #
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
                 "Stale heartbeat = instance lost; check the controller task pod logs", "critical", "aap_cluster")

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
                 "Run python/03_aap_instance_capacity_report.py; check instance errors in the UI",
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
                 "Scale task replicas or raise task_resource_requirements limits; "
                 "python/03_aap_instance_capacity_report.py", "major", "aap_perf")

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
                 "Check Redis memory limits and the callback receiver; python/26_* dispatcher checker",
                 "major", "aap_monitor")
        self.info["metrics_series"] = len(pm)

    def controller_jobs(self):
        t, a, c = self.t, self.aap, self.ctl
        s24, s30 = iso(self.since24), iso(self.since30)
        statuses = Counter()
        durations, launch = [], Counter()
        fail_by_tpl = Counter()
        for j in a.iter(c + "/jobs/", {"finished__gt": s24, "order_by": "-finished"},
                        max_items=self.s["max_jobs"]):
            statuses[j.get("status")] += 1
            if j.get("elapsed") is not None:
                durations.append(float(j["elapsed"]))
            launch[j.get("launch_type") or "unknown"] += 1
            if j.get("status") in ("failed", "error"):
                fail_by_tpl[j.get("name") or "unknown"] += 1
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
        if finished < t["job_success_min_jobs"]:
            st = "ok" if failed == 0 else "warn"
        else:
            st = ("ok" if rate >= t["job_success_warn_pct"] else
                  "warn" if rate >= t["job_success_fail_pct"] else "fail")
        self.add("controller.job_success", "controller", "Job success rate (24h)", st,
                 "%s%% of %d" % (rate, finished) if rate is not None else "no jobs",
                 "Top failing: " + ", ".join("%s (%d)" % kv for kv in fail_by_tpl.most_common(5))
                 if fail_by_tpl else "no failed jobs",
                 "Run python/05_aap_stuck_job_finder.py and the job failure analyzer in the toolkit",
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
        self.m("ctl.oldest_pending_min", oldest_min)
        self.add("controller.pending", "controller", "No stuck pending jobs",
                 "ok" if not pend else grade_high(oldest_min or 0, t["pending_warn_min"], t["pending_fail_min"]),
                 "%d pending" % len(pend),
                 "oldest waiting %s min" % oldest_min if pend else "queue empty",
                 "Pending jobs mean no capacity or a blocked dependency: python/05_aap_stuck_job_finder.py",
                 "major", "aap_cluster")
        running = list(a.iter(c + "/unified_jobs/", {"status": "running"}, max_items=2000))
        long_ = []
        for j in running:
            st_ = parse_dt(j.get("started"))
            if st_ and (self.now - st_).total_seconds() > t["long_running_h"] * 3600:
                long_.append("%s #%s (%.1fh)" % (j.get("name"), j.get("id"),
                                                  (self.now - st_).total_seconds() / 3600))
        self.m("ctl.long_running", len(long_))
        self.add("controller.long_running", "controller", "No runaway jobs (> %sh)" % t["long_running_h"],
                 "warn" if long_ else "ok", "%d" % len(long_), "; ".join(long_[:8]) or "none",
                 "Set job template timeouts; python/05_aap_stuck_job_finder.py", "minor", "aap_monitor")

    def controller_content(self):
        t, a, c = self.t, self.aap, self.ctl
        bad_proj = [p.get("name") for p in a.iter(c + "/projects/", {"status__in": "failed,error"}, max_items=500)]
        self.m("ctl.projects_failed", len(bad_proj))
        self.add("controller.projects", "controller", "Project syncs healthy",
                 "warn" if bad_proj else "ok", "%d failed" % len(bad_proj), ", ".join(bad_proj[:10]) or "none",
                 "Check SCM credentials and reachability from the task pods", "minor", "aap_monitor")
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

    # ======================================================================= #
    # Event-Driven Ansible
    # ======================================================================= #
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
                     "A slow or 500 response points at the EDA database/Redis; "
                     "python/26_aap_eda_dispatcher_health_checker.py", "critical", "aap_eda_api")
        except ApiError as exc:
            self.add("eda.status", "eda", "EDA status endpoint", "fail", "error", short(exc),
                     "python/26_aap_eda_dispatcher_health_checker.py", "critical", "aap_eda_api")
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
                 "python/24_aap_eda_activation_status_checker.py; check the activation-worker pods",
                 "major", "aap_eda_api")
        self.add("eda.restarts", "eda", "Activations not restart-looping", "warn" if restarts else "ok",
                 "%d" % len(restarts), ", ".join(restarts[:10]) or "none",
                 "Review the rulebook process logs for the activation", "minor", "aap_eda_api")
        failed24 = 0
        for inst in a.iter(e + "/activation-instances/", {"status": "failed"}, max_items=5000):
            ts = parse_dt(inst.get("ended_at") or inst.get("started_at"))
            if ts and ts >= self.since24:
                failed24 += 1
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

    # ======================================================================= #
    # Automation hub
    # ======================================================================= #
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
        self.m("hub.content_apps", len(apps))
        self.add("hub.status", "hub", "Hub (Pulp) status: workers, content apps, DB, Redis",
                 "fail" if problems else "ok", "%d workers, %d content apps" % (len(workers), len(apps)),
                 "; ".join(problems) or "database and redis connected",
                 "Check the hub-worker / hub-content pods; python/21_aap_hub_sync_task_checker.py",
                 "critical", "aap_monitor")
        storage = st_.get("storage") or {}
        if storage.get("total"):
            used_pct = pct(storage.get("used") or 0, storage["total"])
            self.m("hub.storage_used_pct", used_pct)
            self.m("hub.storage_free_gb", gib(storage.get("free")))
            self.add("hub.storage", "hub", "Hub artifact storage free",
                     grade_high(used_pct, t["hub_storage_warn_pct"], t["hub_storage_fail_pct"]),
                     "%s%% used" % used_pct, "%s GiB free" % gib(storage.get("free")),
                     "Expand hub file storage (PVC or filesystem) or run orphan cleanup", "major", "aap_perf")
        tasks = h + "/pulp/api/v3/tasks/"
        failed = a.count(tasks, {"state": "failed", "finished_at__gte": iso(self.since24)}, style="pulp")
        self.m("hub.tasks_failed_24h", failed)
        self.add("hub.tasks_failed", "hub", "No failed hub tasks (24h)", "warn" if failed else "ok",
                 "%d" % failed, "sync, import and signing tasks",
                 "python/21_aap_hub_sync_task_checker.py", "minor", "aap_monitor")
        waiting = list(a.iter(tasks, {"state": "waiting", "ordering": "pulp_created"}, page_size=50,
                              max_items=500, style="pulp"))
        oldest = None
        if waiting:
            created = parse_dt(waiting[0].get("pulp_created"))
            oldest = round((self.now - created).total_seconds() / 60.0, 1) if created else None
        self.m("hub.tasks_waiting", len(waiting))
        self.add("hub.tasks_waiting", "hub", "Hub task queue draining",
                 "warn" if oldest and oldest >= t["hub_waiting_task_warn_min"] else "ok",
                 "%d waiting" % len(waiting), "oldest %s min" % oldest if oldest else "",
                 "Waiting tasks with workers online usually mean a stuck worker - restart hub-worker",
                 "minor", "aap_monitor")
        for key, path in (("collections", "/v3/plugin/ansible/search/collection-versions/"),
                          ("ee_repositories", "/v3/plugin/execution-environments/repositories/")):
            try:
                self.m("hub." + key, a.count(h + path, style="pulp"))
            except ApiError:
                pass


# --------------------------------------------------------------------------- #
# Dashboard definition
# --------------------------------------------------------------------------- #
class AapDashboard:
    """What the overview and instance pages show. One object, used by run_dashboard()."""
    label = "Ansible Automation Platform"
    short = "AAP"
    collector = AapCollector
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
        D = s["details"]
        return [
            ("Instance groups", ["Name", "Container group", "Capacity", "Used", "Used %", "Running"],
             [[esc(r["name"]), esc(r["container_group"]), num(r["capacity"]), num(r["used"]), num(r["used_pct"], "%"),
               num(r["running"])] for r in D.get("instance_groups") or []], (2, 3, 4, 5)),
            ("Instances", ["Hostname", "Type", "State", "Capacity", "Used", "Remaining %", "Jobs", "Last health check"],
             [[esc(r["hostname"]), esc(r["type"]), esc(r["state"]), num(r["capacity"]), num(r["used"]),
               num(r["remaining_pct"]), num(r["jobs_running"]), esc(r["last_health_check"])]
              for r in D.get("instances") or []], (3, 4, 5, 6)),
            ("Top failing job templates, 24h", ["Template", "Failures"],
             [[esc(n), num(c)] for n, c in D.get("top_failing_templates") or []], (1,)),
            ("Launch types, 24h", ["Launch type", "Jobs"],
             [[esc(k_), num(v)] for k_, v in sorted((D.get("launch_types") or {}).items(), key=lambda x: -x[1])],
             (1,)),
            ("EDA activations", ["Name", "Enabled", "Status", "Restarts", "Message"],
             [[esc(r["name"]), esc(r["enabled"]), esc(r["status"]), num(r["restarts"]), esc(r["message"])]
              for r in D.get("eda_activations") or []], (3,)),
        ]




def main(argv=None):
    return run_dashboard(AapDashboard(), argv)


if __name__ == "__main__":
    sys.exit(main())
