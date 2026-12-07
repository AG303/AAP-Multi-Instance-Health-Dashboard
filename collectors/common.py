"""collectors/common.py - shared, read-only building blocks for every collector.

Contents
  Http          GET-only HTTP client (one per AAP instance: own URL, token, CA bundle, time budget)
  ApiError      raised by Http for HTTP and connection errors
  tls_expiry    certificate expiry of the gateway (TLS handshake only)
  prom_metrics  parser for the controller /metrics/ Prometheus text
  resolve_token token lookup: aap_token_file, AAP_<NAME>_TOKEN variable, AAP_HEALTH_SECRETS_JSON
  Instance      the checks, metrics, details and errors collected for one AAP instance
  Collector     base class of the component collectors (gateway, controller, eda, hub)

Standard library only. Nothing in this package sends anything other than HTTP GET.
"""
import json
import math
import os
import re
import socket
import ssl
import sys
import tempfile
import time
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from urllib import error, parse, request

VERSION = "3.1.0"
UTC = timezone.utc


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
# Per-instance state shared by all collectors
# --------------------------------------------------------------------------- #
class Instance:
    """Everything collected for one AAP instance in one run.

    One Instance per AAP instance per run. It owns the read-only Http client (built from that
    instance's own aap_url and token) and the result lists that every component collector
    appends to, so checks in one component can use metrics gathered by another.
    """

    def __init__(self, env, settings, thresholds, now, previous=None, quiet=False):
        self.env, self.s, self.t, self.now = env, settings, thresholds, now
        self.prev = previous or {}
        self.quiet = quiet
        self.checks, self.metrics, self.details, self.errors = [], {}, {}, []
        self.info = {}
        self.ran = []  # collectors that ran, in order (name, seconds)
        self.verify = env.get("verify_tls", True)
        self.ca = env.get("ca_bundle")
        self.timeout = int(env.get("timeout", 30))
        budget = float(env.get("time_budget_s") or settings.get("instance_time_budget_s") or 0)
        self.deadline = time.monotonic() + budget if budget > 0 else None
        self.since24 = now - timedelta(hours=24)
        self.since30 = now - timedelta(days=30)
        token, self.token_source, self.token_warning = resolve_token(env)
        self.aap = Http(env["name"], env["aap_url"], token, self.verify, self.ca, self.timeout,
                        int(env.get("retries", 2)), self.deadline)
        self.ctl = env.get("controller_prefix", "/api/controller/v2")
        self.eda = env.get("eda_prefix", "/api/eda/v1")
        self.hub = env.get("hub_prefix", "/api/galaxy")
        self.gw = env.get("gateway_prefix", "/api/gateway/v1")
        self.reachable = None  # set by the gateway collector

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


class Collector:
    """Base class of the component collectors in this package.

    Subclasses set name/title, optionally enabled_key (an environments.json flag such as
    "eda_enabled"), and implement run(). Attribute reads that are not defined on the collector
    (self.aap, self.t, self.add, self.metrics, ...) resolve to the shared Instance, so every
    collector reads and writes the same per-instance results.
    """
    name = "base"
    title = "Base"
    enabled_key = None
    requires_reachable = True

    def __init__(self, inst):
        self.inst = inst

    def __getattr__(self, key):
        if key == "inst":
            raise AttributeError(key)
        return getattr(self.inst, key)

    def enabled(self):
        return not self.enabled_key or bool(self.inst.env.get(self.enabled_key, True))

    def run(self):
        raise NotImplementedError
