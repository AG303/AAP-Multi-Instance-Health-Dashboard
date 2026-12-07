"""collectors/gateway.py - platform gateway collector (runs first for every instance).

Checks: token configured, token file permissions, gateway TLS certificate expiry, gateway status
endpoint (every platform service), API latency, token validity and least privilege, AAP API
reachable. Metrics: latency, services down, users (total / active), organizations.
Diagnostics: "Platform services" table (each service the gateway reports, with its status).

If the gateway cannot be reached the remaining collectors are skipped for this instance and
the instance shows Red (gateway.reachable is critical).

Standalone:  python3 -m collectors -c environments.json -e prod-warren --only gateway
"""
from datetime import timedelta
from urllib import parse

from .common import ApiError, Collector, grade_high, grade_low, iso, log, num, parse_dt, tls_expiry


class GatewayCollector(Collector):
    name = "gateway"
    title = "Platform gateway"
    requires_reachable = False

    def run(self):
        log("  [%s] collecting %s" % (self.env["name"], self.aap.base), self.quiet)
        self.info["token_source"] = self.token_source
        if self.env.get("site"):
            self.info["site"] = self.env["site"]
        if not self.aap.token:
            self.add("gateway.token", "gateway", "AAP API token configured", "fail", "missing",
                     "No token in %s" % self.token_source,
                     "Create a read-scoped token for this instance's Platform Auditor user (docs/RBAC.md)", "critical")
            self.inst.reachable = False
            return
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
            self.inst.reachable = False
            return
        self.inst.reachable = True
        self.add("gateway.reachable", "gateway", "AAP API reachable", "ok", "%s" % self.aap.base.split("://")[-1],
                 "", "", "critical", "aap_gw_status")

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

    def gateway(self):
        t, a = self.t, self.aap
        data, ms = a.get(self.gw + "/status/")
        self.m("gw.latency_ms", ms)
        services = data.get("services") or []
        if isinstance(services, dict):
            services = [dict(v, service_name=k) if isinstance(v, dict) else {"service_name": k, "status": v}
                        for k, v in services.items()]
        bad, rows = [], []
        for svc in services:
            name = svc.get("service_name") or svc.get("name") or "service"
            st = str(svc.get("status", "")).lower()
            if name.lower() == "redis":
                mode = (svc.get("response") or {}).get("mode") or svc.get("mode")
                if mode:
                    self.info["redis_mode"] = mode
            if st not in ("good", "ok", "healthy", "online"):
                bad.append("%s=%s" % (name, st or "unknown"))
            resp = svc.get("response") if isinstance(svc.get("response"), dict) else {}
            rows.append({"service": name, "status": st or "unknown",
                         "url": svc.get("url") or svc.get("api_url") or "",
                         "detail": ", ".join("%s=%s" % (k, v) for k, v in sorted(resp.items())
                                             if not isinstance(v, (dict, list)))[:200]})
        self.details["platform_services"] = rows
        top = str(data.get("status", "good" if not bad else "degraded")).lower()
        status = "ok" if not bad and top in ("good", "ok", "healthy") else "fail"
        self.add("gateway.status", "gateway", "Gateway status endpoint (all services good)", status,
                 top, "; ".join(bad) or "%d services reporting good" % len(services),
                 "See 'Platform services' on this instance's tab for the failing service", "critical",
                 "aap_gw_status")
        self.m("gw.services_down", len(bad))
        self.add("gateway.latency", "gateway", "Gateway API response time",
                 grade_high(ms, t["api_latency_warn_ms"], t["api_latency_fail_ms"]), "%s ms" % ms,
                 "warn >= %s ms, fail >= %s ms" % (t["api_latency_warn_ms"], t["api_latency_fail_ms"]),
                 "Check CPU and memory on the platform gateway nodes and the database; see Performance considerations", "minor",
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
