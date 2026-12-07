#!/usr/bin/env python3
"""
End-to-end test for aap_health_dashboard.py against four mock AAP instances
(Test, QA, PROD Warren, PROD Milford), each with its own URL and its own token.

  python3 tests/seed_history.py --days 60 --out /tmp/aap-health-site [--redact]

1. Seeds N days of history (one run per day with --as-of), all four instances per run.
2. Validates the site: overview + one tab per instance, AAP-only content, per-instance tokens
   from a 0600 file, an environment variable, a custom variable and AAP_HEALTH_SECRETS_JSON.
3. Partial run (--env prod-warren): only Warren is refreshed, the other three stay on the site.
4. Outage: PROD Milford returns 503 - it goes Red (API reachable = fail), the other instances are unaffected, exit 1.
5. Lock: a second run while the lock is held exits 4 without touching the site.
6. --check-config reports a missing token (exit 2) and never prints a token.
7. The mock rejects non-GET methods (405) and wrong tokens (401).

Exit code 0 when every assertion passes.
"""
import argparse
import contextlib
import fcntl
import io
import json
import os
import re
import ssl
import subprocess
import sys
import time
from datetime import date, timedelta
from pathlib import Path
from urllib import error, request

HERE = Path(__file__).resolve().parent
ROOT = HERE.parent
sys.path.insert(0, str(ROOT))
import aap_health_dashboard as dash  # noqa: E402

COMPS = {k for k, _ in dash.COMPONENTS}
NAMES = ["test", "qa", "prod-warren", "prod-milford"]


def wait_up(port, cafile):
    ctx = ssl.create_default_context(cafile=cafile)
    for _ in range(50):
        try:
            request.urlopen("https://127.0.0.1:%d/_mock/day?date=2026-01-01" % port, context=ctx, timeout=2).read()
            return ctx
        except Exception:  # noqa: BLE001
            time.sleep(0.2)
    raise SystemExit("mock on port %d did not start" % port)


def config(port, short_port, token_file):
    ca = str(HERE / "certs" / "server.pem")
    return {
        "dashboard_title": "AAP 2.6 Multi-Instance Health (mock)", "report_tz": "America/Chicago",
        "settings": {"minutes_saved_per_job": 15, "instance_time_budget_s": 120},
        "environments": [
            {"name": "test", "label": "Test", "tier": "test", "site": "Lab",
             "aap_url": "https://127.0.0.1:%d/test" % port, "ca_bundle": ca, "hub_enabled": False,
             "thresholds": {"job_success_warn_pct": 90, "job_success_fail_pct": 70}},
            {"name": "qa", "label": "QA", "tier": "qa", "site": "Lab",
             "aap_url": "https://127.0.0.1:%d/qa" % short_port, "aap_token_env": "AAP_QA_CUSTOM_TOKEN",
             "ca_bundle": str(HERE / "certs" / "short.pem"),
             "thresholds": {"job_success_warn_pct": 90, "job_success_fail_pct": 75}},
            {"name": "prod-warren", "label": "PROD Warren", "tier": "prod", "site": "Warren",
             "aap_url": "https://127.0.0.1:%d/prod-warren" % port, "aap_token_file": str(token_file),
             "ca_bundle": ca, "database": "external"},
            {"name": "prod-milford", "label": "PROD Milford", "tier": "prod", "site": "Milford",
             "aap_url": "https://127.0.0.1:%d/prod-milford" % port, "ca_bundle": ca, "database": "external"},
        ]}


def run(argv):
    return dash.main(argv)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--days", type=int, default=60)
    ap.add_argument("--out", default="/tmp/aap-health-site")
    ap.add_argument("--port", type=int, default=19443)
    ap.add_argument("--redact", action="store_true")
    ap.add_argument("--end", default=None, help="last seeded day YYYY-MM-DD (default yesterday)")
    args = ap.parse_args()
    if not (HERE / "certs" / "server.pem").exists():
        subprocess.check_call([str(HERE / "make_certs.sh")])
    out = Path(args.out)
    if out.exists():
        subprocess.check_call(["rm", "-rf", str(out)])
    short_port = args.port + 1
    procs = [subprocess.Popen([sys.executable, str(HERE / "mock_platform.py"), "--port", str(p), "--cert",
                               str(HERE / "certs" / (c + ".pem")), "--key", str(HERE / "certs" / (c + ".key"))])
             for p, c in ((args.port, "server"), (short_port, "short"))]
    try:
        ctx = wait_up(args.port, str(HERE / "certs" / "server.pem"))
        wait_up(short_port, str(HERE / "certs" / "short.pem"))

        short_ctx = ssl.create_default_context(cafile=str(HERE / "certs" / "short.pem"))

        def mock(path):
            request.urlopen("https://127.0.0.1:%d%s" % (short_port, path), context=short_ctx).read()
            return request.urlopen("https://127.0.0.1:%d%s" % (args.port, path), context=ctx).read()

        # ---- per-instance tokens, four different sources ----
        tok_dir = Path(args.out + ".tokens")
        tok_dir.mkdir(parents=True, exist_ok=True)
        token_file = tok_dir / "prod-warren.token"
        token_file.write_text("token-prod-warren\n")
        os.chmod(token_file, 0o600)
        os.environ["AAP_TEST_TOKEN"] = "token-test"                     # default variable name
        os.environ["AAP_PROD_MILFORD_TOKEN"] = "token-prod-milford"     # default variable name with a dash
        os.environ["AAP_HEALTH_SECRETS_JSON"] = json.dumps({"AAP_QA_CUSTOM_TOKEN": "token-qa"})  # custom name, JSON
        cfg_path = Path(args.out + ".config.json")
        cfg_path.write_text(json.dumps(config(args.port, short_port, token_file), indent=2))
        base = ["-c", str(cfg_path), "-o", args.out, "-q"] + (["--redact"] if args.redact else [])

        # ---- 1. seed history ----
        end = date.fromisoformat(args.end) if args.end else date.today() - timedelta(days=1)
        codes, t0 = [], time.time()
        for i in range(args.days - 1, -1, -1):
            d = (end - timedelta(days=i)).isoformat()
            mock("/_mock/day?date=%s" % d)
            codes.append(run(base + ["--as-of", d]))
        print("seeded %d days in %.1fs, exit codes %s" % (args.days, time.time() - t0, sorted(set(codes))))
        assert all(c in (0, 1) for c in codes), codes

        # ---- 2. validate the site ----
        hist = json.loads((out / "history.json").read_text())
        latest = json.loads((out / "data" / "latest.json").read_text())
        assert len(hist["days"]) == args.days, len(hist["days"])
        assert [e["name"] for e in latest["environments"]] == NAMES, [e["name"] for e in latest["environments"]]
        assert sorted(latest["refreshed"]) == sorted(NAMES)
        envs = {e["name"]: e for e in latest["environments"]}
        for n, e in envs.items():
            comps = {c["component"] for c in e["checks"]}
            assert comps <= COMPS, (n, comps)
            assert (out / "env" / (n + ".html")).exists(), n
            assert not any(c["id"] == "gateway.token" for c in e["checks"]), (n, "token not found")
            assert e["status"] != "unknown", (n, e["errors"])
        for n in ("prod-warren", "prod-milford"):
            assert envs[n]["status"] in ("green", "amber"), (n, envs[n]["status"])
            assert envs[n]["score"] >= 85, (n, envs[n]["score"])
        assert envs["qa"]["status"] in ("red", "amber"), envs["qa"]["status"]
        assert envs["qa"]["score"] < envs["prod-warren"]["score"]
        for n in NAMES:
            assert (envs[n]["metrics"].get("ctl.jobs_24h") or 0) > 0, (n, "no jobs - mock date not set?")
        ids = {n: {c["id"]: c for c in e["checks"]} for n, e in envs.items()}
        assert ids["test"]["gateway.least_privilege"]["status"] == "warn", "test uses a superuser token"
        assert ids["qa"]["gateway.tls_cert"]["status"] == "warn", ids["qa"]["gateway.tls_cert"]
        assert ids["prod-warren"]["gateway.tls_cert"]["status"] == "ok"
        assert not any(k.startswith("hub.") for k in ids["test"]), "hub disabled on test"
        assert ids["prod-warren"]["controller.operator_db_load"]["value"] == "external database"
        for must in ("controller.event_lag", "eda.activations", "hub.status", "gateway.status", "controller.heartbeat"):
            assert must in ids["prod-milford"], must
        assert envs["prod-warren"]["info"]["token_source"].startswith("file ")
        assert envs["qa"]["info"]["token_source"] == "variable AAP_QA_CUSTOM_TOKEN"
        assert envs["prod-milford"]["info"]["token_source"] == "variable AAP_PROD_MILFORD_TOKEN"
        for n in NAMES:  # every metric comes from this repository's collectors/ package
            ran = {c["collector"]: c["status"].split(" ")[0] for c in envs[n]["details"]["collectors"]}
            assert ran == {"gateway": "ran", "controller": "ran", "eda": "ran",
                           "hub": "disabled" if n == "test" else "ran"}, (n, ran)
            for k in ("platform_services", "instances", "controller_metrics", "eda_activations"):
                assert envs[n]["details"].get(k), (n, k)
        for k in ("failed_jobs", "failures_by_node", "long_running_jobs", "hub_workers"):
            assert envs["qa"]["details"].get(k), ("qa", k)
        if envs["prod-warren"]["metrics"] != envs["prod-milford"]["metrics"]:
            pass
        else:
            raise AssertionError("Warren and Milford must not return identical data")
        overview = (out / "index.html").read_text()
        pages = {"index.html": overview}
        pages.update({"env/%s.html" % n: (out / "env" / (n + ".html")).read_text() for n in NAMES})
        for name, text in pages.items():
            assert not re.search(r"openshift|etcd|cluster-reader|prometheus", text, re.I), "OpenShift text in " + name
            tabs = re.findall(r'<nav class="nav"[^>]*>(.*?)</nav>', text)[0]
            for n, lbl in (("test", "Test"), ("qa", "QA"), ("prod-warren", "PROD Warren"),
                           ("prod-milford", "PROD Milford")):
                assert 'env/%s.html"' % n in tabs and ">%s</a>" % lbl in tabs or ">%s<" % lbl in tabs, (name, n)
            assert tabs.count("<a ") == 5, (name, tabs.count("<a "))
            assert tabs.count('class="on') == 1, name
        assert ">Production</h2>" in overview and ">Non-production</h2>" in overview
        assert overview.index(">Production</h2>") < overview.index(">Non-production</h2>")
        assert "Production instances" in overview and overview.count('class="card dom"') == 4
        assert (out / "index.html").stat().st_size > 20000
        csv_rows = (out / "data" / "checks_latest.csv").read_text().splitlines()
        assert {r.split(",")[0] for r in csv_rows[1:]} == set(NAMES)
        assert "token-" not in "".join(pages.values()) + (out / "data" / "latest.json").read_text(), "token leaked"
        for p in out.rglob("*.html"):
            assert oct(p.stat().st_mode & 0o777) == "0o644", p
        if args.redact:
            blob = "".join(pages.values()) + (out / "data" / "latest.json").read_text()
            assert "127.0.0.1" not in blob, "redaction leaked an address"

        # ---- 3. partial run: refresh only PROD Warren the next day ----
        nxt = (end + timedelta(days=1)).isoformat()
        mock("/_mock/day?date=%s" % nxt)
        before = {n: envs[n]["collected_at"] for n in NAMES}
        code = run(base + ["--as-of", nxt, "--env", "prod-warren"])
        assert code in (0, 1), code
        latest2 = json.loads((out / "data" / "latest.json").read_text())
        assert [e["name"] for e in latest2["environments"]] == NAMES, "partial run dropped instances"
        assert latest2["refreshed"] == ["prod-warren"]
        e2 = {e["name"]: e for e in latest2["environments"]}
        assert e2["prod-warren"]["collected_at"] != before["prod-warren"]
        for n in ("test", "qa", "prod-milford"):
            assert e2[n]["collected_at"] == before[n], n
        hist2 = json.loads((out / "history.json").read_text())
        assert sorted(hist2["days"][nxt]) == ["prod-warren"], hist2["days"][nxt].keys()
        assert run(base + ["--as-of", nxt, "--env", "nope"]) == 2, "unknown --env must fail"

        # ---- 4. outage on one instance does not affect the others ----
        nxt2 = (end + timedelta(days=2)).isoformat()
        mock("/_mock/day?date=%s" % nxt2)
        mock("/_mock/down?instance=prod-milford&on=1")
        t1 = time.time()
        code = run(base + ["--as-of", nxt2])
        mock("/_mock/down?instance=prod-milford&on=0")
        assert code == 1, code
        e3 = {e["name"]: e for e in json.loads((out / "data" / "latest.json").read_text())["environments"]}
        m3 = {c["id"]: c for c in e3["prod-milford"]["checks"]}
        assert e3["prod-milford"]["status"] == "red", e3["prod-milford"]["status"]
        assert m3["gateway.reachable"]["status"] == "fail" and len(m3) <= 4, sorted(m3)
        for n in ("test", "qa", "prod-warren"):
            assert e3[n]["status"] != "unknown", n
            assert {c["id"]: c for c in e3[n]["checks"]}["gateway.reachable"]["status"] == "ok", n
        assert "Data collection problems" in (out / "index.html").read_text()
        print("outage run took %.1fs" % (time.time() - t1))

        # ---- 5. overlapping run is refused ----
        stamp = (out / "index.html").stat().st_mtime
        with open(out / ".aap-health.lock", "a+") as fh:
            fcntl.flock(fh, fcntl.LOCK_EX | fcntl.LOCK_NB)
            assert run(base + ["--as-of", nxt2]) == 4
        assert (out / "index.html").stat().st_mtime == stamp

        # ---- 6. --check-config ----
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            assert run(["-c", str(cfg_path), "--check-config"]) == 0
        assert "token-" not in buf.getvalue() and "config OK" in buf.getvalue()
        for c in ("gateway", "controller", "eda", "hub"):
            assert "collectors/%s.py" % c in buf.getvalue(), ("--check-config lists collectors", c)
        saved = os.environ.pop("AAP_TEST_TOKEN")
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            assert run(["-c", str(cfg_path), "--check-config"]) == 2
        assert "MISSING (variable AAP_TEST_TOKEN)" in buf.getvalue(), buf.getvalue()
        os.environ["AAP_TEST_TOKEN"] = saved

        # ---- 7. mock is read-only and checks tokens per instance ----
        for method in ("POST", "PUT", "PATCH", "DELETE"):
            req = request.Request("https://127.0.0.1:%d/prod-warren/api/controller/v2/jobs/" % args.port,
                                  data=b"{}", method=method, headers={"Authorization": "Bearer token-prod-warren"})
            try:
                request.urlopen(req, context=ctx)
                raise AssertionError(method + " accepted")
            except error.HTTPError as exc:
                assert exc.code == 405, (method, exc.code)
        req = request.Request("https://127.0.0.1:%d/prod-warren/api/gateway/v1/me/" % args.port,
                              headers={"Authorization": "Bearer token-prod-milford"})
        try:
            request.urlopen(req, context=ctx)
            raise AssertionError("wrong token accepted")
        except error.HTTPError as exc:
            assert exc.code == 401

        # final full run so the site ends in a complete, current state
        assert run(base + ["--as-of", nxt2]) in (0, 1)
        total = sum(len(e["checks"]) for e in envs.values())
        print("OK - %d checks across %d instances; %s" % (
            total, len(envs), {n: (e["status"], e["score"]) for n, e in envs.items()}))
        return 0
    finally:
        for p in procs:
            p.terminate()


if __name__ == "__main__":
    sys.exit(main())
