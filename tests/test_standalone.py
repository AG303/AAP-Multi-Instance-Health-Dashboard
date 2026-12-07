#!/usr/bin/env python3
"""
Standalone test: proves the repository gathers every metric on its own.

  python3 tests/test_standalone.py

1. Imports: every .py file in the repository imports only the Python standard library or
   modules that live in this repository (collectors, aap_health_dashboard, mock_platform).
2. References: no file points at scripts, packages or paths from other repositories or projects
   (troubleshooting toolkit scripts, other dashboards, OpenShift helpers).
3. Isolated install: copies ONLY the runtime files (aap_health_dashboard.py and collectors/) to
   an empty temporary directory and runs them with `python3 -I` (no user site-packages, no
   PYTHONPATH), a minimal environment and cwd=/ against the four mock AAP instances:
   - aap_health_dashboard.py writes the site, all four collectors ran for every instance and
     every diagnostics table is filled from data the collectors gathered;
   - `python3 -m collectors` (run from the install directory) runs the collectors on their own and prints raw JSON;
   - a copy without collectors/ fails fast with a clear message (exit 2).

Exit code 0 when every assertion passes.
"""
import ast
import json
import os
import re
import shutil
import ssl
import subprocess
import sys
import tempfile
import time
from pathlib import Path
from urllib import request

HERE = Path(__file__).resolve().parent
ROOT = HERE.parent
LOCAL_MODULES = {"collectors", "aap_health_dashboard", "mock_platform"}
SKIP_DIRS = {".git", "__pycache__", "certs", "site", "node_modules"}
NAMES = ["test", "qa", "prod-warren", "prod-milford"]
COLLECTORS = ["gateway", "controller", "eda", "hub"]

# Python 3.9 has no sys.stdlib_module_names; this covers every stdlib module the repo may use.
FALLBACK_STDLIB = set("""
__future__ argparse ast base64 calendar collections concurrent contextlib copy csv dataclasses
datetime email errno fcntl functools glob gzip hashlib heapq hmac html http io ipaddress itertools
json logging math os pathlib platform queue random re shlex shutil signal socket socketserver ssl
stat statistics string struct subprocess sys tempfile textwrap threading time traceback types
typing unittest urllib uuid warnings zipfile zoneinfo
""".split())
STDLIB = set(getattr(sys, "stdlib_module_names", ())) or FALLBACK_STDLIB

# Text that would mean the code depends on something outside this repository.
FORBIDDEN = [
    (r"python/\d\d", "troubleshooting-toolkit script path"),
    (r"\bbash/\d\d", "troubleshooting-toolkit script path"),
    (r"(?i)\btoolkit\b", "troubleshooting toolkit"),
    (r"healthdash_core|ocp_health|openshift_health", "module from another dashboard"),
    (r"AAP-Health-Dashboard(?!-)|ansible-datacenter-automation|ansible-mcp-automation",
     "another repository"),
    (r"(?m)^\s*(?:pip3?|python3? -m pip) install", "third-party package install"),
    (r"git clone|git submodule", "fetches another repository"),
]
SCANNED = {".py", ".sh", ".md", ".json", ".yml", ".yaml", ".example", ".service", ".timer", ".conf", ""}


def files():
    for p in sorted(ROOT.rglob("*")):
        if p.is_file() and not (set(p.relative_to(ROOT).parts) & SKIP_DIRS):
            yield p


def check_imports():
    bad = []
    for p in files():
        if p.suffix != ".py":
            continue
        tree = ast.parse(p.read_text(), str(p))
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                mods = [a.name for a in node.names]
            elif isinstance(node, ast.ImportFrom):
                if node.level:  # relative import inside collectors/
                    assert p.parent.name == "collectors", "%s: relative import outside collectors/" % p
                    continue
                mods = [node.module]
            else:
                continue
            for m in mods:
                top = m.split(".")[0]
                if top not in STDLIB and top not in LOCAL_MODULES:
                    bad.append("%s:%d imports %s" % (p.relative_to(ROOT), node.lineno, m))
    assert not bad, "non-stdlib / external imports:\n  " + "\n  ".join(bad)
    print("ok  imports: standard library and this repository only")


def check_references():
    bad = []
    me = Path(__file__).resolve()
    for p in files():
        if p.resolve() == me or p.suffix not in SCANNED:
            continue
        text = p.read_text(errors="replace")
        for pat, why in FORBIDDEN:
            for m in re.finditer(pat, text):
                line = text.count("\n", 0, m.start()) + 1
                bad.append("%s:%d %s (%r)" % (p.relative_to(ROOT), line, why, m.group(0)))
    assert not bad, "references outside this repository:\n  " + "\n  ".join(bad)
    print("ok  references: nothing points at other repositories, projects or scripts")


def wait_up(port, cafile):
    ctx = ssl.create_default_context(cafile=cafile)
    for _ in range(50):
        try:
            request.urlopen("https://127.0.0.1:%d/_mock/day?date=2026-03-02" % port, context=ctx, timeout=2).read()
            return
        except Exception:  # noqa: BLE001
            time.sleep(0.2)
    raise SystemExit("mock on port %d did not start" % port)


def run(cmd, env, cwd="/"):
    return subprocess.run(cmd, cwd=cwd, env=env, capture_output=True, text=True, timeout=300)


def check_isolated(port):
    certs = HERE / "certs"
    if not (certs / "server.pem").exists():
        subprocess.check_call(["bash", str(HERE / "make_certs.sh")])
    ca = str(certs / "server.pem")
    mock = subprocess.Popen([sys.executable, str(HERE / "mock_platform.py"), "--port", str(port),
                             "--cert", ca, "--key", str(certs / "server.key")],
                            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    tmp = Path(tempfile.mkdtemp(prefix="aap-standalone-"))
    try:
        wait_up(port, ca)
        app = tmp / "app"
        (app / "collectors").mkdir(parents=True)
        shutil.copy2(ROOT / "aap_health_dashboard.py", app)
        for f in sorted((ROOT / "collectors").glob("*.py")):
            shutil.copy2(f, app / "collectors")
        shipped = sorted(p.name for p in (app / "collectors").iterdir())
        cfg = {"dashboard_title": "Standalone test", "report_tz": "America/Chicago",
               "environments": [{"name": n, "label": n.upper(), "tier": "prod" if n.startswith("prod") else n,
                                 "aap_url": "https://127.0.0.1:%d/%s" % (port, n), "ca_bundle": ca,
                                 "hub_enabled": n != "test"} for n in NAMES]}
        (tmp / "environments.json").write_text(json.dumps(cfg))
        env = {"PATH": "/usr/bin:/bin", "LANG": "C.UTF-8", "PYTHONDONTWRITEBYTECODE": "1",
               "HOME": str(tmp)}
        env.update({"AAP_%s_TOKEN" % n.upper().replace("-", "_"): "token-" + n for n in NAMES})
        py = [sys.executable, "-I", "-B"]  # -I ignores PYTHON* variables, so -B as well

        # 1. the dashboard, from an empty directory, with nothing else installed
        r = run(py + [str(app / "aap_health_dashboard.py"), "-c", str(tmp / "environments.json"),
                      "-o", str(tmp / "site"), "--as-of", "2026-03-02", "-q"], env)
        assert r.returncode == 0, "dashboard run failed (%d):\n%s" % (r.returncode, r.stderr[-3000:])
        latest = json.loads((tmp / "site" / "data" / "latest.json").read_text())
        snaps = {s["name"]: s for s in latest["environments"]}
        assert sorted(snaps) == sorted(NAMES), sorted(snaps)
        need = ["platform_services", "instances", "failed_jobs", "failures_by_node", "controller_metrics",
                "eda_activations", "collectors"]
        for n in NAMES:
            s = snaps[n]
            ran = {c["collector"]: c["status"].split(" ")[0] for c in s["details"]["collectors"]}
            want = {c: "ran" for c in COLLECTORS}
            if n == "test":
                want["hub"] = "disabled"
            assert ran == want, (n, ran)
            missing = [k for k in need if not s["details"].get(k)]
            assert not missing, (n, "empty diagnostics", missing)
            assert len(s["checks"]) >= 25, (n, len(s["checks"]))
        qa = snaps["qa"]["details"]
        for k in ("long_running_jobs", "hub_workers"):
            assert qa.get(k), ("qa", k)
        page = (tmp / "site" / "env" / "qa.html").read_text()
        for t in ("Platform services", "Pending and waiting jobs", "Long-running jobs", "Failed jobs, 24h",
                  "Failures by execution node, 24h", "Controller metrics", "Failed rulebook processes, 24h",
                  "Hub workers and content apps", "Hub tasks", "Collectors run", "collectors/controller.py"):
            assert t in page, ("qa.html missing", t)
        # every "see '<table>' on this tab" hint names a table that exists on the tab
        for hint in set(re.findall(r"see &#x27;([^&]+)&#x27; on this", page, re.I)):
            assert ("<summary>%s (" % hint) in page, ("hint names a missing table", hint)
        assert not list(app.rglob("__pycache__")), "bytecode written into the install directory"
        print("ok  isolated dashboard run: %d instances x %d collectors, files %s"
              % (len(NAMES), len(COLLECTORS), ", ".join(shipped)))

        # 2. collectors on their own (raw JSON, nothing written)
        # -E -s instead of -I: -m needs the working directory (the install dir) on sys.path
        r = run([sys.executable, "-E", "-s", "-B", "-m", "collectors", "-c", str(tmp / "environments.json"), "-e", "prod-warren",
                      "--only", "controller", "-q"], env, cwd=str(app))
        assert r.returncode == 0, "python -m collectors failed (%d):\n%s" % (r.returncode, r.stderr[-3000:])
        res = json.loads(r.stdout)[0]
        ran = {c["collector"]: c["status"] for c in res["collectors"]}
        assert ran == {"gateway": "ran", "controller": "ran"}, ran
        assert res["reachable"] is True and res["metrics"].get("ctl.instances") is not None, res["metrics"]
        assert not (app / "site").exists() and not list(app.rglob("__pycache__"))
        print("ok  python3 -m collectors: controller collector ran on its own")

        # 3. incomplete install fails clearly
        broken = tmp / "broken"
        broken.mkdir()
        shutil.copy2(ROOT / "aap_health_dashboard.py", broken)
        r = run(py + [str(broken / "aap_health_dashboard.py"), "--version"], env)
        assert r.returncode == 2 and "collectors/ package must sit next to this script" in r.stderr, \
            (r.returncode, r.stderr)
        print("ok  missing collectors/ is reported clearly (exit 2)")
    finally:
        mock.terminate()
        mock.wait(timeout=10)
        shutil.rmtree(tmp, ignore_errors=True)


def main():
    port = int(os.environ.get("AAP_STANDALONE_PORT", "19543"))
    check_imports()
    check_references()
    check_isolated(port)
    print("OK - standalone")
    return 0


if __name__ == "__main__":
    sys.exit(main())
