"""Run the collectors against one or more instances and print the raw results as JSON.

  python3 -m collectors -c environments.json -e qa
  python3 -m collectors -c environments.json -e prod-warren --only controller --only hub

Uses the same environments.json, thresholds and token lookup as aap_health_dashboard.py, and
writes nothing (no site, no history). Exit 0 when every requested instance was reached, else 1.
"""
import argparse
import json
import os
import sys
from datetime import datetime

from . import NAMES, run_instance
from .common import UTC


def main(argv=None):
    ap = argparse.ArgumentParser(prog="python3 -m collectors", description=__doc__.split("\n\n")[0])
    ap.add_argument("-c", "--config", default=os.environ.get("AAP_HEALTH_CONFIG", "environments.json"))
    ap.add_argument("-e", "--env", action="append", required=True, help="instance name (repeatable)")
    ap.add_argument("--only", action="append", choices=NAMES, help="collector to run (repeatable); gateway always runs")
    ap.add_argument("-q", "--quiet", action="store_true")
    args = ap.parse_args(argv)
    # Reuse the dashboard's config loader (defaults, validation) when it is next to this package.
    here = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    if here not in sys.path:
        sys.path.insert(0, here)
    import aap_health_dashboard as dash  # noqa: E402 - same repository, never another project
    cfg = dash.load_config(args.config)
    envs = {e["name"]: e for e in cfg["environments"]}
    unknown = [n for n in args.env if n not in envs]
    if unknown:
        print("unknown instance(s): %s; configured: %s" % (", ".join(unknown), ", ".join(sorted(envs))), file=sys.stderr)
        return 2
    now = datetime.now(UTC)
    out, code = [], 0
    for name in args.env:
        env = envs[name]
        thresholds = dict(cfg["thresholds"], **(env.get("thresholds") or {}))
        inst = run_instance(env, dict(cfg["settings"]), thresholds, now, None, args.quiet, args.only)
        if inst.reachable is not True:
            code = 1
        out.append({"name": name, "reachable": inst.reachable, "collectors": inst.ran, "checks": inst.checks,
                    "metrics": inst.metrics, "details": inst.details, "info": inst.info, "errors": inst.errors,
                    "requests": inst.aap.requests})
    json.dump(out, sys.stdout, indent=2, default=str)
    print()
    return code


if __name__ == "__main__":
    sys.exit(main())
