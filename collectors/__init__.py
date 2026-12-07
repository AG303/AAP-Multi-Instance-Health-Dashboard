"""collectors - every script that gathers data from an AAP 2.6 instance.

aap_health_dashboard.py imports this package and, for each configured instance (Test, QA,
PROD Warren, PROD Milford, ...), runs every collector in COLLECTORS against that instance's own
aap_url with that instance's own read-only token:

  gateway     collectors/gateway.py     platform gateway: token, TLS, services, identity, reachability
  controller  collectors/controller.py  automation controller: cluster, capacity, jobs, schedules, subscription
  eda         collectors/eda.py         Event-Driven Ansible: status, activations, rulebook processes
  hub         collectors/hub.py         automation hub: Pulp status, storage, tasks

The gateway collector runs first; if the instance cannot be reached the others are skipped and
the instance is reported Red. eda and hub are skipped when "eda_enabled" / "hub_enabled" is false.

Standalone use (prints JSON, writes nothing):
  python3 -m collectors -c environments.json -e qa
  python3 -m collectors -c environments.json -e prod-warren --only controller

Standard library only; HTTP GET only. Nothing outside this repository is needed.
"""
import time

from .common import VERSION, Instance, log
from .controller import ControllerCollector
from .eda import EdaCollector
from .gateway import GatewayCollector
from .hub import HubCollector

COLLECTORS = (GatewayCollector, ControllerCollector, EdaCollector, HubCollector)
NAMES = tuple(c.name for c in COLLECTORS)

__all__ = ["COLLECTORS", "NAMES", "VERSION", "Instance", "run_instance", "describe"]


def run_instance(env, settings, thresholds, now, previous=None, quiet=False, only=None):
    """Run every collector (or only the named ones) against one AAP instance. Returns the Instance.

    The gateway collector always runs, because it establishes that the instance is reachable.
    """
    inst = Instance(env, settings, thresholds, now, previous, quiet)
    for cls in COLLECTORS:
        col = cls(inst)
        if only and cls.name not in only and cls.name != "gateway":
            continue
        if not col.enabled():
            inst.ran.append({"collector": cls.name, "status": "disabled (%s: false)" % cls.enabled_key,
                             "seconds": 0})
            continue
        if cls.requires_reachable and inst.reachable is False:
            inst.ran.append({"collector": cls.name, "status": "skipped (instance unreachable)", "seconds": 0})
            continue
        t0 = time.monotonic()
        col.run()
        inst.ran.append({"collector": cls.name, "status": "ran", "seconds": round(time.monotonic() - t0, 2)})
    inst.details["collectors"] = inst.ran
    inst.info["collectors"] = ", ".join("%s %s" % (r["collector"], r["status"]) for r in inst.ran)
    log("  [%s] collectors: %s" % (env["name"], inst.info["collectors"]), quiet)
    return inst


def describe():
    """[(name, module file, title)] - used by --check-config to show what will run."""
    import sys
    return [(c.name, sys.modules[c.__module__].__file__, c.title) for c in COLLECTORS]
