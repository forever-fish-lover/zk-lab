"""CLI.

  uv run python -m src status
  uv run python -m src preflight
  uv run python -m src run e2 [--trials 5]

Exit code: 0 PASS, 1 FAIL, 2 INCONCLUSIVE, 3 harness/environment error.
"""
from __future__ import annotations

import argparse
import logging
import sys
import time

from .backend import DockerBackend
from .collector import Collector, healthy, role_line
from .common import Recorder, load_inventory
from .scenarios import SCENARIOS, Experiment

CODES = {"PASS": 0, "FAIL": 1, "INCONCLUSIVE": 2}


def cmd_status(inv) -> int:
    import tempfile
    rec = Recorder(tempfile.mkdtemp(prefix="zklab-status-"))
    be = DockerBackend()
    for n in inv.nodes:
        st = be.identity(n)
        print(f"{n.container}: running={st['running']} pid={st['pid']} started={st['started_at']}")
    snap = Collector(inv, rec).query_now(record=False)
    print(role_line(snap))
    print("healthy:", healthy(snap, inv.sids))
    return 0 if healthy(snap, inv.sids) else 3


def cmd_preflight(inv, out: str) -> int:
    x = Experiment(inv, "preflight", out)
    try:
        x.preflight()
        x.check("preflight", True)
    except Exception as e:  # noqa: BLE001
        print(f"PREFLIGHT FAILED: {e}")
        x.finish()
        return 3
    return CODES[x.finish()]


def cmd_run(inv, scenario: str, trials: int, out: str) -> int:
    results = []
    for i in range(trials):
        print(f"\n===== {scenario.upper()} trial {i + 1}/{trials} =====")
        x = Experiment(inv, scenario, out)
        try:
            res = SCENARIOS[scenario](x)
        except Exception as e:  # noqa: BLE001
            print(f"!! harness/environment error: {e!r}")
            x.check("harness_error", None, repr(e))
            x.emergency_cleanup()
            x.finish()
            res = "ERROR"
        results.append((x.run_id, res))
        print(f"----- {x.run_id}: {res}  ({x.rec.run_dir})")
        if i + 1 < trials:
            time.sleep(5)
    print("\n" + "\n".join(f"{rid}: {r}" for rid, r in results))
    worst = max((CODES.get(r, 3) for _, r in results), default=3)
    return worst


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(prog="python -m src")
    ap.add_argument("--inventory", default="configs/docker.json")
    ap.add_argument("--out", default="runs")
    sub = ap.add_subparsers(dest="cmd", required=True)
    sub.add_parser("status")
    sub.add_parser("preflight")
    r = sub.add_parser("run")
    r.add_argument("scenario", choices=sorted(SCENARIOS))
    r.add_argument("--trials", type=int, default=1)
    a = ap.parse_args(argv)

    logging.basicConfig(level=logging.WARNING)
    logging.getLogger("kazoo").setLevel(logging.CRITICAL)
    inv = load_inventory(a.inventory)
    if a.cmd == "status":
        return cmd_status(inv)
    if a.cmd == "preflight":
        return cmd_preflight(inv, a.out)
    return cmd_run(inv, a.scenario, a.trials, a.out)


if __name__ == "__main__":
    sys.exit(main())
