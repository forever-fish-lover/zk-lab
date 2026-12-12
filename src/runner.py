"""Run one trial of a scenario. Shared by the CLI (`python -m src run`) and the web UI."""
from __future__ import annotations

from typing import Callable

from .common import Inventory
from .scenarios import SCENARIOS, Experiment


def run_trial(inv: Inventory, scenario: str, out: str = "runs",
              on_start: Callable[[Experiment], None] | None = None) -> tuple[Experiment, str]:
    """Create a fresh Experiment, run the scenario, always finish and write results.
    Returns (experiment, result) where result is PASS / FAIL / INCONCLUSIVE / ERROR."""
    x = Experiment(inv, scenario, out)
    if on_start:
        on_start(x)
    try:
        res = SCENARIOS[scenario](x)
    except Exception as e:  # noqa: BLE001
        print(f"!! harness/environment error: {e!r}")
        x.check("harness_error", None, repr(e))
        x.emergency_cleanup()      # restart anything we killed, stop writers
        x.finish()
        res = "ERROR"
    return x, res
