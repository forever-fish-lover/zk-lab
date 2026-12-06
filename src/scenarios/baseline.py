"""E0 baseline: 3/3 healthy, steady writes for 10 s, audit every node."""
from __future__ import annotations

import time

from .base import Experiment


def e0(x: Experiment) -> str:
    x.preflight()
    w = x.new_writer("main")
    time.sleep(10)
    w.stop()
    snapshot = w.snapshot()
    x.check("e0_writes_acked", w.ack_count() > 0, f"{w.ack_count()} acks")
    bad = [o.id for o in snapshot if o.first_attempt_outcome != "API_OK"]
    x.check("e0_no_unknown_in_baseline", not bad, f"non-OK first attempts: {bad[:5]}")
    x.audit(x.inv.sids, "final")
    return x.finish()
