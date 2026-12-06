"""Experiments E0-E4.

E0  baseline.py     3/3 healthy, steady writes, audit.
E1  failover.py     SIGKILL one follower, keep writing, audit survivors, then E4.
E2  failover.py     SIGKILL the current leader (main demo), measure recovery, audit survivors, then E4.
E3  quorum_loss.py  SIGKILL two of three (lose quorum), probe the survivor for >= 15 s, restore, audit.
E4  base.py         Experiment.rejoin(): restart the killed server with its original volumes,
                    wait until it rejoins, fresh writes, audit all 3.
"""
from .base import Experiment, PreflightError
from .baseline import e0
from .failover import e1, e2
from .quorum_loss import e3

SCENARIOS = {"e0": e0, "e1": e1, "e2": e2, "e3": e3}

__all__ = ["Experiment", "PreflightError", "SCENARIOS"]
