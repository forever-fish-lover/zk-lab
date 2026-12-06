"""E1 / E2: SIGKILL one server while writing, measure recovery, audit survivors, then E4 rejoin.

E1 kills a follower (control case), E2 kills the current leader (main demo).
"""
from __future__ import annotations

import time

from ..collector import healthy, leaders, role_line
from ..common import ms
from .base import Experiment


def single_failure(x: Experiment, role: str) -> str:
    x.preflight()
    w = x.new_writer("main")
    x.wait_acks(w, 25, 30)
    victim = x.pick(role)
    survivors = [s for s in x.inv.sids if s != victim]
    rk = x.kill(victim, expect_role=role)
    t_sig = x.mark("t_signal_sent", rk["t_signal_sent"], sid=victim)
    t_dead = x.mark("t_dead_confirmed", rk["t_dead_confirmed"], sid=victim)

    probe = x.new_writer("probe", rate=x.inv.s("probe_rate_ops_per_s"), connect_wait=False)
    t_role, snap = x.col.wait_until(lambda s: len(leaders(s, survivors)) == 1,
                                    x.inv.s("recovery_deadline_s"), after_ns=t_dead, sids=survivors)
    if t_role:
        x.mark("t_role_seen", t_role, leader=leaders(snap, survivors)[0])
    t_bc, snap_bc = x.col.wait_until(lambda s: healthy(s, survivors), x.inv.s("recovery_deadline_s"),
                                     after_ns=t_dead, sids=survivors)
    if t_bc:
        x.mark("t_broadcast_seen", t_bc, roles=role_line(snap_bc))

    deadline = time.monotonic() + x.inv.s("recovery_deadline_s")
    t_fresh = t_stable = None
    while time.monotonic() < deadline:
        pf, t_stable = probe.stable_after(t_dead)
        mf, _ = w.stable_after(t_dead)
        t_fresh = min([t for t in (pf, mf) if t] or [None]) if (pf or mf) else None
        if t_stable:
            break
        time.sleep(0.05)
    if t_fresh:
        x.mark("t_fresh_ok", t_fresh)
    if t_stable:
        x.mark("t_stable_ok", t_stable)
    time.sleep(2)                       # a little more traffic on the new leader
    probe.stop()
    w.stop()

    new_leader = leaders(snap, survivors)[0] if t_role else None
    x.metrics["failover"] = {
        "victim": victim, "victim_role": role, "new_leader": new_leader,
        # docker CLI latency makes t_dead_confirmed late; the election can finish before it.
        # signal_* is an upper bound measured from the moment the kill was issued.
        "signal_to_dead_ms": ms(t_sig, t_dead),
        "signal_to_role_seen_ms": ms(t_sig, t_role),
        "signal_to_broadcast_seen_ms": ms(t_sig, t_bc),
        "signal_to_stable_ok_ms": ms(t_sig, t_stable),
        "dead_to_role_seen_ms": ms(t_dead, t_role),
        "dead_to_broadcast_seen_ms": ms(t_dead, t_bc),
        "dead_to_fresh_ok_ms": ms(t_dead, t_fresh),
        "dead_to_stable_ok_ms": ms(t_dead, t_stable),
        "main_writer_unknown_attempts": sum(1 for o in w.snapshot() if o.first_attempt_outcome == "UNKNOWN"),
    }
    x.check("new_leader_seen" if role == "leader" else "leader_still_present", t_role is not None,
            f"zk{new_leader}" if new_leader else "no leader among survivors")
    if role == "leader":
        x.check("new_leader_is_not_victim", new_leader is not None and new_leader != victim, f"zk{new_leader}")
    x.check("fresh_writes_recovered", t_stable is not None,
            f"3 consecutive fresh creates {ms(t_dead, t_stable)} ms after dead confirmed")
    x.audit(survivors, "survivors")
    x.rejoin(victim)
    return x.finish("t_signal_sent")


def e1(x: Experiment) -> str:
    return single_failure(x, "follower")


def e2(x: Experiment) -> str:
    return single_failure(x, "leader")
