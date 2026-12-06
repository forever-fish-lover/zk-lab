"""E3: SIGKILL two of three servers (no quorum), probe the survivor for >= 15 s,
confirm no write completes, restore quorum, then E4 rejoin and audit."""
from __future__ import annotations

import time

from ..collector import healthy, role_line
from ..common import ms
from .base import Experiment


def e3(x: Experiment) -> str:
    x.preflight()
    w = x.new_writer("main")
    x.wait_acks(w, x.inv.s("e3_baseline_acks"), 30)
    leader = x.pick("leader")
    follower = max(s for s in x.inv.sids if s != leader)
    survivor = [s for s in x.inv.sids if s not in (leader, follower)][0]
    r1 = x.kill(leader, expect_role="leader")
    x.mark("t_signal_sent", r1["t_signal_sent"], sid=leader)
    r2 = x.kill(follower)
    t_lost = x.mark("t_quorum_lost", r2["t_dead_confirmed"], dead=f"zk{leader},zk{follower}", survivor=f"zk{survivor}")

    nq = x.new_writer("nqprobe", sids=[survivor], rate=1, retry_unknown=False, connect_wait=False)
    time.sleep(x.inv.s("no_quorum_window_s"))
    nq._stop_new.set()
    nq._thread.join(x.inv.s("op_deadline_s") + 2)
    t_end = x.mark("t_window_end")
    nq.stop()        # closes the probe session BEFORE quorum returns: queued creates cannot complete later

    nq_ops = [o for o in nq.snapshot() if o.first_invoke_ns and t_lost < o.first_invoke_ns <= t_end]
    nq_ok = [o.id for o in nq.snapshot() if o.status == "API_OK"]
    outcomes: dict[str, int] = {}
    for o in nq_ops:
        outcomes[o.first_attempt_outcome or "PENDING"] = outcomes.get(o.first_attempt_outcome or "PENDING", 0) + 1
    x.check("e3_probe_invoked", True if nq_ops else None, f"{len(nq_ops)} fresh create invocations in window")
    x.check("e3_no_write_without_quorum", not nq_ok, f"probe successes: {nq_ok}" if nq_ok else "0 successes")

    r3 = x.restart(follower)
    t_restore = x.mark("t_restore_sent", r3["t_start_sent"], sid=follower)
    main_bad = [o.id for o in w.snapshot()
                if o.first_invoke_ns and o.first_invoke_ns > t_lost and o.ack_ns and o.ack_ns < t_restore]
    x.check("e3_main_writer_no_new_ack_without_quorum", not main_bad, f"{main_bad}" if main_bad else "none")

    pair = [survivor, follower]
    t_q, snap = x.col.wait_until(lambda s: healthy(s, pair), x.inv.s("recovery_deadline_s"),
                                 after_ns=r3["t_running"], sids=pair)
    if t_q:
        x.mark("t_quorum_restored_seen", t_q, roles=role_line(snap))
    p, t_f, t_s = x.probe_until_stable("probe", after_ns=t_q or r3["t_running"])
    p.stop()
    if t_s:
        x.mark("t_stable_ok", t_s)
    x.check("e3_writes_recover_after_quorum", t_s is not None, f"{ms(t_restore, t_s)} ms after restart sent")

    states_in_window = sorted({(o.get("state"), o.get("zabstate"), o.get("err"))
                               for o in x.rec.read_stream("admin")
                               if o["sid"] == survivor and t_lost < o["t_ns"] < t_end}, key=str)
    x.metrics["no_quorum"] = {
        "killed": [leader, follower], "survivor": survivor,
        "window_ms": ms(t_lost, t_end), "probe_invocations": len(nq_ops), "probe_outcomes": outcomes,
        "survivor_admin_states_in_window": [list(s) for s in states_in_window],
        "restore_sent_to_quorum_seen_ms": ms(t_restore, t_q),
        "restore_sent_to_stable_ok_ms": ms(t_restore, t_s),
    }
    w.stop()             # stop new IDs + bounded drain of the main writer's pending op, close session
    x.rejoin(leader)     # third node back with its original data -> fresh writes -> audit all 3
    return x.finish("t_signal_sent")
