"""Experiments E0-E4.

E0  baseline: 3/3 healthy, steady writes, audit.
E1  SIGKILL one follower, keep writing, audit survivors, then E4.
E2  SIGKILL the current leader (main demo), measure recovery, audit survivors, then E4.
E3  SIGKILL two of three (lose quorum), probe the survivor for >= 15 s, restore, audit.
E4  restart the killed server with its original volumes, wait until it rejoins, fresh writes, audit all 3.
"""
from __future__ import annotations

import datetime as _dt
import importlib.metadata
import os
import platform
import re
import statistics
import time
import uuid

from .audit import run_audit
from .backend import BackendError, DockerBackend
from .collector import Collector, healthy, leaders, role_line
from .common import Inventory, Recorder, mono, ms, utc
from .workload import Writer, make_client

ZAB_LOG_RE = re.compile(
    r"Peer state changed|LEADER ELECTION TOOK|Getting a (diff|snapshot)|Sending (DIFF|SNAP|TRUNC)"
    r"|Synchronizing with Leader|LOOKING|New election|Have quorum|Shutting down|Exception when following")


class PreflightError(RuntimeError):
    pass


class Experiment:
    def __init__(self, inv: Inventory, scenario: str, out_root: str = "runs"):
        self.inv = inv
        self.scenario = scenario
        self.run_uuid = uuid.uuid4().hex
        stamp = _dt.datetime.now().strftime("%Y%m%d-%H%M%S")
        self.run_id = f"{stamp}-{scenario}-{self.run_uuid[:6]}"
        self.rec = Recorder(os.path.join(out_root, self.run_id))
        self.backend = DockerBackend()
        self.col = Collector(inv, self.rec)
        self.ops_root = f"/zklab/runs/{self.run_uuid}/ops"
        self.start_utc = utc()
        self.marks: dict[str, int] = {}
        self.metrics: dict = {}
        self.checks: dict[str, dict] = {}
        self.audits: dict[str, dict] = {}
        self.writers: list[Writer] = []
        self.down: set[int] = set()
        self._col_started = False

    # ---------- bookkeeping ----------
    def mark(self, name: str, t: int | None = None, **kw) -> int:
        t = t or mono()
        self.marks[name] = t
        self.rec.event(name, **kw)
        return t

    def check(self, name: str, ok: bool | None, detail: str = "") -> None:
        """ok=True pass, False fail, None inconclusive."""
        self.checks[name] = {"ok": ok, "detail": detail}
        self.rec.event("CHECK", check=name, ok=ok, detail=detail)

    def manifest(self) -> None:
        nodes = {}
        for n in self.inv.nodes:
            try:
                nodes[n.container] = self.backend.describe(n)
            except Exception as e:  # noqa: BLE001
                nodes[n.container] = {"error": repr(e)}
        mem = self.backend._docker("info", "--format", "{{.NCPU}} {{.MemTotal}}").stdout.split()
        self.rec.save_json("manifest.json", {
            "run_id": self.run_id, "run_uuid": self.run_uuid, "scenario": self.scenario,
            "started_utc": self.start_utc, "ops_root": self.ops_root,
            "profile": self.inv.profile, "topology_note": self.inv.topology_note,
            "inventory": self.inv.raw, "nodes": nodes,
            "controller": {"python": platform.python_version(), "platform": platform.platform(),
                           "kazoo": importlib.metadata.version("kazoo"), "cpu_count": os.cpu_count()},
            "docker_engine": {"ncpu": mem[0] if mem else None,
                              "mem_bytes": mem[1] if len(mem) > 1 else None},
        })

    # ---------- cluster helpers ----------
    @property
    def alive(self) -> list[int]:
        return [s for s in self.inv.sids if s not in self.down]

    def preflight(self) -> int:
        self.manifest()
        for n in self.inv.nodes:
            ident = self.backend.identity(n)
            if not ident["running"]:
                raise PreflightError(f"{n.container} is not running (run: docker compose up -d)")
            self.backend.verify_quorum_peer(n)
        if not self._col_started:
            self.col.start()
            self._col_started = True
        t, snap = self.col.wait_until(lambda s: healthy(s, self.inv.sids), 60)
        if t is None:
            raise PreflightError(f"ensemble not healthy: {role_line(snap)}")
        leader = leaders(snap, self.inv.sids)[0]
        t1 = mono()
        time.sleep(1.0)
        t2, snap2 = self.col.wait_until(lambda s: healthy(s, self.inv.sids), 5, after_ns=t1)
        if t2 is None or leaders(snap2, self.inv.sids) != [leader]:
            raise PreflightError(f"roles not stable for 1 s: {role_line(snap2)}")
        c = make_client(self.inv.hosts(), self.inv.s("session_timeout_s"))
        try:
            c.start(timeout=15)
            c.ensure_path(self.ops_root)
            c.ensure_path("/zklab/barriers")
            c.create(f"/zklab/runs/{self.run_uuid}/preflight", b"ok")
        finally:
            c.stop()
            c.close()
        self.rec.event("PREFLIGHT_OK", leader=leader, roles=role_line(snap2))
        return leader

    def new_writer(self, wid: str, sids: list[int] | None = None, rate: float | None = None,
                   retry_unknown: bool = True, connect_wait: bool = True) -> Writer:
        s = self.inv.s
        w = Writer(writer_id=wid, hosts=self.inv.hosts(sids), ops_root=self.ops_root, run_id=self.run_id,
                   rec=self.rec, rate=rate or s("rate_ops_per_s"), session_timeout_s=s("session_timeout_s"),
                   op_deadline_s=s("op_deadline_s"), drain_deadline_s=s("drain_deadline_s"),
                   max_retries=s("max_retries_per_op"), retry_unknown=retry_unknown)
        w.connect(wait=connect_wait)
        w.start()
        self.writers.append(w)
        self.rec.event("WRITER_START", writer=wid, hosts=w.hosts)
        return w

    def wait_acks(self, w: Writer, n: int, timeout: float) -> None:
        deadline = time.monotonic() + timeout
        while w.ack_count() < n:
            if time.monotonic() > deadline:
                raise PreflightError(f"writer {w.writer_id} got only {w.ack_count()} acks in {timeout}s")
            time.sleep(0.1)

    def pick(self, role: str) -> int:
        snap = self.col.query_now()
        if not healthy(snap, self.alive):
            raise PreflightError(f"not healthy before fault injection: {role_line(snap)}")
        leader = leaders(snap, self.alive)[0]
        if role == "leader":
            return leader
        return max(s for s in self.alive if s != leader)

    def kill(self, sid: int, expect_role: str | None = None) -> dict:
        node = self.inv.node(sid)
        ident = self.backend.identity(node)
        if expect_role:
            # re-check immediately before the signal: never kill a node that is only "leader" on an old screen
            snap = self.col.query_now()
            is_leader = bool(snap[sid].get("state") == "OK" and snap[sid].get("is_leader"))
            if (expect_role == "leader") != is_leader:
                raise PreflightError(f"zk{sid} is no longer the {expect_role}: {role_line(snap)}")
        res = self.backend.kill(node, ident)
        self.down.add(sid)
        self.rec.event("KILLED", sid=sid, role=expect_role, pid=ident["pid"],
                       signal_to_dead_ms=ms(res["t_signal_sent"], res["t_dead_confirmed"]))
        return res

    def restart(self, sid: int) -> dict:
        res = self.backend.start(self.inv.node(sid))
        self.down.discard(sid)
        self.rec.event("RESTARTED", sid=sid, pid=res["identity"]["pid"])
        return res

    def probe_until_stable(self, wid: str, after_ns: int, sids: list[int] | None = None,
                           n: int = 3) -> tuple[Writer, int | None, int | None]:
        p = self.new_writer(wid, sids, rate=self.inv.s("probe_rate_ops_per_s"), connect_wait=False)
        deadline = time.monotonic() + self.inv.s("recovery_deadline_s")
        t_fresh = t_stable = None
        while time.monotonic() < deadline:
            t_fresh, t_stable = p.stable_after(after_ns, n)
            if t_stable:
                break
            time.sleep(0.05)
        return p, t_fresh, t_stable

    def audit(self, sids: list[int], label: str) -> dict:
        v = run_audit(self.inv, sids, self.ops_root, self.writers, self.rec, label)
        self.audits[label] = v
        self.check(f"audit_{label}", {"PASS": True, "FAIL": False}.get(v["result"]),
                   "; ".join(v["reasons"]) or f"{v['counts']}")
        return v

    def rejoin(self, sid: int) -> None:
        """E4: restart with original data, wait for 3/3 broadcast, fresh writes, full audit."""
        r = self.restart(sid)
        t_h, snap = self.col.wait_until(lambda s: healthy(s, self.inv.sids), 60, after_ns=r["t_running"])
        self.check("e4_rejoined", t_h is not None, role_line(snap))
        if t_h is None:
            return
        o = snap[sid]
        self.metrics["e4"] = {"rejoin_role": "leader" if o.get("is_leader") else "follower",
                              "restart_to_broadcast_ms": ms(r["t_start_sent"], t_h),
                              "roles": role_line(snap)}
        p, _f, t_s = self.probe_until_stable("rejoin", after_ns=t_h)
        p.stop()
        self.check("e4_fresh_writes_after_rejoin", t_s is not None, "3 consecutive fresh creates")
        self.audit(self.inv.sids, "final")

    # ---------- results ----------
    def timeline(self, ref_ns: int | None) -> dict[int, list]:
        """Per-node transitions of (state, role, zab phase) as seen by the collector."""
        out: dict[int, list] = {s: [] for s in self.inv.sids}
        last: dict[int, tuple] = {}
        for o in self.rec.read_stream("admin"):
            sid = o["sid"]
            role = None if o.get("state") != "OK" else ("LEADER" if o.get("is_leader") else "follower")
            key = (o.get("state"), role, o.get("zabstate"), o.get("leader_id"))
            if last.get(sid) != key:
                last[sid] = key
                out[sid].append({"t_ms": ms(ref_ns, o["t_ns"]) if ref_ns else None, "utc": o["utc"],
                                 "state": key[0], "role": key[1], "zab": key[2], "leader_id": key[3],
                                 "zxid": o.get("last_zxid")})
        return out

    def collect_logs(self) -> dict[str, list[str]]:
        os.makedirs(os.path.join(self.rec.run_dir, "logs"), exist_ok=True)
        zab = {}
        for n in self.inv.nodes:
            try:
                text = self.backend.logs_since(n, self.start_utc)
            except Exception as e:  # noqa: BLE001
                text = f"<logs unavailable: {e!r}>"
            with open(os.path.join(self.rec.run_dir, "logs", f"{n.container}.log"), "w", encoding="utf-8") as f:
                f.write(text)
            zab[n.container] = [line.strip()[:220] for line in text.splitlines() if ZAB_LOG_RE.search(line)]
        return zab

    def finish(self, ref_mark: str | None = None) -> str:
        for w in self.writers:      # nothing may keep writing after the run
            if w.client and not w.close_info:
                w._stop_new.set()
                w._halt.set()
                w.close()
        if self._col_started:
            self.col.stop()
        ref = self.marks.get(ref_mark) if ref_mark else None
        zab_lines = self.collect_logs()
        ops = [o.summary() for w in self.writers for o in w.snapshot()]
        lat = [(o["ack_ns"] - o["first_invoke_ns"]) / 1e6 for o in ops
               if o["status"] == "API_OK" and o["first_attempt_outcome"] == "API_OK"]
        if lat:
            lat.sort()
            self.metrics["create_latency_ms"] = {
                "n": len(lat), "p50": round(statistics.median(lat), 1),
                "p95": round(lat[min(len(lat) - 1, int(len(lat) * 0.95))], 1), "max": round(lat[-1], 1)}
        oks = [c["ok"] for c in self.checks.values()]
        result = "FAIL" if False in oks else ("INCONCLUSIVE" if None in oks or not oks else "PASS")
        summary = {
            "run_id": self.run_id, "scenario": self.scenario, "result": result,
            "profile": self.inv.profile, "topology_note": self.inv.topology_note,
            "checks": self.checks, "metrics": self.metrics,
            "marks_ms_from_ref": {k: ms(ref, v) for k, v in self.marks.items()} if ref else {},
            "audits": {k: {kk: vv for kk, vv in v.items() if kk != "per_node"} for k, v in self.audits.items()},
            "timeline": self.timeline(ref),
            "zab_log_lines": zab_lines,
        }
        self.rec.save_json("summary.json", summary)
        self.rec.save_json("ops.json", ops)
        self.rec.event("RESULT", result=result, run_dir=self.rec.run_dir)
        self.rec.close()
        return result

    def emergency_cleanup(self) -> None:
        for w in self.writers:
            w._stop_new.set()
            w._halt.set()
        for sid in sorted(self.down):
            try:
                self.restart(sid)
            except BackendError as e:
                print(f"!! could not restart zk{sid}: {e}")


# ======================================================================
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


SCENARIOS = {"e0": e0, "e1": e1, "e2": e2, "e3": e3}
