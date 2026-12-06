"""Shared experiment machinery: preflight, writers, fault injection, E4 rejoin, audit, results."""
from __future__ import annotations

import datetime as _dt
import importlib.metadata
import os
import platform
import re
import statistics
import time
import uuid

from ..audit import run_audit
from ..backend import BackendError, DockerBackend
from ..collector import Collector, healthy, leaders, role_line
from ..common import Inventory, Recorder, mono, ms, utc
from ..workload import Writer, make_client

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
