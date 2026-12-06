"""AdminServer collector: polls /commands/zabstate and /commands/leader on every node in parallel.

Layers are kept separate: UNREACHABLE (no HTTP answer), NOT_SERVING (HTTP answered but the command
returned an error), OK (valid fields). An unreachable node is never reported as being in election.
"""
from __future__ import annotations

import json
import threading
import time
import urllib.request
from concurrent.futures import ThreadPoolExecutor

from .common import Inventory, Node, Recorder, mono


def _get_json(url: str, timeout: float) -> dict:
    with urllib.request.urlopen(url, timeout=timeout) as r:
        return json.loads(r.read().decode())


class Collector:
    def __init__(self, inv: Inventory, rec: Recorder):
        self.inv = inv
        self.rec = rec
        self.interval = inv.s("poll_interval_s")
        self.http_timeout = inv.s("http_timeout_s")
        self.latest: dict[int, dict] = {}
        self._lock = threading.Lock()
        self._stop = threading.Event()
        self._pool = ThreadPoolExecutor(max_workers=len(inv.nodes) * 2)
        self._thread = threading.Thread(target=self._run, name="collector", daemon=True)

    def probe(self, node: Node) -> dict:
        t_req = mono()
        out: dict = {"sid": node.sid, "t_req_ns": t_req}
        try:
            z = _get_json(node.admin + "/commands/zabstate", self.http_timeout)
        except Exception as e:  # noqa: BLE001
            out.update(state="UNREACHABLE", err=type(e).__name__)
        else:
            if z.get("error"):
                out.update(state="NOT_SERVING", err=z.get("error"), zabstate=(z.get("zabstate") or "").lower() or None)
            elif z.get("myid") is None:
                # answered, but no peer state (e.g. while LOOKING); do not invent a phase
                out.update(state="NOT_SERVING", err="zabstate fields empty", zabstate=None)
            else:
                out.update(state="OK", myid=z.get("myid"), is_leader=z.get("is_leader"),
                           zabstate=(z.get("zabstate") or "").lower() or None, last_zxid=z.get("last_zxid"),
                           zab_epoch=z.get("zab_epoch"), voting=z.get("voting"))
                if out["myid"] != node.sid:
                    out.update(state="BAD_IDENTITY", err=f"myid {out['myid']} != sid {node.sid}")
            try:
                ld = _get_json(node.admin + "/commands/leader", self.http_timeout)
                if ld.get("error"):
                    out["leader_err"] = ld["error"]
                else:
                    out["leader_id"] = ld.get("leader_id")
            except Exception as e:  # noqa: BLE001
                out["leader_err"] = type(e).__name__
        out["t_ns"] = mono()   # completion time of this probe
        return out

    def query_now(self, record: bool = True) -> dict[int, dict]:
        results = list(self._pool.map(self.probe, self.inv.nodes))
        snap = {r["sid"]: r for r in results}
        with self._lock:
            self.latest.update(snap)
        if record:
            for r in results:
                self.rec.write("admin", **r)
        return snap

    def _run(self) -> None:
        while not self._stop.is_set():
            t = time.monotonic()
            try:
                self.query_now()
            except Exception as e:  # noqa: BLE001
                self.rec.event("COLLECTOR_ERROR", error=repr(e))
            self._stop.wait(max(0.0, self.interval - (time.monotonic() - t)))

    def start(self) -> None:
        self._thread.start()

    def stop(self) -> None:
        self._stop.set()
        self._thread.join(5)
        self._pool.shutdown(wait=False)

    def snapshot(self) -> dict[int, dict]:
        with self._lock:
            return {k: dict(v) for k, v in self.latest.items()}

    def wait_until(self, pred, timeout: float, after_ns: int | None = None, poll: float = 0.05,
                   sids=None):
        """Wait until pred(snapshot) is true on observations of `sids` (default: all) completed after
        `after_ns`. Returns (t_ns of the newest of those observations, snapshot) or (None, last snapshot)."""
        deadline = time.monotonic() + timeout
        snap = self.snapshot()
        while time.monotonic() < deadline:
            snap = self.snapshot()
            obs = [snap[s] for s in (sids or snap) if s in snap]
            fresh = bool(obs) and (after_ns is None or all(o["t_ns"] > after_ns for o in obs))
            if fresh and pred(snap):
                return max(o["t_ns"] for o in obs), snap
            time.sleep(poll)
        return None, snap


# ---------- predicates ----------
def leaders(snap: dict[int, dict], sids) -> list[int]:
    return [s for s in sids if snap.get(s, {}).get("state") == "OK" and snap[s].get("is_leader")]


def healthy(snap: dict[int, dict], sids) -> bool:
    """All listed nodes serving, in broadcast, exactly one leader that everyone agrees on."""
    obs = [snap.get(s, {}) for s in sids]
    if any(o.get("state") != "OK" or o.get("zabstate") != "broadcast" for o in obs):
        return False
    ls = leaders(snap, sids)
    return len(ls) == 1 and all(o.get("leader_id") == ls[0] for o in obs)


def role_line(snap: dict[int, dict]) -> str:
    parts = []
    for sid in sorted(snap):
        o = snap[sid]
        if o.get("state") == "OK":
            role = "LEADER" if o.get("is_leader") else "follower"
            parts.append(f"zk{sid}={role}/{o.get('zabstate')}/zxid={o.get('last_zxid')}")
        else:
            parts.append(f"zk{sid}={o.get('state')}")
    return "  ".join(parts)
