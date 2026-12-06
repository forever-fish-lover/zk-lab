"""Clock, run recorder and inventory loading."""
from __future__ import annotations

import datetime as _dt
import json
import os
import threading
import time
from dataclasses import dataclass, field


def mono() -> int:
    """Controller monotonic clock in ns. All durations are computed from this.
    perf_counter_ns is monotonic and high-resolution; on Windows time.monotonic_ns ticks every ~15.6 ms."""
    return time.perf_counter_ns()


def utc() -> str:
    return _dt.datetime.now(_dt.timezone.utc).isoformat(timespec="milliseconds")


def ms(a: int | None, b: int | None) -> float | None:
    """Duration b - a in milliseconds (None if either is missing)."""
    if a is None or b is None:
        return None
    return round((b - a) / 1e6, 1)


class Recorder:
    """Append-only JSONL streams under one run directory (history, admin, events, ...)."""

    def __init__(self, run_dir: str):
        self.run_dir = run_dir
        os.makedirs(run_dir, exist_ok=True)
        self._lock = threading.Lock()
        self._files: dict[str, object] = {}
        self.t0 = mono()

    def write(self, stream: str, **rec) -> dict:
        rec.setdefault("t_ns", mono())
        rec.setdefault("utc", utc())
        line = json.dumps(rec, ensure_ascii=False, default=str)
        with self._lock:
            f = self._files.get(stream)
            if f is None:
                f = open(os.path.join(self.run_dir, f"{stream}.jsonl"), "a", encoding="utf-8")
                self._files[stream] = f
            f.write(line + "\n")
            f.flush()
        return rec

    def event(self, name: str, quiet: bool = False, **kw) -> dict:
        rec = self.write("events", event=name, **kw)
        if not quiet:
            rel = (rec["t_ns"] - self.t0) / 1e9
            extra = " ".join(f"{k}={v}" for k, v in kw.items())
            print(f"[{rel:8.3f}s] {name} {extra}".rstrip(), flush=True)
        return rec

    def save_json(self, name: str, obj) -> str:
        path = os.path.join(self.run_dir, name)
        with open(path, "w", encoding="utf-8") as f:
            json.dump(obj, f, ensure_ascii=False, indent=2, default=str)
        return path

    def read_stream(self, stream: str) -> list[dict]:
        path = os.path.join(self.run_dir, f"{stream}.jsonl")
        if not os.path.exists(path):
            return []
        with self._lock, open(path, encoding="utf-8") as f:
            return [json.loads(line) for line in f if line.strip()]

    def close(self) -> None:
        with self._lock:
            for f in self._files.values():
                f.close()
            self._files.clear()


@dataclass(frozen=True)
class Node:
    sid: int
    container: str
    client: str   # host:port of the client port
    admin: str    # base URL of the AdminServer


@dataclass
class Inventory:
    profile: str
    backend: str
    nodes: list[Node]
    settings: dict
    topology_note: str = ""
    raw: dict = field(default_factory=dict)

    def node(self, sid: int) -> Node:
        for n in self.nodes:
            if n.sid == sid:
                return n
        raise KeyError(f"sid {sid} not in inventory")

    @property
    def sids(self) -> list[int]:
        return [n.sid for n in self.nodes]

    def hosts(self, sids: list[int] | None = None) -> str:
        chosen = self.nodes if sids is None else [self.node(s) for s in sids]
        return ",".join(n.client for n in chosen)

    def s(self, key: str):
        return self.settings[key]


def load_inventory(path: str) -> Inventory:
    with open(path, encoding="utf-8") as f:
        raw = json.load(f)
    nodes = [Node(**n) for n in raw["nodes"]]
    sids = [n.sid for n in nodes]
    if len(set(sids)) != len(sids):
        raise ValueError("duplicate sid in inventory")
    if len(nodes) % 2 == 0:
        raise ValueError("use an odd number of voting servers")
    return Inventory(
        profile=raw["profile"],
        backend=raw["backend"],
        nodes=nodes,
        settings=raw["settings"],
        topology_note=raw.get("topology_note", ""),
        raw=raw,
    )
