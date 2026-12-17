"""Flask control panel: live cluster view, run E0-E3 in the background, manual kill/start.

Run:  uv run python -m src.webui   ->  http://127.0.0.1:5000
Only one experiment runs at a time; manual kill/start is refused while one is running,
so the UI can never interfere with a measurement.
"""
from __future__ import annotations

import ast
import json
import os
import tempfile
import threading
import time
from collections import deque
from concurrent.futures import ThreadPoolExecutor

from flask import Flask, jsonify, redirect, render_template, request, url_for

from ..backend import BackendError, DockerBackend
from ..collector import Collector, healthy, leaders
from ..common import Recorder, load_inventory
from ..runner import run_trial

SCENARIOS_UI = {
    "e0": {"title": "E0 正常基線", "what": "3/3 健康，每秒 5 筆寫入 10 秒，稽核三台資料", "secs": 15},
    "e1": {"title": "E1 殺 Follower", "what": "SIGKILL 一台 Follower，持續寫入，再讓它重新加入", "secs": 20},
    "e2": {"title": "E2 殺 Leader", "what": "先查出現任 Leader，寫入中 SIGKILL，量測恢復並稽核", "secs": 20},
    "e3": {"title": "E3 失去多數派", "what": "連殺兩台，只剩一台 15 秒，確認沒有寫入成功後恢復", "secs": 50},
}
TIMELINE_LEN = 90          # seconds of role history kept by the server
KEY_METRICS = [
    ("failover", "signal_to_role_seen_ms", "kill → 看到新 Leader (ms)"),
    ("failover", "signal_to_stable_ok_ms", "kill → 連續 3 筆新寫入 (ms)"),
    ("failover", "new_leader", "新 Leader"),
    ("no_quorum", "probe_invocations", "無多數派期間的寫入嘗試"),
    ("no_quorum", "restore_sent_to_stable_ok_ms", "恢復第二台 → 新寫入 (ms)"),
    ("e4", "rejoin_role", "重新加入的角色"),
    ("e4", "restart_to_broadcast_ms", "重啟 → broadcast (ms)"),
    ("create_latency_ms", "p50", "寫入延遲 p50 (ms)"),
]


def create_app(inventory: str = "configs/docker.json", out: str = "runs") -> Flask:
    app = Flask(__name__)
    app.json.ensure_ascii = False
    inv = load_inventory(inventory)
    backend = DockerBackend()
    probe = Collector(inv, Recorder(tempfile.mkdtemp(prefix="zklab-ui-")))
    pool = ThreadPoolExecutor(max_workers=6)
    lock = threading.Lock()
    run = {"x": None, "scenario": None, "result": None, "thread": None, "started": None, "finished": None}

    def busy() -> bool:
        t = run["thread"]
        return t is not None and t.is_alive()

    def identity(node):
        try:
            return backend.identity(node)
        except BackendError as e:
            return {"running": False, "pid": None, "error": str(e)}

    # ---------- cluster ----------
    # One sampler thread for every browser tab: the role timeline lives on the server,
    # so reloading the page (or opening it mid-experiment) still shows the last 90 s.
    state = {"latest": None, "timeline": deque(maxlen=TIMELINE_LEN)}

    def sampler():
        while True:
            t = time.monotonic()
            try:
                c = sample()
                state["latest"] = c
                state["timeline"].append({n["sid"]: n["role"] for n in c["nodes"]})
            except Exception as e:  # noqa: BLE001  keep sampling whatever happens
                print(f"sampler error: {e!r}")
            time.sleep(max(0.0, 1.0 - (time.monotonic() - t)))

    @app.get("/api/cluster")
    def cluster():
        c = dict(state["latest"] or sample())
        tl = list(state["timeline"])
        c["timeline"] = {str(sid): [row.get(sid) for row in tl] for sid in inv.sids}
        c["busy"] = busy()
        return jsonify(c)

    def sample() -> dict:
        idents = list(pool.map(identity, inv.nodes))
        snap = probe.query_now(record=False)
        nodes = []
        for n, ident in zip(inv.nodes, idents):
            o = snap.get(n.sid, {})
            if not ident.get("running"):
                role = "DOWN"
            elif o.get("state") == "OK":
                role = "LEADER" if o.get("is_leader") else "FOLLOWER"
            else:
                role = o.get("state") or "UNKNOWN"      # NOT_SERVING / UNREACHABLE
            zxid = o.get("last_zxid")
            nodes.append({
                "sid": n.sid, "container": n.container, "client": n.client,
                "running": ident.get("running"), "pid": ident.get("pid"),
                "role": role, "zab": o.get("zabstate"), "zxid": zxid,
                "epoch": o.get("zab_epoch"), "leader_id": o.get("leader_id"), "err": o.get("err"),
            })
        return {"nodes": nodes, "healthy": healthy(snap, inv.sids),
                "leader": (leaders(snap, inv.sids) or [None])[0], "t": time.time()}

    threading.Thread(target=sampler, name="cluster-sampler", daemon=True).start()

    def manual(fn):
        if busy():
            return jsonify(ok=False, error="實驗進行中，暫停手動操作"), 409
        try:
            return jsonify(ok=True, **fn())
        except (BackendError, KeyError, IndexError) as e:
            return jsonify(ok=False, error=str(e)), 400

    @app.post("/api/node/<int:sid>/kill")
    def kill_node(sid: int):
        def go():
            node = inv.node(sid)
            r = backend.kill(node, backend.identity(node))
            return {"sid": sid, "signal_to_dead_ms": round((r["t_dead_confirmed"] - r["t_signal_sent"]) / 1e6)}
        return manual(go)

    @app.post("/api/node/<int:sid>/start")
    def start_node(sid: int):
        return manual(lambda: {"sid": sid, "pid": backend.start(inv.node(sid))["identity"]["pid"]})

    @app.post("/api/kill-leader")
    def kill_leader():
        def go():
            snap = probe.query_now(record=False)      # look up the leader right now, never from an old screen
            sid = leaders(snap, inv.sids)[0]
            node = inv.node(sid)
            r = backend.kill(node, backend.identity(node))
            return {"sid": sid, "signal_to_dead_ms": round((r["t_dead_confirmed"] - r["t_signal_sent"]) / 1e6)}
        return manual(go)

    # ---------- experiments ----------
    @app.post("/api/run/<scenario>")
    def start_run(scenario: str):
        if scenario not in SCENARIOS_UI:
            return jsonify(ok=False, error="unknown scenario"), 404
        with lock:
            if busy():
                return jsonify(ok=False, error="已有實驗在執行"), 409
            run.update(x=None, scenario=scenario, result=None, started=time.time(), finished=None)

            def worker():
                def on_start(x):
                    run["x"] = x
                _x, res = run_trial(inv, scenario, out, on_start)
                run.update(result=res, finished=time.time())

            run["thread"] = threading.Thread(target=worker, name=f"run-{scenario}", daemon=True)
            run["thread"].start()
        return jsonify(ok=True)

    @app.get("/api/run")
    def run_status():
        x = run["x"]
        since = request.args.get("since", default=0, type=int)
        resp = {"scenario": run["scenario"], "running": busy(), "result": run["result"],
                "started": run["started"],     # identifies the run, so viewers notice a new one
                "elapsed": round(time.time() - run["started"], 1) if run["started"] else None,
                "events": [], "next": since, "writers": [], "summary": None}
        if x is None:
            return jsonify(resp)
        resp.update(run_id=x.run_id, run_dir=x.rec.run_dir)
        path = os.path.join(x.rec.run_dir, "events.jsonl")
        if os.path.exists(path):
            with open(path, encoding="utf-8") as f:
                lines = f.read().splitlines()
            for line in lines[since:]:
                try:
                    e = json.loads(line)
                except json.JSONDecodeError:
                    break                      # half-written last line; pick it up next poll
                name = e.pop("event")
                t = round((e.pop("t_ns") - x.rec.t0) / 1e9, 3)
                e.pop("utc", None)
                resp["events"].append({"t": t, "name": name, "detail": e})
                resp["next"] += 1
        for w in list(x.writers):
            ops = w.snapshot()
            resp["writers"].append({
                "id": w.writer_id, "acked": sum(o.status == "API_OK" for o in ops),
                "unknown": sum(o.status in ("UNKNOWN", "NOT_SENT") for o in ops),
                "reconciled": sum(o.status == "RECONCILED_PRESENT" for o in ops),
                "total": len(ops), "connected": w.connected, "closed": bool(w.close_info)})
        summ = os.path.join(x.rec.run_dir, "summary.json")
        if not busy() and os.path.exists(summ):
            with open(summ, encoding="utf-8") as f:
                s = json.load(f)
            metrics = []
            for group, key, label in KEY_METRICS:
                v = (s["metrics"].get(group) or {}).get(key)
                if v is not None:
                    if s["scenario"] == "e1":          # the leader never changes in E1
                        label = label.replace("看到新 Leader", "Leader 仍在").replace("新 Leader", "Leader")
                    metrics.append({"label": label, "value": v})
            checks = {}
            for name, c in s["checks"].items():
                detail = c.get("detail")
                try:                                   # audit checks store their counts as a dict repr
                    d = ast.literal_eval(detail) if isinstance(detail, str) and detail.startswith("{") else None
                except (ValueError, SyntaxError):
                    d = None
                if isinstance(d, dict) and "A_acked" in d:
                    detail = (f"已確認寫入 (ACK) {d['A_acked']} 筆；不明 {d['unresolved']} 筆"
                              f"（稽核時確認不存在 {d['confirmed_absent_at_audit']}）；遲到回覆 {d['late_acks']}")
                checks[name] = {**c, "detail": detail}
            resp["summary"] = {"result": s["result"], "checks": checks, "metrics": metrics,
                               "audits": {k: v.get("counts") for k, v in s["audits"].items()}}
        return jsonify(resp)

    @app.get("/api/history")
    def history():
        rows = []
        if os.path.isdir(out):
            for d in sorted(os.listdir(out), reverse=True)[:12]:
                p = os.path.join(out, d, "summary.json")
                if os.path.exists(p):
                    with open(p, encoding="utf-8") as f:
                        s = json.load(f)
                    fo = s["metrics"].get("failover") or {}
                    rows.append({"run_id": d, "scenario": s["scenario"], "result": s["result"],
                                 "kill_to_leader_ms": fo.get("signal_to_role_seen_ms"),
                                 "kill_to_stable_ms": fo.get("signal_to_stable_ok_ms")})
        return jsonify(rows=rows)

    # ---------- admin login (Cloudflare Access) ----------
    # Both routes sit under /api/run/*, which Cloudflare Access restricts to admins, so reaching
    # them at all means the browser holds an admin session. Neither changes any state.
    @app.get("/api/run/login")
    def admin_login():
        return redirect("/")

    @app.get("/api/run/whoami")
    def whoami():
        # Header is set by Cloudflare Access; absent when opened locally on 127.0.0.1.
        return jsonify(admin=True, email=request.headers.get("Cf-Access-Authenticated-User-Email"))

    # Cache busting: Cloudflare (and browsers) keep static files for hours, so every static URL
    # carries the file's mtime; editing app.js or style.css changes the URL and forces a refetch.
    @app.context_processor
    def static_versioning():
        def asset(name: str) -> str:
            path = os.path.join(app.static_folder, name)
            return url_for("static", filename=name, v=int(os.path.getmtime(path)))
        return {"asset": asset}

    # The page itself must never be cached, or it would keep pointing at old asset versions.
    @app.after_request
    def no_store_html(resp):
        if resp.mimetype == "text/html":
            resp.headers["Cache-Control"] = "no-store"
        return resp

    @app.get("/")
    def index():
        return render_template("index.html", scenarios=SCENARIOS_UI, profile=inv.profile,
                               note=inv.topology_note)

    return app
