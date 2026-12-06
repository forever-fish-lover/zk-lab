"""Final audit: per-node fenced reads and the safety invariants.

For every node to verify, a verifier client pinned to that ONE endpoint first creates a persistent
barrier node (a real quorum write = freshness fence), then, in the same session, reads every op
under ops_root with its payload hash and czxid.

  A = ops with an explicit API_OK reply          O = ops seen as RECONCILED_PRESENT
  D_i = ops read on node i after its fence
  must: A - D_i = {}           (no acknowledged write lost)
  must: payload(A) unchanged   must: (A u O) - D_i = {} and czxid baseline unchanged
  all nodes verified: D_1 = D_2 = D_3 (same payload and czxid)
  per writer: czxid strictly increasing in logical_seq order
"""
from __future__ import annotations

import uuid

from .common import Inventory, Node, Recorder
from .workload import LogicalOp, Writer, make_client, sha256


def audit_node(node: Node, ops_root: str, audit_id: str, rec: Recorder, session_timeout_s: float = 10) -> dict:
    c = make_client(node.client, session_timeout_s)   # pinned: only this server's endpoint
    out: dict = {"sid": node.sid, "endpoint": node.client}
    try:
        c.start(timeout=15)
        session = c.client_id
        barrier = f"/zklab/barriers/{audit_id}-s{node.sid}"
        c.create(barrier, b"", makepath=True)            # quorum write: the fence
        ops: dict[str, dict] = {}
        for child in sorted(c.get_children(ops_root)):
            data, stat = c.get(f"{ops_root}/{child}")
            ops[child] = {"sha": sha256(data), "czxid": stat.czxid}
        if c.client_id != session:
            raise RuntimeError("session changed during audit; fence no longer valid")
        out.update(ok=True, session_id=hex(session[0]), barrier=barrier, ops=ops)
    except Exception as e:  # noqa: BLE001
        out.update(ok=False, error=repr(e))
    finally:
        try:
            c.stop()
            c.close()
        except Exception:  # noqa: BLE001
            pass
    rec.event("AUDIT_NODE", sid=node.sid, ok=out.get("ok"), n_ops=len(out.get("ops", {})),
              error=out.get("error"))
    return out


def run_audit(inv: Inventory, sids: list[int], ops_root: str, writers: list[Writer],
              rec: Recorder, label: str) -> dict:
    audit_id = f"{label}-{uuid.uuid4().hex[:8]}"
    results = [audit_node(inv.node(s), ops_root, audit_id, rec, inv.s("session_timeout_s")) for s in sids]
    verdict = evaluate(results, writers, expect_all=(sorted(sids) == sorted(inv.sids)))
    verdict["audit_id"] = audit_id
    verdict["label"] = label
    verdict["nodes"] = {r["sid"]: {k: v for k, v in r.items() if k != "ops"} for r in results}
    rec.save_json(f"audit-{label}.json", {"verdict": verdict, "datasets": {r["sid"]: r.get("ops") for r in results}})
    rec.event("AUDIT", label=label, result=verdict["result"], reasons="; ".join(verdict["reasons"]) or "-")
    return verdict


def evaluate(results: list[dict], writers: list[Writer], expect_all: bool) -> dict:
    ops: dict[str, LogicalOp] = {}
    for w in writers:
        for o in w.snapshot():
            ops[o.id] = o
    A = {i: o for i, o in ops.items() if o.status == "API_OK"}
    O = {i: o for i, o in ops.items() if o.status == "RECONCILED_PRESENT"}
    AO = {**A, **O}
    unresolved = [i for i, o in ops.items() if o.status in ("UNKNOWN", "NOT_SENT", "PENDING")]
    conflicts = [i for i, o in ops.items() if o.status in ("CONFLICT", "DEFINITE_REJECT")]

    fails: list[str] = []
    inconclusive: list[str] = []
    per_node: dict[int, dict] = {}

    for r in results:
        if not r.get("ok"):
            inconclusive.append(f"zk{r['sid']}: audit could not complete its fence ({r.get('error')})")
            continue
        D = r["ops"]
        ack_missing = sorted(i for i in A if i not in D)
        ack_payload_mismatch = sorted(i for i in A if i in D and D[i]["sha"] != A[i].sha)
        confirmed_missing = sorted(i for i in AO if i not in D)
        czxid_changed = sorted(i for i, o in AO.items() if i in D and o.czxid is not None and D[i]["czxid"] != o.czxid)
        foreign = sorted(i for i in D if i not in ops)
        foreign_mismatch = sorted(i for i in D if i in ops and D[i]["sha"] != ops[i].sha)
        order_violations = []
        for w in writers:
            seq = [(o.seq, D[o.id]["czxid"]) for o in w.snapshot() if o.id in D]
            seq.sort()
            order_violations += [f"{w.writer_id}:{a[0]}->{b[0]}" for a, b in zip(seq, seq[1:]) if b[1] <= a[1]]
        unknown_present = sorted(i for i in unresolved if i in D)
        per_node[r["sid"]] = {
            "n_ops": len(D), "ack_missing": ack_missing, "ack_payload_mismatch": ack_payload_mismatch,
            "confirmed_missing": confirmed_missing, "czxid_changed": czxid_changed,
            "foreign_ops": foreign, "payload_mismatch_any": foreign_mismatch,
            "czxid_order_violations": order_violations,
            "unknown_present": unknown_present,
            "unknown_absent": sorted(set(unresolved) - set(unknown_present)),
        }
        for k in ("ack_missing", "ack_payload_mismatch", "confirmed_missing", "czxid_changed",
                  "foreign_ops", "payload_mismatch_any", "czxid_order_violations"):
            if per_node[r["sid"]][k]:
                fails.append(f"zk{r['sid']} {k}={per_node[r['sid']][k][:5]}")

    if conflicts:
        fails.append(f"ops in CONFLICT/DEFINITE_REJECT: {conflicts[:5]}")

    # Are late creates still possible? Only for an unresolved op whose writer may still have a request
    # in flight on a server: its session was neither closed while connected nor never established.
    unclean = {w.writer_id for w in writers if not w.close_info.get("no_server_inflight")}
    late_possible = any(ops[i].writer in unclean for i in unresolved)
    absent_everywhere = [i for i in unresolved
                         if ops[i].writer not in unclean and all(i not in r.get("ops", {}) for r in results if r.get("ok"))]

    identical = None
    ok_results = [r for r in results if r.get("ok")]
    if len(ok_results) >= 2:
        first = ok_results[0]["ops"]
        identical = all(r["ops"] == first for r in ok_results[1:])
        if not identical:
            msg = "datasets differ between nodes"
            (inconclusive if late_possible else fails).append(msg)
    if expect_all and late_possible:
        inconclusive.append(f"unresolved ops {unresolved[:5]} with sessions not closed cleanly ({sorted(unclean)}): "
                            "full convergence cannot be asserted")

    result = "FAIL" if fails else ("INCONCLUSIVE" if inconclusive else "PASS")
    return {
        "result": result,
        "reasons": fails + inconclusive,
        "counts": {"A_acked": len(A), "O_reconciled": len(O), "unresolved": len(unresolved),
                   "late_acks": sum(1 for o in A.values() if o.ack_late),
                   # unresolved, no request can still be in flight, and absent on every fenced node
                   "confirmed_absent_at_audit": len(absent_everywhere),
                   "total_logical_ops": len(ops)},
        "datasets_identical": identical,
        "per_node": per_node,
    }
