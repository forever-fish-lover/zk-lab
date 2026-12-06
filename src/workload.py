"""Client workload: immutable create-only records with an explicit per-op state machine.

Logical op  = one fixed path + fixed payload bytes (e.g. main-000017).
Attempt     = one create_async() call for that op. Retries reuse the same path/bytes.

Attempt outcomes (history.jsonl, type=OUTCOME):
  API_OK              explicit create success reply (czxid saved)
  UNKNOWN             ConnectionLoss / wait timeout / session loss: may or may not commit
  NOT_SENT            failed inside the client before anything was sent (CLOSED / EXPIRED)
  RECONCILED_PRESENT  NodeExists and stored bytes are identical
  CONFLICT            NodeExists but stored bytes differ  -> experiment FAIL
  DEFINITE_REJECT     any other definite server error      -> harness/env bug
A late reply to an attempt that already timed out is recorded as type=LATE_RESULT.
"""
from __future__ import annotations

import hashlib
import json
import threading
import time
from dataclasses import dataclass, field

from kazoo.client import KazooClient, KazooState
from kazoo.exceptions import (
    ConnectionClosedError,
    ConnectionLoss,
    KazooException,
    NodeExistsError,
    OperationTimeoutError,
    SessionExpiredError,
)

from .common import Recorder, mono

UNKNOWN_EXC = (ConnectionLoss, SessionExpiredError, ConnectionClosedError, OperationTimeoutError)
RESOLVED = ("API_OK", "RECONCILED_PRESENT", "CONFLICT", "DEFINITE_REJECT")


def sha256(b: bytes) -> str:
    return hashlib.sha256(b).hexdigest()


def make_client(hosts: str, session_timeout_s: float) -> KazooClient:
    return KazooClient(
        hosts=hosts,
        timeout=session_timeout_s,          # requested session timeout
        read_only=False,
        connection_retry={"max_tries": -1, "delay": 0.1, "backoff": 1.5, "max_delay": 1.0},
        command_retry=None,                 # no hidden command retries: every retry is ours and logged
    )


@dataclass
class LogicalOp:
    id: str
    writer: str
    seq: int
    path: str
    payload: bytes
    sha: str
    first_invoke_ns: int | None = None
    status: str = "PENDING"         # PENDING | UNKNOWN | NOT_SENT | one of RESOLVED
    ack_ns: int | None = None       # time of the explicit API_OK reply
    ack_late: bool = False
    czxid: int | None = None
    attempts: int = 0
    first_attempt_outcome: str | None = None
    retries_exhausted: bool = False

    def summary(self) -> dict:
        d = {k: v for k, v in self.__dict__.items() if k != "payload"}
        return d


@dataclass
class Writer:
    """One client session writing immutable records at a fixed rate, one logical op outstanding."""

    writer_id: str
    hosts: str
    ops_root: str
    run_id: str
    rec: Recorder
    rate: float
    session_timeout_s: float = 10.0
    op_deadline_s: float = 3.0
    drain_deadline_s: float = 30.0
    max_retries: int = 30
    retry_unknown: bool = True      # False: never retry, each op gets exactly one attempt (no-quorum probe)
    ops: dict[str, LogicalOp] = field(default_factory=dict)
    order: list[str] = field(default_factory=list)

    def __post_init__(self):
        self._lock = threading.RLock()
        self._stop_new = threading.Event()
        self._halt = threading.Event()
        self._thread: threading.Thread | None = None
        self.client: KazooClient | None = None
        self.close_info: dict = {}
        self.ever_connected = False
        self._seq = 0

    # ---------- session ----------
    def connect(self, wait: bool = True, timeout: float = 15.0) -> None:
        self.client = make_client(self.hosts, self.session_timeout_s)
        self.client.add_listener(self._on_state)
        self.rec.write("history", type="SESSION_START", writer=self.writer_id, hosts=self.hosts,
                       requested_timeout_s=self.session_timeout_s, wait=wait)
        if wait:
            self.client.start(timeout=timeout)
            self._record_session()
        else:
            self.client.start_async()

    def _record_session(self) -> None:
        c = self.client
        try:
            sid = c.client_id[0] if c and c.client_id else None
            sock = getattr(c._connection, "_socket", None)
            peer = "%s:%s" % sock.getpeername()[:2] if sock else None
        except Exception:  # noqa: BLE001  (socket may already be gone)
            sid, peer = None, None
        self.rec.write("history", type="SESSION_INFO", writer=self.writer_id,
                       session_id=hex(sid) if sid else None,
                       negotiated_timeout_ms=getattr(c, "_session_timeout", None), peer=peer)

    def _on_state(self, state) -> None:
        # Client session state (CONNECTED/SUSPENDED/LOST), not a ZAB phase.
        self.rec.write("history", type="CLIENT_STATE", writer=self.writer_id, state=str(state))
        if state == KazooState.CONNECTED:
            self.ever_connected = True
            threading.Thread(target=self._record_session, daemon=True).start()

    @property
    def connected(self) -> bool:
        return self.client is not None and self.client.state == KazooState.CONNECTED

    # ---------- lifecycle ----------
    def start(self) -> None:
        self._thread = threading.Thread(target=self._run, name=f"writer-{self.writer_id}", daemon=True)
        self._thread.start()

    def stop(self) -> None:
        """Stop generating new logical IDs, drain unresolved ops (bounded), then close the session."""
        self._stop_new.set()
        if self._thread:
            self._thread.join(self.drain_deadline_s + self.op_deadline_s * 2 + 5)
        self._halt.set()
        self.close()

    def close(self) -> None:
        if not self.client:
            return
        state_before = str(self.client.state)
        t = mono()
        err = None
        try:
            # kazoo sends CloseSession if connected; this is NOT proof that in-flight requests were cancelled
            self.client.stop()
            self.client.close()
        except Exception as e:  # noqa: BLE001
            err = repr(e)
        connected = state_before == "CONNECTED" and err is None
        self.close_info = {"state_before_close": state_before, "close_error": err,
                           "closed_while_connected": connected,
                           # never had a server session: queued requests were never sent, nothing can commit later
                           "never_connected": not self.ever_connected,
                           "no_server_inflight": connected or not self.ever_connected}
        self.rec.write("history", type="SESSION_CLOSE", writer=self.writer_id, t_close_ns=t, **self.close_info)

    # ---------- main loop ----------
    def _run(self) -> None:
        interval = 1.0 / self.rate
        next_t = time.monotonic()
        try:
            while not self._stop_new.is_set():
                pending = self._unresolved()
                if pending and self.retry_unknown:
                    self._retry(pending[0])
                    continue
                delay = next_t - time.monotonic()
                if delay > 0 and self._stop_new.wait(delay):
                    break
                next_t = max(next_t + interval, time.monotonic() - interval)
                self._attempt(self._new_op())
            # drain: bounded retries of what is still unresolved, no new IDs
            if self.retry_unknown:
                deadline = time.monotonic() + self.drain_deadline_s
                while time.monotonic() < deadline and not self._halt.is_set():
                    pending = self._unresolved()
                    if not pending:
                        break
                    self._retry(pending[0], deadline=deadline)
        except Exception as e:  # noqa: BLE001
            self.rec.event("WRITER_CRASH", writer=self.writer_id, error=repr(e))

    def _unresolved(self) -> list[LogicalOp]:
        with self._lock:
            return [self.ops[i] for i in self.order
                    if self.ops[i].status in ("UNKNOWN", "NOT_SENT") and not self.ops[i].retries_exhausted]

    def _new_op(self) -> LogicalOp:
        self._seq += 1
        op_id = f"{self.writer_id}-{self._seq:06d}"
        body = {"run_id": self.run_id, "writer_id": self.writer_id, "logical_seq": self._seq,
                "payload_nonce": sha256(f"{self.run_id}/{op_id}".encode())[:32],
                "pad": "x" * 64}
        payload = json.dumps(body, sort_keys=True, separators=(",", ":")).encode()   # fixed bytes
        op = LogicalOp(id=op_id, writer=self.writer_id, seq=self._seq,
                       path=f"{self.ops_root}/{op_id}", payload=payload, sha=sha256(payload))
        with self._lock:
            self.ops[op_id] = op
            self.order.append(op_id)
        return op

    def _retry(self, op: LogicalOp, deadline: float | None = None) -> None:
        if op.attempts > self.max_retries:
            op.retries_exhausted = True
            self.rec.write("history", type="RETRIES_EXHAUSTED", writer=self.writer_id, op=op.id)
            return
        # wait for a usable connection before spending a retry
        while not self.connected and not self._halt.is_set():
            if deadline and time.monotonic() > deadline:
                return
            if self._stop_new.is_set() and deadline is None:
                return
            time.sleep(0.1)
        time.sleep(0.2)
        self._attempt(op, retry=True)

    def _attempt(self, op: LogicalOp, retry: bool = False) -> None:
        c = self.client
        op.attempts += 1
        attempt = f"{op.id}#a{op.attempts}"
        t_inv = mono()
        if op.first_invoke_ns is None:
            op.first_invoke_ns = t_inv
        self.rec.write("history", type="INVOKED", writer=self.writer_id, op=op.id, attempt=attempt,
                       retry=retry, path=op.path, sha=op.sha, client_state=str(c.state), t_ns=t_inv)
        ar = c.create_async(op.path, op.payload, include_data=True)
        if ar.ready() and not ar.successful():
            # short-circuited inside kazoo (CLOSED/EXPIRED/AUTH_FAILED): nothing reached a server
            self._outcome(op, attempt, "NOT_SENT", error=repr(ar.exception))
            return
        try:
            _path, stat = ar.get(timeout=self.op_deadline_s)
        except c.handler.timeout_exception:
            self._outcome(op, attempt, "UNKNOWN", error="wait_timeout")
            ar.rawlink(lambda a, op=op, attempt=attempt: self._late(op, attempt, a))
        except NodeExistsError:
            self._reconcile(op, attempt)
        except UNKNOWN_EXC as e:
            self._outcome(op, attempt, "UNKNOWN", error=repr(e))
        except KazooException as e:
            self._outcome(op, attempt, "DEFINITE_REJECT", error=repr(e))
        else:
            self._outcome(op, attempt, "API_OK", czxid=stat.czxid, mzxid=stat.mzxid)

    def _reconcile(self, op: LogicalOp, attempt: str) -> None:
        try:
            data, stat = self.client.get(op.path)
        except Exception as e:  # noqa: BLE001
            self._outcome(op, attempt, "UNKNOWN", error=f"NodeExists then get failed: {e!r}")
            return
        if sha256(data) == op.sha:
            self._outcome(op, attempt, "RECONCILED_PRESENT", czxid=stat.czxid)
        else:
            self._outcome(op, attempt, "CONFLICT", actual_sha=sha256(data), czxid=stat.czxid)

    def _late(self, op: LogicalOp, attempt: str, ar) -> None:
        t = mono()
        if ar.successful():
            _path, stat = ar.value
            self.rec.write("history", type="LATE_RESULT", writer=self.writer_id, op=op.id, attempt=attempt,
                           result="API_OK", czxid=stat.czxid, t_ns=t)
            with self._lock:
                if op.status != "API_OK":
                    op.status, op.ack_ns, op.ack_late, op.czxid = "API_OK", t, True, stat.czxid
        else:
            self.rec.write("history", type="LATE_RESULT", writer=self.writer_id, op=op.id, attempt=attempt,
                           result="ERROR", error=repr(ar.exception), t_ns=t)

    def _outcome(self, op: LogicalOp, attempt: str, outcome: str, **kw) -> None:
        t = mono()
        self.rec.write("history", type="OUTCOME", writer=self.writer_id, op=op.id, attempt=attempt,
                       outcome=outcome, t_ns=t, **kw)
        with self._lock:
            if op.first_attempt_outcome is None:
                op.first_attempt_outcome = outcome
            if op.status in ("API_OK", "RECONCILED_PRESENT", "CONFLICT"):
                return   # never downgrade a resolved op (a late reply may have resolved it)
            op.status = outcome
            if outcome == "API_OK":
                op.ack_ns, op.czxid = t, kw.get("czxid")
            elif outcome in ("RECONCILED_PRESENT", "CONFLICT"):
                op.czxid = kw.get("czxid")

    # ---------- queries ----------
    def snapshot(self) -> list[LogicalOp]:
        with self._lock:
            return [self.ops[i] for i in self.order]

    def ack_count(self) -> int:
        return sum(1 for o in self.snapshot() if o.status == "API_OK")

    def stable_after(self, t_after: int, n: int = 3) -> tuple[int | None, int | None]:
        """(t_fresh_ok, t_stable_ok) for ops FIRST invoked after t_after:
        first direct API_OK, and the reply time of the n-th of n consecutive API_OKs."""
        fresh = [o for o in self.snapshot() if o.first_invoke_ns and o.first_invoke_ns > t_after]
        oks = [o.ack_ns for o in fresh if o.status == "API_OK" and o.ack_ns]
        t_fresh = min(oks) if oks else None
        run = 0
        for o in fresh:
            if o.status == "API_OK" and not o.ack_late:
                run += 1
                if run >= n:
                    return t_fresh, o.ack_ns
            elif o.status != "PENDING":
                run = 0
        return t_fresh, None
