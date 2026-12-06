"""Process control for the ZooKeeper servers. DockerBackend: one container per server.

Fault injection is SIGKILL (`docker kill --signal KILL`). The container has restart: "no",
so a killed server stays down until restart() is called explicitly.
"""
from __future__ import annotations

import json
import subprocess
import time

from .common import Node, mono


class BackendError(RuntimeError):
    pass


class DockerBackend:
    def _docker(self, *args: str, timeout: float = 30) -> subprocess.CompletedProcess:
        return subprocess.run(["docker", *args], capture_output=True, text=True, timeout=timeout)

    def identity(self, node: Node) -> dict:
        cp = self._docker("inspect", "-f", "{{json .State}}", node.container)
        if cp.returncode != 0:
            raise BackendError(f"docker inspect {node.container}: {cp.stderr.strip()}")
        st = json.loads(cp.stdout)
        return {"container": node.container, "running": st["Running"], "pid": st["Pid"],
                "started_at": st["StartedAt"], "exit_code": st["ExitCode"]}

    def verify_quorum_peer(self, node: Node) -> str:
        """PID 1 in the container must be the QuorumPeerMain JVM started with zoo.cfg."""
        cp = self._docker("exec", node.container, "cat", "/proc/1/cmdline")
        cmd = cp.stdout.replace("\x00", " ")
        if "QuorumPeerMain" not in cmd or "zoo.cfg" not in cmd:
            raise BackendError(f"{node.container}: PID 1 is not QuorumPeerMain with zoo.cfg: {cmd[:200]}")
        return cmd

    def kill(self, node: Node, expected: dict, confirm_timeout: float = 10) -> dict:
        """SIGKILL the server only if it is still the exact process we identified."""
        cur = self.identity(node)
        if not cur["running"] or cur["pid"] != expected["pid"] or cur["started_at"] != expected["started_at"]:
            raise BackendError(f"refusing to kill {node.container}: identity changed {expected} -> {cur}")
        t_signal_sent = mono()
        cp = self._docker("kill", "--signal", "KILL", node.container)
        t_cmd_done = mono()
        if cp.returncode != 0:
            raise BackendError(f"docker kill {node.container}: {cp.stderr.strip()}")
        deadline = time.monotonic() + confirm_timeout
        while time.monotonic() < deadline:
            st = self.identity(node)
            if not st["running"]:
                return {"t_signal_sent": t_signal_sent, "t_kill_cmd_done": t_cmd_done,
                        "t_dead_confirmed": mono(), "before": cur, "after": st}
            time.sleep(0.05)
        raise BackendError(f"{node.container} still running {confirm_timeout}s after SIGKILL")

    def start(self, node: Node, timeout: float = 30) -> dict:
        """Restart with the same container: same sid, config, dataDir and dataLogDir volumes."""
        t = mono()
        cp = self._docker("start", node.container, timeout=timeout)
        if cp.returncode != 0:
            raise BackendError(f"docker start {node.container}: {cp.stderr.strip()}")
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            st = self.identity(node)
            if st["running"]:
                return {"t_start_sent": t, "t_running": mono(), "identity": st}
            time.sleep(0.1)
        raise BackendError(f"{node.container} did not start")

    def logs_since(self, node: Node, since_utc: str) -> str:
        cp = self._docker("logs", "--since", since_utc, node.container, timeout=60)
        return cp.stdout + cp.stderr

    def describe(self, node: Node) -> dict:
        cp = self._docker("inspect", "-f", "{{.Config.Image}} {{.Image}}", node.container)
        image, image_id = (cp.stdout.strip().split(" ") + [None, None])[:2]
        cfg = self._docker("exec", node.container, "cat", "/conf/zoo.cfg").stdout
        ver = self._docker("exec", node.container, "sh", "-c",
                           "ls /apache-zookeeper-*-bin/lib/zookeeper-3*.jar 2>/dev/null | head -1; java -version 2>&1 | head -1").stdout
        return {"image": image, "image_id": image_id, "zoo_cfg": cfg, "versions": ver.strip()}
