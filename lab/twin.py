"""Disposable partial lab twin. Only built-in synthetic service roles are executable."""
import concurrent.futures
import hashlib
import json
import math
import os
from pathlib import Path
import secrets
import statistics
import subprocess
import sys
import time
import urllib.request

GRAPH = {"gateway": "payment", "payment": "mock", "auth": "mock", "mock": None}


def main(req):
    fidelity = req.get("fidelity", "L2")
    if fidelity not in ("L2", "L3"):
        raise ValueError("Unsupported fidelity")
    scope = set(req.get("scope") or ["gateway"])
    if not scope <= GRAPH.keys() or not scope:
        raise ValueError("Unknown service")
    if fidelity == "L2":
        scope = {"gateway"}
    for role in list(scope):
        while GRAPH[role]:
            role = GRAPH[role]
            scope.add(role)
    target = req.get("targetRole", "payment")
    if target not in scope:
        raise ValueError("Target outside selected scope")
    mode = {"connection_exhaustion": "pool", "regression": "errors", "network_latency": "delay"}.get(req["fault"])
    if mode is None:
        return {"status": "inconclusive", "reason": "No component injector for fault", "similarity": None}
    token = secrets.token_hex(24)
    children, addresses = [], {}

    def fetch(url, body=None):
        headers = {"Content-Type": "application/json", "X-Lab-Token": token}
        data = json.dumps(body).encode() if body is not None else None
        with urllib.request.urlopen(urllib.request.Request(url, data=data, headers=headers), timeout=4) as r:
            return r.read()

    def free_port():
        import socket
        with socket.socket() as s:
            s.bind(("127.0.0.1", 0))
            return s.getsockname()[1]

    try:
        pending = set(scope)
        while pending:
            ready = sorted(r for r in pending if GRAPH[r] is None or GRAPH[r] in addresses)
            if not ready:
                raise ValueError("Invalid graph")
            for role in ready:
                p = free_port()
                addresses[role] = f"http://127.0.0.1:{p}"
                env = dict(os.environ, HOST="127.0.0.1", PORT=str(p), ROLE=role, LAB_TOKEN=token,
                           DATABASE_URL="", DEPENDENCY=addresses.get(GRAPH[role], ""))
                process = subprocess.Popen([sys.executable, str(Path(__file__).with_name("service.py"))],
                                           env=env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
                children.append(process)
                for _ in range(50):
                    try:
                        fetch(addresses[role] + "/health")
                        break
                    except OSError:
                        if process.poll() is not None:
                            raise ValueError("Service failed to start")
                        time.sleep(.1)
                else:
                    raise ValueError("Service startup timeout")
                pending.remove(role)

        entry = "gateway" if "gateway" in scope else sorted(scope)[0]
        def request(_):
            start = time.monotonic()
            try:
                fetch(addresses[entry] + "/work")
                ok = True
            except OSError:
                ok = False
            return time.monotonic() - start, ok

        def run():
            with concurrent.futures.ThreadPoolExecutor(max_workers=8) as pool:
                return list(pool.map(request, range(16)))

        control = run()
        fetch(addresses[target] + "/fault", {"type": mode, "seconds": 30})
        treatment = run()
        fetch(addresses[target] + "/fault", {"type": "none", "seconds": 1})
        def summarize(rows):
            return {"latency": statistics.mean(x[0] for x in rows), "errors": statistics.mean(not x[1] for x in rows)}
        a, b = summarize(control), summarize(treatment)
        effect = {k: b[k] - a[k] for k in a}
        observed = req.get("observedEffect") or {}
        keys = [k for k in observed if k in effect]
        similarity = None
        if keys:
            error = math.sqrt(statistics.mean(((effect[k] - float(observed[k])) / max(abs(float(observed[k])), .1)) ** 2 for k in keys))
            similarity = 1 / (1 + error)
        return {"status": "compared" if similarity is not None else "inconclusive", "fidelity": fidelity,
                "scope": sorted(scope), "targetRole": target, "control": control, "treatment": treatment,
                "effect": effect, "similarity": similarity,
                "serviceHash": hashlib.sha256(Path(__file__).with_name("service.py").read_bytes()).hexdigest(),
                "limitations": ["Synthetic local service versions and mock dependencies only"]}
    finally:
        for process in reversed(children):
            if process.poll() is None:
                process.terminate()
        for process in children:
            try:
                process.wait(timeout=3)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait()


if __name__ == "__main__":
    try:
        print(json.dumps(main(json.load(sys.stdin)), allow_nan=False))
    except (ValueError, KeyError, TypeError, OSError) as exc:
        print(json.dumps({"error": str(exc)}))
        sys.exit(1)
