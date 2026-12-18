"""Run a bounded component experiment using disposable loopback-only processes."""
import argparse
import concurrent.futures
import json
import os
from pathlib import Path
import secrets
import socket
import subprocess
import sys
import time
import urllib.error
import urllib.request


def port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def fetch(url, body=None, token=None):
    headers = {"Content-Type": "application/json"}
    if token:
        headers["X-Lab-Token"] = token
    data = json.dumps(body).encode() if body is not None else None
    with urllib.request.urlopen(urllib.request.Request(url, data=data, headers=headers), timeout=4) as r:
        return r.read()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--fault", choices=["delay", "errors", "pool"], default="delay")
    parser.add_argument("--output", default=str(Path(__file__).resolve().parents[1] / ".local" / "lab-result.json"))
    args = parser.parse_args()
    token = secrets.token_hex(24)
    children = []
    addresses = {}
    try:
        for role, dependency in [("mock", None), ("payment", "mock"), ("gateway", "payment")]:
            p = port()
            addresses[role] = f"http://127.0.0.1:{p}"
            env = dict(os.environ, HOST="127.0.0.1", PORT=str(p), ROLE=role, LAB_TOKEN=token,
                       DEPENDENCY=addresses.get(dependency, ""), DATABASE_URL="")
            proc = subprocess.Popen([sys.executable, str(Path(__file__).with_name("service.py"))],
                                    env=env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            children.append(proc)
            for attempt in range(50):
                try:
                    fetch(addresses[role] + "/health")
                    break
                except OSError:
                    if proc.poll() is not None:
                        raise RuntimeError(role + " exited")
                    time.sleep(0.1)
            else:
                raise RuntimeError(role + " did not start")

        def request(_):
            start = time.monotonic()
            try:
                fetch(addresses["gateway"] + "/work")
                ok = True
            except OSError:
                ok = False
            return {"seconds": time.monotonic() - start, "ok": ok}

        def run():
            with concurrent.futures.ThreadPoolExecutor(max_workers=8) as pool:
                return list(pool.map(request, range(16)))

        control = run()
        fetch(addresses["payment"] + "/fault", {"type": args.fault, "seconds": 30}, token)
        treatment = run()
        fetch(addresses["payment"] + "/fault", {"type": "none", "seconds": 1}, token)
        result = {"fidelity": "L2-local-processes", "fault": args.fault, "control": control,
                  "treatment": treatment, "limitations": ["Mock dependency; no Kubernetes or production traffic"]}
        output = Path(args.output)
        output.parent.mkdir(parents=True, exist_ok=True)
        output.write_text(json.dumps(result, indent=2), encoding="utf-8")
        print(output)
    finally:
        for p in reversed(children):
            if p.poll() is None:
                p.terminate()
        for p in children:
            try:
                p.wait(timeout=3)
            except subprocess.TimeoutExpired:
                p.kill()
                p.wait()


if __name__ == "__main__":
    main()
