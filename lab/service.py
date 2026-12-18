"""Synthetic, bounded lab service. Run only inside the isolated lab."""
import json
import os
import random
import threading
import time
import urllib.request
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

ROLE = os.getenv("ROLE", "payment")
DEPENDENCY = os.getenv("DEPENDENCY", "")
DATABASE = os.getenv("DATABASE_URL", "")
SECRET = os.getenv("LAB_TOKEN", "")
lock = threading.Lock()
fault = {"type": "none", "until": 0}
counts = {"requests": 0, "errors": 0, "latency": 0.0, "active": 0}
slots = threading.BoundedSemaphore(16)


class Handler(BaseHTTPRequestHandler):
    def log_message(self, *_):
        pass

    def reply(self, status, value, content="application/json"):
        data = (json.dumps(value) if content == "application/json" else value).encode()
        self.send_response(status)
        self.send_header("Content-Type", content)
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_POST(self):
        if self.path != "/fault" or not SECRET or self.headers.get("X-Lab-Token") != SECRET:
            return self.reply(403, {"error": "forbidden"})
        try:
            size = int(self.headers.get("Content-Length", 0))
            if not 0 < size <= 1024:
                raise ValueError()
            body = json.loads(self.rfile.read(size))
            kind = body["type"]
            duration = int(body.get("seconds", 30))
            if kind not in ("none", "delay", "errors", "pool") or not 1 <= duration <= 120:
                raise ValueError()
            with lock:
                fault.update(type=kind, until=time.time() + duration)
            self.reply(200, {"type": kind, "seconds": duration})
        except (ValueError, KeyError, TypeError):
            self.reply(400, {"error": "invalid fault"})

    def do_GET(self):
        if self.path == "/health":
            return self.reply(200, {"status": "ok", "role": ROLE})
        if self.path == "/metrics":
            with lock:
                c = dict(counts)
            return self.reply(200, "\n".join(f"lab_{k}{{service=\"{ROLE}\"}} {v}" for k, v in c.items()) + "\n", "text/plain")
        if self.path != "/work":
            return self.reply(404, {"error": "not found"})
        start = time.monotonic()
        trace = self.headers.get("traceparent", "").split("-")
        trace_id = trace[1] if len(trace) == 4 and len(trace[1]) == 32 else uuid.uuid4().hex
        span = uuid.uuid4().hex[:16]
        status = 200
        with lock:
            mode = fault["type"] if time.time() < fault["until"] else "none"
            counts["active"] += 1
        try:
            if mode == "errors":
                raise RuntimeError("synthetic error")
            if mode == "delay":
                time.sleep(0.25)
            if not slots.acquire(timeout=0.3):
                raise RuntimeError("pool exhausted")
            try:
                if mode == "pool":
                    time.sleep(0.3)
                if DATABASE:
                    import psycopg
                    with psycopg.connect(DATABASE, connect_timeout=2) as conn:
                        conn.execute("SELECT 1").fetchone()
                if DEPENDENCY:
                    req = urllib.request.Request(DEPENDENCY + "/work", headers={
                        "traceparent": f"00-{trace_id}-{span}-01"})
                    with urllib.request.urlopen(req, timeout=2) as response:
                        response.read()
            finally:
                slots.release()
        except Exception:
            status = 503
        elapsed = time.monotonic() - start
        with lock:
            counts["active"] -= 1
            counts["requests"] += 1
            counts["errors"] += int(status != 200)
            counts["latency"] += elapsed
        print(json.dumps({"service": ROLE, "traceId": trace_id, "spanId": span,
                          "parentSpanId": trace[2] if len(trace) == 4 else None,
                          "durationSeconds": elapsed, "status": status}), flush=True)
        self.reply(status, {"traceId": trace_id, "status": status})


ThreadingHTTPServer((os.getenv("HOST", "127.0.0.1"), int(os.getenv("PORT", "8080"))), Handler).serve_forever()
