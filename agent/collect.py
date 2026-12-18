"""Read-only Kubernetes discovery and optional Prometheus polling."""
import argparse
import hashlib
import json
import subprocess
import time
import urllib.parse
import urllib.request
import uuid
from datetime import datetime, timezone
from pathlib import Path


def call(url, token=None, body=None):
    headers = {"Content-Type": "application/json"}
    if token:
        headers["Authorization"] = "Bearer " + token
    data = json.dumps(body).encode() if body is not None else None
    with urllib.request.urlopen(urllib.request.Request(url, data=data, headers=headers), timeout=15) as r:
        return json.load(r)


def discover(context, namespace):
    cmd = ["kubectl", "--context", context, "--namespace", namespace, "get",
           "deployments,statefulsets,pods,services", "-o", "json"]
    result = json.loads(subprocess.run(cmd, check=True, capture_output=True, text=True, timeout=30).stdout)
    items = result["items"]
    now = datetime.now(timezone.utc).isoformat()
    nodes, edges, by_uid = [], [], {}
    for item in items:
        m = item["metadata"]
        ident = context + "/" + namespace + "/" + m["uid"]
        by_uid[m["uid"]] = ident
        nodes.append({"id": ident, "kind": item["kind"], "namespace": namespace, "validFrom": now, "name": m["name"]})
    for item in items:
        m, spec = item["metadata"], item.get("spec", {})
        ident = by_uid[m["uid"]]
        for owner in m.get("ownerReferences", []):
            if owner["uid"] in by_uid:
                edges.append({"from": by_uid[owner["uid"]], "to": ident, "kind": "ROUTES_TO", "source": "kubernetes-owner"})
        if item["kind"] == "Pod" and spec.get("nodeName"):
            node = context + "/node/" + spec["nodeName"]
            if not any(n["id"] == node for n in nodes):
                nodes.append({"id": node, "kind": "Node", "namespace": None, "validFrom": now})
            edges.append({"from": ident, "to": node, "kind": "RUNS_ON", "source": "kubernetes"})
        if item["kind"] == "Service":
            selector = spec.get("selector", {})
            for pod in items:
                labels = pod["metadata"].get("labels", {})
                if selector and pod["kind"] == "Pod" and all(labels.get(k) == v for k, v in selector.items()):
                    edges.append({"from": ident, "to": by_uid[pod["metadata"]["uid"]],
                                  "kind": "ROUTES_TO", "source": "kubernetes-selector"})
    return {"nodes": nodes, "edges": edges, "revision": 0}


def trace_edges(context, namespace, topo):
    services = {n["name"]: n["id"] for n in topo["nodes"] if n["kind"] == "Service"}
    spans = {}
    pods = [n for n in topo["nodes"] if n["kind"] == "Pod"]
    # Resolve pod names by UID from the API, since resource IDs deliberately exclude names.
    for pod in pods:
        result = subprocess.run(["kubectl", "--context", context, "-n", namespace, "logs",
            pod["name"], "--since=5m", "--tail=500"], capture_output=True, text=True, timeout=30)
        if result.returncode:
            continue
        for line in result.stdout.splitlines():
            try:
                span = json.loads(line)
                if all(k in span for k in ("traceId", "spanId", "service")):
                    spans[(span["traceId"], span["spanId"])] = span
            except (ValueError, TypeError):
                continue
    edges = set()
    for (trace_id, _), span in spans.items():
        parent = spans.get((trace_id, span.get("parentSpanId")))
        if parent and parent.get("service") in services and span["service"] in services:
            a, b = services[parent["service"]], services[span["service"]]
            if a != b:
                edges.add((a, b))
    return [{"from": a, "to": b, "kind": "CALLS", "source": "lab-trace"} for a, b in sorted(edges)]


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--context", required=True)
    parser.add_argument("--namespace", required=True)
    parser.add_argument("--token-file", required=True)
    parser.add_argument("--api", default="http://127.0.0.1:5080")
    parser.add_argument("--metrics-config", help="JSON with prometheus URL and queries")
    parser.add_argument("--lab-traces", action="store_true", help="Read synthetic JSON spans from pod logs")
    parser.add_argument("--interval", type=int, default=15)
    parser.add_argument("--once", action="store_true")
    args = parser.parse_args()
    token = Path(args.token_file).read_text().strip()
    previous = None
    while True:
        topo = discover(args.context, args.namespace)
        if args.lab_traces:
            topo["edges"].extend(trace_edges(args.context, args.namespace, topo))
        stable = json.dumps({"nodes": sorted((n["id"], n["kind"]) for n in topo["nodes"]),
                             "edges": sorted((e["from"], e["to"], e["kind"]) for e in topo["edges"])})
        digest = hashlib.sha256(stable.encode()).hexdigest()
        if digest != previous:
            call(args.api + "/topology", token, topo)
            previous = digest
        if args.metrics_config:
            config = json.loads(Path(args.metrics_config).read_text())
            for q in config["queries"]:
                url = config["prometheus"].rstrip("/") + "/api/v1/query?" + urllib.parse.urlencode({"query": q["query"]})
                result = call(url)
                for sample in result["data"]["result"]:
                    stamp, value = sample["value"]
                    value = float(value)
                    if not __import__("math").isfinite(value):
                        continue
                    node = q["node"].format(**sample["metric"])
                    if q.get("resourceKind"):
                        matches = [n["id"] for n in topo["nodes"] if n["kind"] == q["resourceKind"] and n.get("name") == node]
                        if len(matches) != 1:
                            continue
                        node = matches[0]
                    ident = str(uuid.uuid5(uuid.NAMESPACE_URL, f"{args.context}/{node}/{q['metric']}/{stamp}"))
                    call(args.api + "/observations", token, {"id": ident, "cluster": args.context,
                         "node": node, "metric": q["metric"], "value": value, "unit": q["unit"],
                         "time": datetime.fromtimestamp(float(stamp), timezone.utc).isoformat()})
        if args.once:
            break
        time.sleep(max(5, args.interval))


if __name__ == "__main__":
    main()
