"""Local, deterministic research worker. One JSON request on stdin, one response on stdout."""
import hashlib
import json
import math
import os
from pathlib import Path
import random
import statistics
import sys
import tempfile


def atomic(path, value):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, name = tempfile.mkstemp(dir=path.parent)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            json.dump(value, f, sort_keys=True, indent=2, allow_nan=False)
        os.replace(name, path)
    finally:
        if os.path.exists(name):
            os.unlink(name)


def simulate(req):
    fault = req["fault"]
    if fault not in ("connection_exhaustion", "cpu_saturation", "network_latency", "queue_backlog"):
        return {"status": "inconclusive", "reason": "No L1 model for fault"}
    seed = int(req.get("seed", 42))
    intensity = float(req.get("intensity", 0.8))
    if not 0 <= intensity <= 1:
        raise ValueError("intensity must be in [0,1]")
    rng = random.Random(seed)
    noise = [rng.uniform(-0.02, 0.02) for _ in range(60)]

    def run(level):
        rows = []
        backlog = 0.0
        for i, jitter in enumerate(noise):
            load = 0.55 + 0.08 * math.sin(i / 8) + jitter
            pool = min(1.0, load + (level * 0.65 if fault == "connection_exhaustion" else 0))
            cpu = min(1.0, load + (level * 0.65 if fault == "cpu_saturation" else 0))
            network = 1 + (level * 4 if fault == "network_latency" else 0)
            backlog = max(0, backlog + load - 0.7 + (level * 0.5 if fault == "queue_backlog" else 0))
            latency = network * (1 + 4 * max(0, pool - 0.8) + 3 * max(0, cpu - 0.8)) + backlog / 10
            rows.append({"pool_usage": pool, "cpu": cpu, "latency": latency, "queue": backlog})
        return rows

    control, treatment = run(0), run(intensity)
    effect = {k: statistics.mean(b[k] - a[k] for a, b in zip(control, treatment)) for k in control[0]}
    observed = req.get("observedEffect")
    similarity = None
    if observed:
        keys = [k for k in observed if k in effect]
        if keys:
            error = math.sqrt(statistics.mean(((effect[k] - float(observed[k])) / max(abs(float(observed[k])), 0.1)) ** 2 for k in keys))
            similarity = 1 / (1 + error)
    return {"status": "compared" if similarity is not None else "inconclusive",
            "fidelity": "L1", "seed": seed, "fault": fault, "control": control,
            "treatment": treatment, "effect": effect, "similarity": similarity,
            "limitations": ["Synthetic mathematical model; no application code or production data"]}


def split(group):
    bucket = int(hashlib.sha256(str(group).encode()).hexdigest()[:8], 16) % 10
    return "train" if bucket < 6 else "validation" if bucket < 8 else "test"


def predict(model, features):
    keys = model["features"]
    if any(k not in features for k in keys):
        return None
    return min(model["centroids"], key=lambda label: sum(
        ((float(features[k]) - model["centroids"][label][k]) / model["scale"][k]) ** 2 for k in keys))


def train(req):
    rows = req["rows"]
    keys = sorted(req["features"])
    if not keys or not rows or any(not r.get("group") or not r.get("label") for r in rows):
        raise ValueError("Rows require group, label and features")
    groups = {part: [r for r in rows if split(r["group"]) == part] for part in ("train", "validation", "test")}
    if any(not v for v in groups.values()):
        raise ValueError("Insufficient independent groups for all splits")
    training = groups["train"]
    labels = sorted({r["label"] for r in training})
    values = {k: [float(r["features"][k]) for r in training] for k in keys}
    scale = {k: max(statistics.pstdev(v), 1e-6) for k, v in values.items()}
    centroids = {label: {k: statistics.mean(float(r["features"][k]) for r in training if r["label"] == label)
                         for k in keys} for label in labels}
    digest = hashlib.sha256(json.dumps(rows, sort_keys=True).encode()).hexdigest()
    model = {"type": "nearest_centroid", "features": keys, "scale": scale,
             "centroids": centroids, "datasetHash": digest, "featureVersion": "1",
             "groupHashes": sorted({hashlib.sha256(str(r["group"]).encode()).hexdigest() for r in rows})}
    metrics = {}
    for part in ("validation", "test"):
        correct = sum(predict(model, r["features"]) == r["label"] for r in groups[part])
        metrics[part] = {"accuracy": correct / len(groups[part]), "count": len(groups[part])}
    model["metrics"] = metrics
    model["status"] = "candidate"
    model["artifactHash"] = hashlib.sha256(json.dumps(model, sort_keys=True).encode()).hexdigest()
    atomic(req["path"], model)
    return {"status": "candidate", "metrics": metrics, "artifactHash": model["artifactHash"]}


def forecast(req):
    values = [float(v) for v in req["history"]]
    if not values:
        return {"status": "unknown"}
    n = min(len(values), max(1, int(req.get("window", 12))))
    recent = values[-n:]
    center = statistics.median(recent)
    deviation = statistics.median(abs(v - center) for v in recent)
    return {"status": "estimated", "estimate": center, "upper": center + 3 * deviation,
            "method": "rolling_median_mad", "calibrated": False}


def batch(req):
    path = Path(req["checkpoint"])
    identity = {"fault": req["fault"], "repetitions": int(req["repetitions"])}
    if not 1 <= identity["repetitions"] <= 100:
        raise ValueError("Invalid repetition count")
    state = json.loads(path.read_text(encoding="utf-8")) if path.exists() else {"identity": identity, "effects": []}
    if state["identity"] != identity:
        raise ValueError("Checkpoint belongs to another job")
    while len(state["effects"]) < identity["repetitions"]:
        if Path(req["stop"]).exists():
            return {"status": "suspended", "completed": len(state["effects"])}
        result = simulate({"fault": identity["fault"], "seed": len(state["effects"])})
        state["effects"].append(result["effect"])
        atomic(path, state)
    return {"status": "completed", "completed": len(state["effects"])}


def generate(req):
    count = int(req.get("count", 100))
    if not 10 <= count <= 1000:
        raise ValueError("count must be in [10,1000]")
    rows = []
    for seed in range(int(req.get("seed", 0)), int(req.get("seed", 0)) + count):
        for fault in ("connection_exhaustion", "cpu_saturation", "network_latency", "queue_backlog"):
            result = simulate({"fault": fault, "seed": seed, "intensity": 0.5 + (seed % 5) / 10})
            rows.append({"group": f"scenario-{seed}", "label": fault, "features": result["effect"],
                         "source": "synthetic"})
    atomic(req["path"], rows)
    return {"count": len(rows), "path": req["path"]}


def registry(req):
    directory = Path(req["directory"])
    directory.mkdir(parents=True, exist_ok=True)
    index = directory / "registry.json"
    state = json.loads(index.read_text(encoding="utf-8")) if index.exists() else {"active": None, "history": [], "candidates": {}}
    action = req["command"]
    if action == "register":
        model = json.loads(Path(req["path"]).read_text(encoding="utf-8"))
        digest = model.pop("artifactHash")
        if hashlib.sha256(json.dumps(model, sort_keys=True).encode()).hexdigest() != digest:
            raise ValueError("Artifact hash mismatch")
        model["artifactHash"] = digest
        atomic(directory / (digest + ".json"), model)
        state["candidates"][digest] = {"status": "candidate", "shadow": None}
    elif action == "shadow":
        digest = req["id"]
        if digest not in state["candidates"]:
            raise ValueError("Unknown candidate")
        model = json.loads((directory / (digest + ".json")).read_text(encoding="utf-8"))
        rows = req["rows"]
        known = set(model["groupHashes"])
        if not rows or any(hashlib.sha256(str(r["group"]).encode()).hexdigest() in known for r in rows):
            raise ValueError("Shadow requires independent groups")
        accuracy = sum(predict(model, r["features"]) == r["label"] for r in rows) / len(rows)
        state["candidates"][digest]["shadow"] = {"accuracy": accuracy, "count": len(rows)}
        state["candidates"][digest]["status"] = "shadow"
    elif action == "promote":
        digest = req["id"]
        candidate = state["candidates"].get(digest, {})
        shadow = candidate.get("shadow") or {}
        if req.get("approved") is not True or shadow.get("count", 0) < 10 or shadow.get("accuracy", 0) < 0.8:
            raise ValueError("Approval and independent shadow gate required")
        if state["active"]:
            state["history"].append(state["active"])
            state["candidates"][state["active"]]["status"] = "retired"
        state["active"] = digest
        candidate["status"] = "active"
    elif action == "rollback":
        if req.get("approved") is not True or not state["history"]:
            raise ValueError("Approval and previous model required")
        state["candidates"][state["active"]]["status"] = "rolled_back"
        state["active"] = state["history"].pop()
        state["candidates"][state["active"]]["status"] = "active"
    atomic(index, state)
    return state


def predict_active(req):
    directory = Path(req["directory"])
    state = json.loads((directory / "registry.json").read_text(encoding="utf-8"))
    digest = state["active"]
    if not digest or len(digest) != 64 or any(c not in "0123456789abcdef" for c in digest):
        raise ValueError("No active model")
    model = json.loads((directory / (digest + ".json")).read_text(encoding="utf-8"))
    recorded = model.pop("artifactHash")
    if recorded != digest or hashlib.sha256(json.dumps(model, sort_keys=True).encode()).hexdigest() != digest:
        raise ValueError("Active model hash mismatch")
    return {"label": predict(model, req["features"]), "model": digest}


def main(req):
    command = req["command"]
    if command == "simulate":
        return simulate(req)
    if command == "train":
        return train(req)
    if command == "predict":
        model = json.loads(Path(req["path"]).read_text(encoding="utf-8"))
        return {"label": predict(model, req["features"])}
    if command == "forecast":
        return forecast(req)
    if command == "batch":
        return batch(req)
    if command == "generate":
        return generate(req)
    if command in ("register", "shadow", "promote", "rollback"):
        return registry(req)
    if command == "predict_active":
        return predict_active(req)
    raise ValueError("Unknown command")


if __name__ == "__main__":
    try:
        print(json.dumps(main(json.load(sys.stdin)), allow_nan=False))
    except (ValueError, KeyError, TypeError, OSError) as exc:
        print(json.dumps({"error": str(exc)}))
        sys.exit(1)
