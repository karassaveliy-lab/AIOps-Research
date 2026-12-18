"""Synthetic RCA comparison. Outputs measured results for this toy environment only."""
import argparse
import json
import math
from pathlib import Path
import random
import statistics
import sys
import time

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "worker"))
from worker import simulate

FAULTS = ("connection_exhaustion", "cpu_saturation", "network_latency", "queue_backlog")
KEYS = ("pool_usage", "cpu", "latency", "queue")


def example(fault, seed):
    rng = random.Random(seed)
    effect = simulate({"fault": fault, "seed": seed, "intensity": rng.uniform(.45, .95)})["effect"]
    return {k: effect[k] + rng.gauss(0, .025) for k in KEYS}


def centers(start, count):
    return {f: {k: statistics.mean(example(f, s)[k] for s in range(start, start + count))
                for k in KEYS} for f in FAULTS}


def distance(a, b):
    return math.sqrt(statistics.mean(((a[k] - b[k]) / max(.1, abs(b[k]))) ** 2 for k in KEYS))


def evaluate(count, seed):
    start = time.perf_counter()
    base = centers(0, 40)
    adapted = centers(0, 80)
    results = {name: [] for name in ("B0", "B1", "A", "B", "C", "D")}
    costs = {name: 0 for name in results}
    for i in range(count):
        case_seed = seed + i
        fault = FAULTS[i % len(FAULTS)]
        observed = example(fault, case_seed)
        rule = {"connection_exhaustion": observed["pool_usage"], "cpu_saturation": observed["cpu"],
                "network_latency": max(0, observed["latency"] - observed["queue"]),
                "queue_backlog": observed["queue"]}
        baseline = sorted(FAULTS, key=lambda f: rule[f], reverse=True)
        ml = sorted(FAULTS, key=lambda f: distance(observed, base[f]))
        for name in results:
            ranking = baseline[:] if name == "B0" else ml[:]
            if name in ("A", "B", "C", "D"):
                if name == "A":
                    selected = random.Random(case_seed).sample(list(FAULTS), 2)
                else:
                    selected = ranking[:2]
                # C/D skip experiments during a synthetic production burst.
                if name in ("C", "D") and i % 5 == 0:
                    selected = []
                model = adapted if name == "D" else base
                ranking.sort(key=lambda f: distance(observed, model[f]) - (0.25 if f in selected else 0))
                costs[name] += len(selected)
            results[name].append(ranking.index(fault) + 1)
    return {"cases": count, "seed": seed, "elapsedSeconds": time.perf_counter() - start,
            "scope": "synthetic mathematical simulator; shared model family",
            "groups": {name: {"top1": sum(r == 1 for r in ranks) / count,
                               "mrr": statistics.mean(1 / r for r in ranks),
                               "experiments": costs[name]} for name, ranks in results.items()}}


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--count", type=int, default=40)
    parser.add_argument("--seed", type=int, default=1000)
    parser.add_argument("--output", default=".local/benchmark.json")
    args = parser.parse_args()
    if not 1 <= args.count <= 1000 or args.seed < 80:
        parser.error("Use count 1..1000 and seed >= 80 for held-out cases")
    path = Path(args.output)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(evaluate(args.count, args.seed), indent=2), encoding="utf-8")
    print(path)
