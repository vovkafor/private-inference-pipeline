"""Measure synthetic queue throughput and completion latency on a fresh database."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from math import ceil
from pathlib import Path
import platform
from statistics import median
from tempfile import TemporaryDirectory
from time import perf_counter
from typing import Any, Dict

from .__main__ import print_json
from .providers import Simulator
from .store import Store
from .worker import run_one


def bench(path: Path, count: int, workers: int) -> Dict[str, Any]:
    cap = (count // 2) * 5
    store = Store(path)
    store.initialize(cap, 5)
    sim = Simulator()
    started = perf_counter()
    for i in range(count):
        store.submit(f"sample-{i}", "external-ok", "Synthetic benchmark input")
    submitted = perf_counter()

    def drain() -> None:
        while run_one(store, sim, sim, 30):
            pass

    with ThreadPoolExecutor(workers) as pool:
        futures = [pool.submit(drain) for _ in range(workers)]
        for future in futures:
            future.result()
    finished = perf_counter()
    report: Any = store.report()
    jobs = report["jobs"]
    if len(jobs) != count or any(j["state"] != "succeeded" for j in jobs):
        raise RuntimeError("benchmark did not complete every job")
    if report["budget"]["spent"] != cap or report["budget"]["reserved"] != 0:
        raise RuntimeError("benchmark ledger did not balance")
    latency = sorted((j["finished"] - j["created"]) * 1000 for j in jobs)
    return {
        "mode": "synthetic providers, SQLite WAL with full synchronous writes",
        "host": platform.platform(),
        "python": platform.python_version(),
        "jobs": count,
        "workers": workers,
        "submit_seconds": round(submitted - started, 4),
        "drain_seconds": round(finished - submitted, 4),
        "drain_jobs_per_second": round(count / (finished - submitted), 1),
        "submit_to_commit_p50_ms": round(median(latency), 2),
        "submit_to_commit_p95_ms": round(latency[ceil(0.95 * count) - 1], 2),
        "budget": report["budget"],
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--jobs", type=int, default=200)
    parser.add_argument("--workers", type=int, default=4)
    args = parser.parse_args()
    if not 1 <= args.jobs <= 20_000 or not 1 <= args.workers <= 16:
        parser.error("requires 1–20000 jobs and 1–16 workers")
    with TemporaryDirectory(prefix="private-inference-bench-") as directory:
        print_json(bench(Path(directory) / "bench.db", args.jobs, args.workers))
