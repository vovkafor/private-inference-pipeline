"""Run synthetic scenarios, including hard process exits, in a fresh database."""
from pathlib import Path
import subprocess
import sys
import tempfile
import time
from typing import Any, Dict

from .__main__ import print_json
from .store import Store


def demo(path: Path) -> Dict[str, Any]:
    store = Store(path)
    store.initialize(15, 5)
    started = time.perf_counter()

    def worker(job: str, *flags: str, expected: int = 0) -> None:
        process = subprocess.run(
            [sys.executable, "-m", "pipeline", "--db", str(path), "worker",
             "--once", "--job", job, "--simulate", "--lease", "0.6", *flags],
            check=False, capture_output=True, timeout=10,
        )
        if process.returncode != expected:
            raise RuntimeError(f"worker exited {process.returncode}: {process.stderr.decode()}")

    def require(condition: bool, message: str) -> None:
        if not condition:
            raise RuntimeError(message)

    def job(job_id: str) -> Any:
        return store.report(job_id)["jobs"][0]  # type: ignore[index]

    prompt = "SYNTHETIC_PRIVATE_MARKER"
    before = store.submit("before-commit", "local-only", prompt)
    after = store.submit("after-commit", "local-only", prompt)
    rate = store.submit("429", "external-ok", "Synthetic rate limit scenario")
    dead = store.submit("dlq", "external-ok", "Synthetic dead-letter scenario")
    timeout = store.submit("timeout", "external-ok", "Synthetic uncertain charge")
    fallback = store.submit("fallback", "external-ok", "Synthetic budget fallback")
    require(store.submit("429", "external-ok", "Synthetic rate limit scenario") == rate,
            "duplicate submission created a new job")

    worker(before, "--crash-at", "before_commit", expected=75)
    worker(after, "--crash-at", "after_commit", expected=75)
    worker(rate, "--fault", "429-once")
    worker(dead, "--fault", "429-always")
    worker(timeout, "--fault", "timeout")
    worker(fallback)
    require(job(timeout)["state"] == "uncertain", "timeout did not enter reconciliation")
    require(job(timeout)["hold"] == 5, "timeout released its reservation")
    require(job(fallback)["reason"] == "budget_fallback", "budget fallback did not trigger")
    require(job(after)["state"] == "succeeded", "post-commit exit lost the result")

    time.sleep(1.05)
    worker(before)
    worker(after)
    worker(rate, "--fault", "429-once")
    worker(dead, "--fault", "429-always")
    time.sleep(2.05)
    worker(dead, "--fault", "429-always")
    require(job(dead)["state"] == "dead" and job(dead)["attempt"] == 3,
            "retry exhaustion did not enter the DLQ")
    require(job(before)["state"] == "succeeded" and job(before)["attempt"] == 2,
            "pre-commit exit did not recover")
    require(job(after)["attempt"] == 1, "post-commit exit reran the job")
    require(job(rate)["attempt"] == 2 and job(rate)["state"] == "succeeded",
            "429 did not recover")
    store.redrive(dead)
    worker(dead)
    require(job(dead)["cycle"] == 1 and job(dead)["state"] == "succeeded", "redrive failed")
    report = store.report()
    require(report["budget"] == {"cap": 15, "price": 5, "reserved": 5, "spent": 10},
            "budget invariant failed")
    return {
        "mode": "synthetic",
        "elapsed_seconds": round(time.perf_counter() - started, 3),
        "budget": report["budget"],
        "scenarios": {
            "local_crash_before_commit": job(before),
            "local_crash_after_commit": job(after),
            "http_429_then_success": job(rate),
            "retry_exhaustion_then_redrive": job(dead),
            "external_timeout": job(timeout),
            "budget_fallback": job(fallback),
        },
        "events": report["events"],
    }


if __name__ == "__main__":
    with tempfile.TemporaryDirectory(prefix="private-inference-demo-") as directory:
        print_json(demo(Path(directory) / "demo.db"))
