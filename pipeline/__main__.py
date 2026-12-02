import argparse
from hashlib import sha256
import json
import os
from pathlib import Path
import sqlite3
import sys
import time
from typing import Any, List, Optional, Sequence

from .providers import ChatHTTP, Provider, Simulator
from .store import MAX_LEASE, MAX_PROMPT_BYTES, Claim, Store
from .worker import run_one


def parser() -> argparse.ArgumentParser:
    app = argparse.ArgumentParser(description="Durable, budget-aware LLM inference queue.")
    app.add_argument("--db", type=Path, default=Path("queue.db"))
    commands = app.add_subparsers(dest="command", required=True)

    init = commands.add_parser("init", help="create a queue with an immutable budget")
    init.add_argument("--budget", type=int, default=0)
    init.add_argument("--price", type=int, default=5)

    submit = commands.add_parser("submit", help="submit a UTF-8 prompt from stdin")
    submit.add_argument("--key", required=True)
    submit.add_argument("--privacy", choices=("local-only", "external-ok"), default="local-only")

    work = commands.add_parser("worker", help="process one job or poll continuously")
    work.add_argument("--once", action="store_true")
    work.add_argument("--job", help="target one job with --once")
    work.add_argument("--simulate", action="store_true")
    work.add_argument("--fault", choices=("none", "429-once", "429-always", "timeout"), default="none")
    work.add_argument("--crash-at", choices=("after_claim", "after_dispatch", "before_commit", "after_commit"))
    work.add_argument("--timeout", type=float)
    work.add_argument("--lease", type=float)

    for name in ("status", "result", "redrive", "resolve"):
        command = commands.add_parser(name)
        command.add_argument("job")
        if name == "resolve":
            command.add_argument("billing", choices=("billed", "not-billed"))
    commands.add_parser("report", help="export job and event metadata as JSON")
    commands.add_parser("dlq", help="list dead and uncertain jobs")
    return app


def print_json(value: Any) -> None:
    print(json.dumps(value, indent=2, ensure_ascii=False))


def worker(args: argparse.Namespace, store: Store) -> None:
    if args.job and not args.once:
        raise ValueError("--job requires --once")
    if not args.simulate and (args.crash_at or args.fault != "none"):
        raise ValueError("fault injection requires --simulate")
    timeout = args.timeout if args.timeout is not None else (0.1 if args.simulate else 30.0)
    lease = args.lease if args.lease is not None else (1.0 if args.simulate else 90.0)
    if not 0 < timeout < lease <= MAX_LEASE:
        raise ValueError("require 0 < timeout < lease <= 600 seconds")
    profile: List[Optional[str]]
    local: Provider
    external: Optional[Provider]
    if args.simulate:
        local = external = Simulator(args.fault)
        profile = ["simulator"]
    else:
        local_url = os.environ.get("PIPELINE_LOCAL_URL", "http://127.0.0.1:11434/api/chat")
        local_model = os.environ.get("PIPELINE_LOCAL_MODEL", "qwen2.5:1.5b")
        url = os.environ.get("PIPELINE_EXTERNAL_URL")
        external_model = os.environ.get("PIPELINE_EXTERNAL_MODEL", "")
        local = ChatHTTP(local_url, local_model, timeout, False)
        external = (ChatHTTP(url, external_model, timeout, True,
                             os.environ.get("PIPELINE_EXTERNAL_KEY")) if url else None)
        profile = ["http", local_url, local_model, url, external_model]
    store.bind_worker(sha256(json.dumps(profile).encode()).hexdigest(), external is not None)

    def checkpoint(name: str, _claim: Claim) -> None:
        if args.crash_at == name:
            os._exit(75)

    while True:
        worked = run_one(store, local, external, lease, args.job,
                         checkpoint if args.crash_at else None)
        if args.once:
            return
        if not worked:
            time.sleep(0.2)


def main(argv: Optional[Sequence[str]] = None) -> int:
    args = parser().parse_args(argv)
    store = Store(args.db)
    try:
        if args.command == "init":
            store.initialize(args.budget, args.price)
        elif args.command == "submit":
            raw = sys.stdin.buffer.read(MAX_PROMPT_BYTES + 1)
            if len(raw) > MAX_PROMPT_BYTES:
                raise ValueError("prompt exceeds 16384 UTF-8 bytes")
            print(store.submit(args.key, args.privacy, raw.decode("utf-8")))
        elif args.command == "worker":
            worker(args, store)
        elif args.command == "status":
            print_json(store.report(args.job))
        elif args.command == "report":
            print_json(store.report())
        elif args.command == "result":
            print(store.result(args.job))
        elif args.command == "dlq":
            print_json(store.dead_letters())
        elif args.command == "redrive":
            store.redrive(args.job)
        elif args.command == "resolve":
            store.resolve(args.job, args.billing == "billed")
    except UnicodeError:
        print("error: prompt must be UTF-8", file=sys.stderr)
        return 2
    except ValueError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 2
    except (OSError, sqlite3.Error):
        print("error: queue storage unavailable or invalid", file=sys.stderr)
        return 2
    except KeyboardInterrupt:
        return 130
    return 0


if __name__ == "__main__":
    sys.exit(main())
