# Private Inference Pipeline

**English** · [Українська](README.uk.md) · [Русский](README.ru.md)

**Keep private prompts local, control external spending, and recover unfinished inference jobs.**

[**Interactive demo →**](https://vovkafor.github.io/routine-studio/showcase/?project=private-inference-pipeline&lang=en) · [Video walkthrough](https://github.com/vovkafor/private-inference-pipeline/releases/download/v1.0.0/demo.mp4) · [Run locally](#run-locally)

## Why I built it

I wanted to see what happens after an AI request leaves the happy path. If a worker dies or a provider times out, the queue still needs to respect privacy and account for what may have been charged. I built the project around those failures so I could reproduce them and inspect each recovery decision.

| **200 jobs** | **1,181.5 jobs/s** | **441.02 ms** |
| --- | --- | --- |
| Simulated workload | Drain throughput | Submit-to-commit p95 |

[![Animated trace showing crash recovery, retries, and budget reconciliation](docs/demo.gif)](https://vovkafor.github.io/routine-studio/showcase/?project=private-inference-pipeline&lang=en)

[Measurement evidence](docs/benchmark.json)

## Results at a glance

![Submit-to-commit latency](docs/portfolio-evidence.en.svg)

## What to look for

Watch a worker exit before saving its result. The next worker resumes the local job. Then follow a simulated external **429**, a delayed retry, and a timeout whose cost remains reserved until reconciliation.

## How it works

Job + privacy policy → reserve budget and choose route → leased worker → persist the result, retry or reconcile.

```mermaid
flowchart LR
    A["Submit with idempotency key"] --> Q["SQLite transaction: job + route + budget"]
    Q --> W["Worker with a fenced lease"]
    W -->|"Local only or budget fallback"| L["Loopback Ollama"]
    W -->|"External allowed and budget held"| E["HTTPS chat provider"]
    W -->|"Safe retry (429)"| Q
    W -->|"Retries exhausted"| D["Dead letters"]
    W -->|"External outcome unknown"| U["Reconcile before redrive"]
    L --> R["Commit one result"]
    E --> R
```

## Where it helps

Use it as a reference for background AI requests that need predictable routing and a visible record of retries, charges, and uncertain outcomes.

## What I verified

The recorded run drained **200 simulated jobs at 1,181.5 jobs/s**. This measures SQLite queue and ledger throughput with simulated providers. It excludes model latency and live billing.

[Release and trace](https://github.com/vovkafor/private-inference-pipeline/releases/tag/v1.0.0) · [Queue benchmark](docs/benchmark.json)

## Project walkthrough

[Video walkthrough](https://github.com/vovkafor/private-inference-pipeline/releases/download/v1.0.0/demo.mp4) · [Interactive demo](https://vovkafor.github.io/routine-studio/showcase/?project=private-inference-pipeline&lang=en)

## Run locally

Python 3.9+. The demo creates an isolated SQLite database and runs with no external calls. The operational guide covers running a real queue with Ollama, trusted external providers, budget reconciliation and dead-letter redrive.

```sh
python3 -m pipeline.demo > demo-report.json
python3 -m json.tool demo-report.json
```

## Reproduce the checks

```sh
python3 -m unittest discover -s tests -v
python3 -m pipeline.bench --jobs 200 --workers 4
```

## How to interpret the results

SQLite fences workers with leases and stores one committed result per job. An uncertain external call keeps its reservation until reconciliation. The system cannot guarantee that an external provider never charged or executed a timed-out request.

[Technical guide](docs/operations.md)
