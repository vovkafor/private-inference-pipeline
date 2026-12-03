# Private Inference Pipeline

**English** · [Українська](README.uk.md) · [Русский](README.ru.md)

**Keep private prompts local, control external spending, and recover unfinished inference jobs.**

[**Watch the 24-second demo →**](https://github.com/vovkafor/private-inference-pipeline/releases/download/v1.0.0/demo.mp4) · [Run locally](#see-it-fail-and-recover) · [Evidence and limits](docs/operations.md)

[![Animated trace showing crash recovery, retries, and budget reconciliation](docs/demo.gif)](https://github.com/vovkafor/private-inference-pipeline/releases/download/v1.0.0/demo.mp4)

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

## See it fail and recover

[Download the 24-second MP4](https://github.com/vovkafor/private-inference-pipeline/releases/download/v1.0.0/demo.mp4) · [Inspect the demo JSON](https://github.com/vovkafor/private-inference-pipeline/releases/download/v1.0.0/demo-report.json)

The animation summarizes the event trace attached to the release. Run the demo yourself with Python 3.9+ and no runtime dependencies:

```sh
python3 -m pipeline.demo > demo-report.json
python3 -m json.tool demo-report.json
```

The demo creates and removes its own database. Real subprocesses exit after inference but before the result commit, and immediately after the result commit. Inference and provider failures are simulated, so the run needs no network, keys, or model.

| Scenario | Observable outcome |
| --- | --- |
| Private request, worker exits before commit | Local job completes on attempt 2 after the lease expires |
| Worker exits after commit | Committed result is available, attempt count remains 1 |
| External 429 followed by success | Retry is delayed, attempt 2 succeeds, ledger settles once |
| Three external 429s | Job enters the DLQ and frees the hold; one manual redrive reacquires budget and succeeds |
| External timeout | Job enters `uncertain`, keeps its five-unit hold and awaits reconciliation |
| External budget already reserved | Eligible request takes the local route |
| Same key and same request | Returns the original job ID |

The final balance is **10 spent + 5 reserved = 15 budget units**. The JSON includes job metadata and timestamped state transitions without prompts or completions.

## Run a queue

```sh
python3 -m pipeline --db queue.db init --budget 10 --price 5
job=$(printf 'Summarize this synthetic maintenance notice.' |
  python3 -m pipeline --db queue.db submit --key notice-001 --privacy local-only)
python3 -m pipeline --db queue.db worker --once --simulate
python3 -m pipeline --db queue.db status "$job"
python3 -m pipeline --db queue.db result "$job"
```

Run `worker` without `--once` to poll continuously. Run more workers against the same database on the same host to process jobs concurrently. Use `report` for a metadata snapshot, `dlq` for exhausted and uncertain jobs, and `redrive JOB_ID` to requeue an eligible dead letter on its original route. For uncertain jobs, follow the [reconciliation runbook](docs/operations.md#reconcile-an-external-unknown) before using `resolve`.

### Local model with Ollama

On a host running Ollama, pull `qwen2.5:1.5b` or set `PIPELINE_LOCAL_MODEL` to a model already installed. Use an inbox with zero external budget:

```sh
ollama pull qwen2.5:1.5b
python3 -m pipeline --db local.db init --budget 0
job=$(printf 'Give two ways to reduce queue latency.' |
  python3 -m pipeline --db local.db submit --key local-001)
python3 -m pipeline --db local.db worker --once
python3 -m pipeline --db local.db result "$job"
```

The adapter calls [Ollama Chat](https://docs.ollama.com/api/chat) at `http://127.0.0.1:11434/api/chat` by default. The configured endpoint must use a loopback IP literal. Use a locally installed model and disable Ollama cloud features when the host must enforce local-only processing. For a remote backend, configure a trusted HTTPS chat endpoint via `PIPELINE_EXTERNAL_URL`, `PIPELINE_EXTERNAL_MODEL` and optionally `PIPELINE_EXTERNAL_KEY`. The [provider contract and privacy limits](docs/operations.md#provider-contract) apply before setting a positive external budget.

### Container

```sh
docker build -t inference-pipeline .
docker run --rm --network none --entrypoint python inference-pipeline -m pipeline.demo
```

For a persistent CLI run, mount a named volume at `/data` on every invocation. For a bind mount, grant the container process (UID 10001) write access. Model-backed operation needs network access to the configured backend. The Ollama adapter requires loopback in the worker's own network namespace.

## Verify and measure

```sh
python3 -m unittest discover -s tests -v
python3 -m pip install -r requirements-dev.txt
python3 -m mypy pipeline tests
python3 -m pipeline.bench --jobs 200 --workers 4
```

The checked-in [benchmark](docs/benchmark.json) processed 200 simulated jobs with four workers on macOS arm64. The drain phase processed **1,181.5 jobs/s**, and submit-to-commit p95 was **441.02 ms** for this run. Submission finishes before workers start, so latency includes waiting for the rest of the batch. These figures measure queue and ledger behavior with synthetic providers. They exclude LLM latency and live billing.

[Operations and guarantees](docs/operations.md) defines the failure model, budget accounting and safe redrive procedure.
