# Operations and guarantees

## Queue state and recovery

| State | Meaning | Next action |
| --- | --- | --- |
| `queued` | Ready or waiting until a retry is due | Worker claims a lease |
| `running` | One worker holds a lease and may begin a provider call | Commit, reschedule, or recover expired lease |
| `succeeded` | Result and settlement committed together | Retrieve with `result JOB_ID` |
| `dead` | Attempt limit, definite failure, or operator reconciliation ended the cycle | Review the DLQ and redrive if eligible |
| `uncertain` | An external attempt may have executed or incurred a charge | Reconcile before taking further action |

SQLite WAL is the durable job store and event log. Ledger updates, job transitions and events share a transaction. The submission key is unique per database, and the stored prompt and privacy class must match on repeat submission. The default privacy class is `local-only`. A worker fences writes with an expiring lease and a fresh token, and persists a dispatch marker before making a call. A reclaimed local job can run inference again. The queue will accept a result only for the current lease. An expired external lease after the dispatch marker goes to reconciliation, including the conservative case where the process exited before the request actually left the machine.

The queue allows three attempts per cycle and one manual redrive of an eligible dead letter. Retry backoff starts at one second and doubles. The worker honors `Retry-After` up to five minutes and moves a job to the DLQ if the provider requests a longer wait. External attempts are automatically retried only for HTTP 429 under the provider contract. Redrive preserves the original request, route and ID, and reacquires external budget atomically. A successful job has exactly one committed result and one settlement in the ledger. The provider may still have accepted a request before the worker lost its response.

SQLite is intended for a local filesystem and workers on one host. Lease recovery occurs during worker polls. Choose a lease comfortably larger than the provider timeout. HTTP timeouts apply to socket operations, so a slow stream or process stall can outlive the lease. Recovery remains conservative for external calls in this case.

## Provider contract

- **Local endpoint.** Configure `PIPELINE_LOCAL_URL` and `PIPELINE_LOCAL_MODEL`. HTTP proxies and redirects are disabled. The loopback constraint prevents a directly configured remote endpoint. Run a trusted local Ollama model and enforce egress policy on the model host where required. A loopback service that forwards traffic can still export data.
- **External endpoint.** Configure `PIPELINE_EXTERNAL_URL` as a trusted HTTPS Chat Completions URL and set `PIPELINE_EXTERNAL_MODEL`. The wire contract is JSON with `model`, `messages`, `stream: false`, `max_tokens: 128` and a `choices[0].message.content` response. Each call has the correlation header `X-Request-ID: JOB_ID.CYCLE.ATTEMPT`. This header does not imply provider deduplication. Only connect a provider that guarantees HTTP 429 rejected execution and does not bill it. Other external HTTP errors, timeouts and malformed responses have uncertain outcomes.
- **Accounting.** Each external job reserves the fixed configured price in integer units. Success moves the entire hold to spent. Safe failure releases it, while an unknown outcome retains it for reconciliation. The real endpoint's pricing and token semantics are outside this ledger. If units represent money, configure the price as a conservative per-request bound including input, output, and provider fees, or use provider quotas if a bound cannot be established. Local inference and infrastructure costs are outside this ledger.
- **Worker profile.** The first worker binds its mode and provider URLs and models to the database. Use separate databases for simulated and real inference. Keep provider billing identity consistent when rotating credentials.
- **Data handling.** The CLI accepts prompts on stdin to keep them out of shell arguments. The SQLite database stores prompts and results in plaintext; use a restricted directory and host encryption as needed. Logs and metadata exports omit prompts, completions, keys, and remote error bodies. Use a trusted operator account and a fresh database for synthetic artifacts.

## Reconcile an external unknown

1. Pause workers using this database and confirm the process that owned the lease has stopped. Prevent any outstanding worker from starting or finishing an external request during reconciliation.
2. Inspect `status JOB_ID` for the attempt and cycle. Match `JOB_ID.CYCLE.ATTEMPT` against provider logs or billing records. If there is no authoritative answer, leave the job in `uncertain` with its hold in place.
3. For a confirmed charge or execution, run `resolve JOB_ID billed`. This conservatively settles the reservation at its full value and disables redrive. For confirmed absence of execution and charge, run `resolve JOB_ID not-billed` to release the hold.
4. If a dead job is eligible and the underlying failure is resolved, run `redrive JOB_ID` and restart the workers. Check the events and ledger in `status JOB_ID`.

All commands above are subcommands of `python3 -m pipeline --db PATH`.
