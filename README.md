# Idempotent Background Transaction Processing Service

## Quick Start (Zero-Friction Execution)

.NET 8 SDK is the only prerequisite; persistence is in-memory and the assessment batch is bundled as JSON (with a matching in-memory fixture for tests).

```powershell
dotnet test
dotnet run --project src/TransactionProcessor.Worker
```

The worker emits JSON audit events and a JSON summary. The assessment batch yields `ACC-201 = 85`, `ACC-203 = 500`, one duplicate, one validation failure, and one retry. Account identifiers are masked in audit events (for example `ACC-***201`). Representative output (timestamps omitted):

```text
{"eventName":"OutOfOrderBuffered","transactionId":"TXN-2002","accountId":"ACC-***201","sequence":2,"status":"PENDING_SEQUENCE"}
{"eventName":"TransactionProcessed","transactionId":"TXN-2001","accountId":"ACC-***201","sequence":1,"status":"PROCESSED"}
{"eventName":"TransactionProcessed","transactionId":"TXN-2002","accountId":"ACC-***201","sequence":2,"status":"DUPLICATE"}
{"report":"ProcessingSummary","statuses":{"PROCESSED":4,"DUPLICATE":1,"FAILED":1},"balances":{"ACC-201":85,"ACC-203":500},"attempts":{"TXN-2005":2},"DuplicateCount":1,"RetryCount":1,"ProcessedCount":4,"stalledCount":0}
```

## Architecture Overview & SOLID Mapping

```text
Worker (host / input / report)
	   | uses
Application (validation / idempotency / sequencing / retry)
	   | ports
Domain (request / ledger / status / rules)
	   ^ implemented by
Infrastructure (atomic in-memory store / partition locks / fault injection)
```

- **SRP:** the domain enforces ledger invariants; the application coordinates processing; infrastructure owns storage/locking; the worker owns orchestration and presentation.
- **OCP:** retry and starting-watermark behavior are supplied behind `IRetryPolicy` and `ISequenceStartPolicy`.
- **LSP:** in-memory adapters implement the same application storage port expected of a persistent adapter.
- **ISP:** application contracts are focused on processing, retry policy, sequence policy, and storage responsibilities.
- **DIP:** the use case depends on `ITransactionStore`, `ISequenceStartPolicy`, and `IRetryPolicy`, not concrete infrastructure.

## Idempotency & Concurrency Design

Transport `RequestId` is checked first to reject exact replays. Business `TransactionId` is then checked against the SHA-256 of canonical immutable fields. Reuse with an identical payload is a duplicate after successful processing; reuse with a changed payload is rejected. A keyed `SemaphoreSlim` serializes mutation and idempotency checks per account without blocking unrelated accounts. Ledger commits stage a copy and publish the balance, watermark, journal row, and processed idempotency record together only after validation succeeds.

## Out-of-Order Strategy, Trade-offs & Spec Ambiguity Resolution

The default is per-account monotonic sequence buffering (Option A). An event ahead of the next expected sequence is buffered and drained iteratively as its predecessors commit. Older unseen sequences fail as stale, while already-processed business keys are duplicates. End-of-batch gap reporting names both the buffered sequence and its missing predecessor.

Option C (latest-state / last-write-wins) is unsuitable for financial `CREDIT` and `DEBIT` mutations: replacing state can discard ledger history and break conservation. Sequence buffering preserves each mutation and its order. It does introduce head-of-line blocking within one account; per-account lock partitioning avoids cross-account contention.

The assessment's `ACC-203` sequence-5 event would stall under a universal zero watermark. `SequenceStartPolicy` supports configured initial watermarks; this sample starts that account at sequence 4, so sequence 5 is eligible immediately.

## Resilience, Retry Safety & Atomic Boundaries

Malformed requests, insufficient funds, stale sequences, and idempotency conflicts are permanent failures. Only `TransientInfrastructureException` is retried using bounded exponential backoff. A failed attempt changes no committed state: the adapter stages a ledger copy and injects its simulated transient fault before publication. Retry attempt counts and failure reasons remain attached to idempotency metadata. Production storage should implement the same atomic boundary using a database transaction.

## Observability & Security

Each transaction produces a JSON audit record, while the final structured summary reports status counts, per-account balances, duplicates, retries, processed count, and stalled gaps. Account identifiers are masked in audit output. Amount and currency remain available to authorized operational logs in this demo; production deployments should define access controls and retention policies.

## Production Hardening Roadmap

1. Replace in-memory dictionaries with PostgreSQL or SQL Server repositories; use serializable transactions or optimistic row-version checks around ledger and idempotency updates.
2. Partition Kafka or Azure Service Bus consumers by account id; preserve per-partition ordering while allowing parallel accounts.
3. Add a transactional outbox to atomically publish committed ledger events and downstream notifications.
4. Route exhausted retries and permanent poison messages to a durable dead-letter queue with replay tooling and operational ownership.
5. Instrument traces, logs, and metrics with OpenTelemetry; export counters and latency histograms to the organization's observability platform.
6. Add durable request uniqueness constraints, schema evolution, retention, encryption-at-rest, and reconciliation controls.

## AI-Assisted Engineering Log

AI assistance was used to scaffold the layer boundaries and generate edge-case candidates for duplicate transport ids, conflicting business ids, invalid amounts, sequence gaps, and transient retries. Human architectural review emphasized the `ACC-203` mid-stream watermark ambiguity and ensured failed transient attempts do not publish partial balance or sequence mutations. The sample and tests make those decisions executable rather than relying on documentation alone.
