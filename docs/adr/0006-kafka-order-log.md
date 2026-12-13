# ADR-0006: Kafka as the order log, keyed by `hold_id` / `order_id`

- **Status:** Proposed
- **Topic:** queue vs. log, partitioning key, ordering, worker concurrency

## Context

Checkout requests arrive in bursts; the PSP drains them at a flat, limited rate. We need a durable buffer between the two. The same stream of events is also needed by the read model, notifications, analytics, the invariant checker and reconciliation. After a bug or outage we must be able to reprocess.

## Options

| Option | Pros | Cons |
|---|---|---|
| A. Managed queue (SQS class) | Very simple; per-message ack and visibility timeout; built-in DLQ | No replay; one logical consumer per queue; FIFO variants have throughput limits per group |
| B. Traditional broker (RabbitMQ class) | Flexible routing | Weaker at sustained high volume; no replay; more to operate |
| C. Distributed log (Kafka) | Replay; many independent consumer groups; per-key ordering; high throughput; retention as audit trail | No per-message ack (must handle poison messages); partition count fixed in advance; rebalances |
| D. Database table as a queue | No new system | Puts the burst back on the database |

## Decision

**Option C: Kafka (managed).**

- Replication factor 3 across AZs, `min.insync.replicas=2`, producers `acks=all` with idempotence.
- **Partition key is `hold_id` for checkout commands and `order_id` for order and payment events.** `order_id` is derived deterministically from `hold_id`, so one purchase always maps to the same partition.
- **`event_id` is never the key.** One hot drop would land on one partition, served by one consumer — the same hot-spot problem in a new place.
- 64 partitions per topic, fixed before a drop.
- **Order workers process messages concurrently inside a partition, in order per key.** A message that starts a payment includes a provider call. Processed one at a time, 64 partitions give 64 ÷ 0.5 s ≈ 130 payment starts/s at an assumed mean call latency of 500 ms (A13, ours and unsourced), against a PSP budget of 1,200. Each partition therefore has in-process lanes chosen by a hash of the key and a window of 40 messages in flight: 64 × 40 = 2,560 concurrent calls, enough for 1,200 starts/s even if every call took the 2 s p99 of A1.
- **Offsets are committed only up to the highest point below which every message has completed**, never past a message in flight. A message completes when its transaction has committed and any provider answer, or its timeout, has been recorded. Handlers are idempotent. No database transaction is held open across a provider call.
- Rejected: deriving the partition count from the latency. It would need 2,400 partitions per topic at the p99 (600 at the mean) and a partition count cannot be reduced later.
- Failed messages are retried with backoff on a retry topic, then moved to a dead-letter topic with an alert. A poison message never blocks a partition.

## Consequences

**Positive**

- A hot event is spread evenly across all partitions and workers.
- Ordering is guaranteed where it is needed (within one purchase) and nowhere else.
- New consumers can be added without touching producers; history can be replayed.

**Negative**

- No global ordering across purchases; anything that needs it (for example sold counts) is derived by aggregation.
- Partition count is a capacity decision made in advance.
- Consumer-group rebalances pause processing briefly; mitigated with cooperative rebalancing and static membership.
- Head-of-line blocking within a partition must be avoided by bounded retries and the dead-letter path.
- **The consumer is no longer the stock loop.** Lanes, completion tracking, pausing a full partition and draining on rebalance are our code and need kill and rebalance tests.
- **More redelivery.** After a crash or rebalance up to a window of 40 messages per partition is processed again, not one. Safe because handlers and provider calls are idempotent; each repeated provider call still spends one call of the PSP budget.
- **A slow call holds back the commit point** of its partition until it finishes or times out (10 s).
- Throughput now depends on provider latency: above a mean of about 2.1 s (2,560 ÷ 1,200) the workers, not the PSP budget, are the limit.

## Revisit when

Measured provider latency is far from the 500 ms assumed (then resize the window, or add partitions before a drop); or operational burden of Kafka outweighs the benefit of replay and fan-out, in which case Option A for the command path plus a separate event stream is the fallback.
