# 3. Scalability, Performance & Fault Tolerance Strategy

## 3.1 Horizontal scaling of stateless services

The request-serving services (gateway, auth service, catalog/availability, and the purchase service, which holds reserve, checkout and order status) and the order workers are stateless Go processes. State lives in Redis, Kafka, PostgreSQL and the client's signed tokens, so any instance can serve any request and instances can be added or killed freely.

### Why CPU alone is too slow a signal

| Step in a CPU-driven scale-out | Typical delay |
|---|---|
| Load arrives, CPU rises | 0 s |
| Metrics scraped and averaged | 15–60 s |
| Autoscaler evaluation and stabilisation window | 15–60 s |
| New pod scheduled, image pulled, process started, readiness passed | 20–60 s |
| If no spare node: node provisioned and joined | 2–5 min |
| **Total** | **1–7 minutes** |

The spike reaches 250× in 30 seconds. CPU is also a *lagging* and *misleading* signal: a service blocked on a slow dependency shows low CPU while it is failing, and by the time CPU is high requests are already queueing.

### Signals used instead

| Signal | Type | Drives |
|---|---|---|
| Drop schedule (calendar) | Predictive | Raise the floor to planned peak at T-30 min; ceiling kept ≥ 1.3× the floor (assumption) |
| Waiting-room size and arrival rate | Leading (minutes ahead) | Scale the purchase service and the workers before admission |
| Edge request rate | Leading (seconds ahead) | Scale gateway and read services |
| In-flight requests per pod / concurrency utilisation | Immediate | Gateway and services; for the purchase service, use of its reserve pool (status load is bounded by orders in the sale, not by the crowd; doc 2, section 2.6) |
| Kafka consumer lag **age** (oldest unprocessed message), per group | Immediate | Each order-worker group on its own topic: checkout workers on `checkout.commands`, payment-result workers on `payment.events` |
| CPU / memory | Lagging | Backstop only |

### Warm capacity

- **Always-on headroom**: 5× baseline for the request path only (gateway and the purchase service: 2K → 10K req/s without scaling anything). It is kept because it must exceed the 3× at which the waiting room activates, and because the baseline fleet is small. Workers and jobs hold no headroom; they scale on lag.
- **Warm pool and placeholder pods only around a drop**: pre-pulled nodes that become ready in under 30 s, and low-priority placeholder pods that are evicted instantly, exist from T-60 min to T+2 h. Between drops there are none ([ADR-0013](adr/0013-cost-and-idle-capacity.md)).
- **An unscheduled spike between drops** therefore gets the 5× headroom at once and more capacity at node-provisioning speed (minutes; to be measured). Until then the waiting room holds users and fewer are admitted per second. The cost is a longer queue, not errors.
- **Lower-cost (spot) capacity** is used only for drop-time pods of services that can degrade: catalog and availability (behind the CDN), notifications, analytics consumers, and load generators. Everything on the reserve, checkout, payment and order-status paths runs on on-demand capacity.
- **Admission follows capacity**: the admission controller reads ready capacity and never admits faster than the origin can serve. If scale-out is slow, users wait in the queue a little longer; nothing falls over.

## 3.2 Sharding and partitioning

| Data | Strategy | Hot-item protection |
|---|---|---|
| Redis inventory | Unit pools split into N buckets per event (hash tag `{event:bucket}`), spread across cluster slots and nodes | One event is spread over many slots; requests route by `hash(user_id)`, not by item |
| Redis seats | One key per seat, hash-tagged by section | Natural spread |
| Kafka | Key = `hold_id` / `order_id`, 64 partitions. Order workers process up to 40 messages per partition concurrently, in order per key (doc 2, section 2.5) | A hot event is uniform across partitions; **never** key by `event_id` |
| PostgreSQL order database: `inventory_unit`, `orders`, `order_items`, `payment_attempts`, `refunds`, `instrument_usage`, `psp_events`, `outbox` | **List-partitioned by `event_id`**: one partition per event, or one per group of small events. Every primary key and unique index begins with `event_id`. A finished event's partitions are detached and archived after the chargeback window (below). **Not sharded** | Buyers lock different rows; there is no shared counter row. A hot event is one partition on purpose: partitioning is for lifecycle and index size, and the write rate is capped (below) |
| Read model (DynamoDB) | Partition key `order_id`; wallet keyed by `user_id` | Uniform keys |

Kafka and PostgreSQL use opposite keys for a reason. Kafka spreads work across consumers, so its key must not be the event. PostgreSQL partitions spread nothing: they group an event's rows so that the unique indexes can exist, the working set stays small and the event can be removed in one step.

### Why one PostgreSQL primary per home region is enough

The write rate is capped by the PSP budget at about 1,200 payment starts per second (reached through concurrent processing inside each Kafka partition, doc 2, section 2.5). Transactions follow from that:

| Transaction | Per payment start | At 1,200 starts/s |
|---|---|---|
| Create the attempt (on a first attempt, with the order and its units `RESERVED`), committed before the provider call | 1 | 1,200/s |
| Record the provider's answer (`ACTION_REQUIRED`, `AUTHORISED`, `DECLINED`, `UNKNOWN`) | 1 | 1,200/s |
| Apply the result when it arrives (webhook or status query): confirm, or close the attempt | 1 | 1,200/s |
| Status-query results that change nothing (≈ 0.1 per order, 1.25 attempts per order, doc 7) | ≈ 0.08 | ≈ 100/s |
| **Total** | **≈ 3.1** | **≈ 3,700 commits/s** |

| Not in the total | Why |
|---|---|
| Capture | Deferred, outside the drop-time budget. A drop held inside 48 h captures at once, but its start rate falls to about 950/s (doc 7), so the total does not rise |
| Order closes by deadline, customer cancels, refunds | Per order, not per start, and a small share; measured in the test below |
| Outbox relay | Batched: its commits follow the batch rate, not the order rate |

This is a ceiling, not a typical rate: the first attempts of the hot item's 25K orders take about 21 s at 1,200/s, and their results arrive spread over the 30–90 s customers take on the challenge.

| Commit latency and connections | Value | Basis |
|---|---|---|
| Mean time of one of these transactions, statements plus commit, with a synchronous standby in a second AZ | 10 ms, about half of it the wait for the standby | **Assumption A14**, ours and unsourced; to be replaced by the load-test measurement |
| Server connections busy at 3,700 commits/s | 3,700 × 0.010 s ≈ 37 | Rate × time |
| At the test rate, 1.5 × 3,700 ≈ 5,600 commits/s | ≈ 56 | |
| If the transaction time were 50 ms (a slow standby) | ≈ 185, and ≈ 280 at the test rate | The PgBouncer server-connection cap has to sit above the figure that the test measures, split into the per-role budgets |

Each transaction writes a handful of rows (the order, its items and units, one attempt, one outbox row) that no other order touches, so there is no lock contention between buyers. Commits waiting for the standby are grouped by PostgreSQL, so the standby adds latency to each commit and does not divide the rate by it. The hot path that needs 10K+ req/s is served by Redis.

**Sharding is not needed and is not planned.** The rate is capped by the PSP budget, the confirm transaction must stay in one database ([ADR-0011](adr/0011-shared-order-database.md)), and each event is already written on one primary, that of its home region. If it were ever needed, the shard key is `event_id`, never `order_id`: sharding by order would separate an order from its units.

The claim is tested, not assumed: doc 4 has a profile that drives the order database at 1.5 times this rate with the synchronous standby on and reports commit latency and PgBouncer wait time.

Avoided on purpose:

- Counters such as `events.sold_count` updated in the purchase transaction. Derived counts come from the stream.
- Sequence-based primary keys on hot insert tables (right-most index page contention). IDs are generated or derived in the application (UUIDv7/ULID; the UUID part of `order_id` is a UUIDv5 of the `hold_id`), never taken from a sequence.
- Foreign-key checks from order rows to a single hot parent row.
- Queries on the purchase path that do not name the event: without `event_id` the planner cannot prune and probes every attached partition.

### Partitions by event

| Rule | Detail |
|---|---|
| Granularity | One partition per event for a drop. Small events that end in the same period share one, so they are archived together |
| Created by | The event loader, in every table at once, before the 24 h window in which no schema change is allowed (doc 2, section 2.8). There is no default partition: a write for an unknown event is an error |
| Every statement names the event | Purchase-path queries carry `event_id = $1`, so the planner prunes to one partition. A query without it is allowed only on the slow path below and is flagged in review |
| Gains | Lifecycle (a finished event is detached, with no bulk `DELETE` or vacuum debt); index size (a drop's writes land in one event's indexes, 50K units and about 25K orders for the hot item, which stay in memory); vacuum, reindex and statistics run per event |

**Unique indexes.** Every primary key and unique index begins with `event_id` and still enforces its rule, because what it protects (a unit, an order and its attempts, refunds, instrument usage, provider events, outbox rows) belongs to one event. One exception: `payment_attempts (event_id, provider, psp_payment_id)` is unique within an event only. A provider issues each payment ID once, so a collision across events would be the provider's fault, and the reconciler's ledger comparison would show it.

**The event is encoded in the order ID.** Outside the database an order ID is the text `<event_id>.<uuid>`, where the UUID is `UUIDv5(hold_id)`; inside it is the two columns `(event_id, order_id)`; `attempt_id = order_id:n` carries the event too. Every path that arrives with only an order ID therefore has the event: receipts, status reads, Kafka messages, provider webhooks (which echo our `attempt_id` reference), the reconciler's ledger, a customer quoting an order number. Kafka keys are unchanged: the UUID part still spreads one event over all partitions. The jobs (sweeper, capture, refund, relays, reaper) work event by event. The one lookup without an event is a webhook found only by `(provider, psp_payment_id)`: it probes every attached partition, and is counted and alerted on. Chosen over a separate `event_id` field because three of those paths (provider webhooks, the provider's ledger, a customer reading out an order number) are not ours to extend. Given up: the ID is no longer opaque, its format is a contract for every parser, and provider references grow by the event number and a dot. That providers accept the longer merchant reference and idempotency key is an **assumption to confirm by contract test**.

**Archival.** A finished event's partitions are detached, exported to object storage, verified and dropped, between drops and never in a change freeze; the procedure is rehearsed on a production copy before first use. A partition is detached when all of these hold:

1. The event has taken place and the chargeback window has passed since (assumption A15, doc 1: 120 days, a placeholder to replace per provider contract).
2. No order of the event is `PENDING`, `PAYMENT_RECOVERY` or `DISPUTED`.
3. No refund is `REQUESTED` or waiting in the manual queue.
4. The reconciler's last comparison for the event is clean.

Everything we start ourselves ends well before that: unresolved payments at `payment_deadline` + 15 min (doc 7), payment recovery within 60 min, capture and refund retries within 12 h (refunds then go to a manual queue), cancellation of a confirmed order until the event takes place. Detach order: `order_items`, `payment_attempts`, `refunds`, `instrument_usage`, `psp_events`, `outbox`, then `orders`, then `inventory_unit`; a grouped partition goes when its last event qualifies. A provider event that arrives after archival finds no partition, goes to the dead-letter topic and is handled by the payments team from the archive. The ticket wallet and order history live in the read model and are not affected.

## 3.3 Backpressure and load shedding

**Principle: bound every queue, and reject early and cheaply rather than accept and time out.** A fast `429` with `Retry-After` is a better user experience than a 25-second hang, and it keeps the capacity for requests that can still succeed.

### Shedding order — first to go at the top

| Priority | Traffic | How it degrades |
|---|---|---|
| 1 (shed first) | Bot-scored, unauthenticated, or missing/invalid admission token | Blocked or challenged at the edge |
| 2 | Non-essential features: search, recommendations, order history, analytics beacons | Feature-flagged off; static fallback |
| 3 | Browse and availability freshness | Serve stale from the CDN; coarser buckets; longer TTL |
| 4 | Queue status polling | Longer `poll_after`; ETA shown as a range |
| 5 | New sign-ins and signups (password hash and Turnstile check) | Own bulkhead and cap, so this is shed on its own signal and never competes with reserve: "sign-in is busy", `Retry-After`. Joining before T-0 still enters the draw |
| 6 | New admissions | `now_serving` advances more slowly or pauses |
| 7 | New reservations | `429` + `Retry-After` with jitter; the client keeps its admission |
| 8 (never shed) | Token refresh; purchase routes on a token inside the purchase grace; in-flight checkout, payment retries, customer cancels of an order in payment, order-status polling for orders in payment (it delivers the bank challenge), PSP webhooks, order confirmation | Reserved capacity (bulkhead); these represent money already in motion |

### Mechanisms

- **Concurrency limits per route** at the gateway and in each service (adaptive, AIMD on observed latency). Excess is rejected immediately.
- **Rate limits per identity** (account, device key, order, and IP only before sign-in), with a number for every route in doc 2, section 2.3. They are separate from shedding: a rate limit answers "this caller is too fast" (`429`), shedding answers "we are full" (`503`, or `429` on reserve). A caller over its own limit is refused at every priority, including the never-shed class, where the bound is loose (order status: 1 request per second).
- **Deadline propagation**: each request carries its remaining time budget; a service drops work whose deadline has passed instead of finishing it for nobody.
- **Bounded worker pools and queues** inside services; LIFO for user-facing queues under overload, so fresh requests are served and stale ones dropped.
- **Kafka as elastic buffer** on the order path, with a hard stop: when lag age exceeds 30 s, admissions pause. Queue wait therefore uses at most 30 s of the 10-minute payment window.
- **Edge-controlled clients**: `poll_after` and `Retry-After` let the server slow 10M clients with one cached response.

## 3.4 Retries

| Rule | Detail |
|---|---|
| Retry in one layer only | The client retries user-facing calls; internally only the layer adjacent to the dependency retries. Middle layers pass errors up. This prevents multiplicative amplification |
| Exponential backoff with **full jitter** | `sleep = random(0, min(cap, base × 2^attempt))`, base 100 ms, cap 5 s, max 3 attempts |
| Retry budgets | Each client may spend at most 10% of its request rate on retries (token bucket). When the budget is empty, fail fast. This is what stops a storm |
| Only retry what is safe | Idempotent operations, or operations carrying an idempotency key. `4xx` and business rejections (sold out) are never retried |
| Honour server hints | `Retry-After` and `poll_after` override client timers |
| Circuit breaker before retry | No retries into an open breaker |
| Client SDK owned by us | Web and mobile clients ship with the retry policy built in; server-side limits enforce it for everyone else |
| No retry on the reserve hot path inside the service | One Redis attempt with a short timeout; on failure return a retryable error to the client, which has jitter and a budget |

## 3.5 Circuit breakers, bulkheads and timeouts

### Timeouts (every call has one; budgets shrink downstream)

| Hop | Timeout |
|---|---|
| Client → edge → gateway (reserve) | 2 s total |
| Gateway → purchase service (reserve) | 800 ms |
| Purchase service → inventory Redis | 100 ms |
| Purchase service (write pool) → Kafka produce | 500 ms |
| Purchase service → read model | 100 ms for status reads. 50 ms for the checkout pre-filter, after which checkout proceeds without it (starting values) |
| Worker → PSP | 10 s connect+response, then treated as *unknown* (see 3.7). This is the API call only; the customer's time on a bank challenge is not inside any request |
| Customer action (card challenge / UPI Intent or QR / net banking) | 5 / 5 / 6 min per attempt, enforced by the deadline sweeper, not by a blocked call |
| Worker → PostgreSQL | 2 s statement timeout, 500 ms lock timeout |
| Gateway: access token, device proof, revocation list, admission token | Local checks in the gateway process; no hop, so no timeout |
| Gateway → cache Redis (rate-limit counter) | 20 ms, then the route's fail-open or fail-closed rule (doc 2, section 2.3). Not called for reserve or checkout |
| Client → sign-in / token refresh | 10 s / 2 s total |
| Auth service → user and session store / Turnstile `siteverify` | 100 ms / 2 s (starting value) |

### Circuit breakers

| Around | Trips on | While open |
|---|---|---|
| PSP (per provider, per operation, per payment method) | Error rate > 50% over 10 s, or p99 > 8 s | Workers stop starting payments; commands wait in the log; admissions pause; payment deadlines of open orders are extended by the outage duration. A breaker for one method (for example UPI) leaves the others open and the client hides that method. Optional failover to a secondary PSP. Half-open probes every 5 s |
| Redis (per shard) | Timeouts > 20% over 5 s | Reserve returns `503` retryable; admissions pause; cached availability keeps serving |
| PostgreSQL | Connection or statement timeouts | Workers stop consuming (lag grows safely in Kafka); read model keeps serving status |
| Read model (from the purchase service) | Timeouts > 20% over 5 s | Status answers `503` with `poll_after`; the receipt still answers `ACCEPTED`. Checkout and payment writes are not affected: they skip the pre-filter. Pods stay in rotation: readiness depends on inventory Redis only |
| Turnstile (bought) | Error rate > 50% over 10 s, or p99 > 2 s | Signup and sign-in fail closed: "sign-in is busy", retry on `Retry-After`. Everyone already signed in is unaffected: tokens are verified locally and refresh needs no Turnstile check |
| Auth service | Timeouts > 20% over 5 s | Refresh fails. Gateways keep verifying tokens locally; purchases in progress continue under the 45-minute purchase grace; new reservations need an unexpired token |
| Cache Redis (rate-limit counters, PSP token bucket) | Timeouts > 20% over 5 s | Each route follows its own rule: reserve and checkout are not affected (their counters are in the inventory scripts); order routes and refresh fail open; sign-in falls back to a stricter local limit; the payment adapter falls back to a static share of the PSP budget |
| Non-critical services | Any | Feature degrades to a static fallback |

### Bulkheads

- **Separate deployments and pools** for browse, the purchase service, the two order-worker groups (checkout and payment-result, each with its own consumer group, window and PgBouncer pool limit, so a PSP slowdown that fills the checkout workers cannot delay confirmations), the payment adapter, the webhook service and the two job deployments. Browse traffic cannot starve checkout. Capture and refund run as roles inside order-core jobs, each with its own worker pool, database role and PgBouncer budget, and they call the PSP at the lowest priority, so a capture backlog still cannot delay new payments. What the job roles no longer have is a process of their own: they share CPU, memory and a crash radius (doc 2, section 2.6).
- **Three request pools inside the purchase service**: reserve, writes (checkout, payments, check, cancel) and status (polls, SSE, order list), each with its own concurrency limit, plus a per-pod cap on open SSE streams. A flood of status polls cannot take a slot from a reserve or a checkout, and reserve still touches only Redis. The pools do not protect against a crash of the process: one failure unit for every purchase route is what one deployment gives up (doc 5, section 5.6).
- **Sign-in is its own bulkhead**: the auth service, its store and a separate gateway route group with its own concurrency limit. A sign-in surge before a drop, or a Turnstile incident during one, cannot take capacity from reserve or checkout.
- **The operations API is separate from all customer traffic**, so kill switches work when the customer path is saturated.
- **Separate Redis clusters** for inventory versus cache/rate-limit data. A cache stampede cannot slow a hold.
- **Per-dependency connection pools and concurrency limits** inside each service.
- **PgBouncer** (transaction pooling) in front of PostgreSQL with a fixed server-connection cap. Application scale-out no longer multiplies database connections; only the order-core workers (order, capture and refund workers, sweeper, relay, event loader) and the three listed read-only readers (hold reaper, Redis rebuild, reconciler) connect to the order database, each with its own role, and no request-serving service does (doc 2, section 2.6).
- **Per-event (tenant) quotas**: a hot drop has dedicated partitions of capacity so that other events on the platform keep selling.
- **Per-provider limits on calls in flight** in the checkout workers and a pool per provider in the payment adapter, so a slow provider cannot fill every worker's window.

## 3.6 Idempotency and exactly-once effects

Exactly-once *delivery* does not exist across a network; exactly-once *effect* is built from at-least-once delivery plus idempotent handlers.

Identifiers: `order_id = <event_id>.UUIDv5(hold_id)` (the event is part of the ID, so every lookup finds its partition; section 3.2); `attempt_id = order_id:n` where `n` is the attempt number (1–3 before confirmation, continuing up to 6 in payment recovery). Each attempt also records its `provider`, and every PSP call about it goes to that provider.

| Boundary | Key | Storage | Behaviour on replay |
|---|---|---|---|
| Client → `POST /v1/events/{event_id}/holds` | Client-generated `Idempotency-Key` (UUID) | Redis, 24 h | Return the stored response; same hold |
| Client → `POST /v1/orders` | `Idempotency-Key`; `order_id` derived from `hold_id` | Redis | Same `order_id`, same `202`, same receipt |
| Client → `POST /v1/orders/{order_id}/payments` | `Idempotency-Key`, stored as `payment_attempts.client_key` | Redis + PostgreSQL unique `(order_id, client_key)` | Same attempt number; never a second attempt |
| Client → `POST /v1/orders/{order_id}/cancellations` | `Idempotency-Key`; `orders.cancel_requested_at` set once | Redis + PostgreSQL | Same `202`; the order is closed once |
| Worker → order insert + unit reservation | `(event_id, order_id)` primary key; conditional unit update | PostgreSQL | `ON CONFLICT DO NOTHING`; units already `RESERVED` for this order are left alone |
| Worker → attempt insert | `(event_id, order_id, attempt_no)` primary key | PostgreSQL | No-op |
| Worker → PSP start payment (card) | `order_id:n:auth` | PSP | PSP returns the original result for that attempt |
| Worker → PSP start payment (single-step) | `order_id:n:charge` | PSP | Same |
| Capture worker → PSP capture | `order_id:n:capture` | PSP | Same |
| Worker → PSP close an unpaid payment | `order_id:n:cancel` | PSP | Same |
| Worker → PSP void an authorisation | `order_id:n:void` | PSP | Same |
| Refund worker → PSP refund | `order_id:n:refund:<refund_id>` | PSP + `refunds` | One refund per `refund_id` |
| PSP webhook | `(event_id, provider, PSP event ID)` | PostgreSQL `psp_events`, written in the transaction that applies the event | Ignored if seen |
| Worker → instrument usage | `(event_id, instrument_fp, order_id)` primary key | PostgreSQL | No-op |
| State change + event | Transactional outbox | PostgreSQL | Event emitted once per committed change; consumers de-duplicate by `event_id` |
| Kafka consumers | Conditional state transition under the order row lock | PostgreSQL | No-op if already applied |
| Inventory releaser → Redis | Unit ID (`SADD`; `DEL` of a seat key only if it carries that order's `hold_id`); `o:<order_id>` field on the account key | Redis | Adding a unit twice, or counting an order twice, has no effect |

Per-attempt keys are what make a retry possible: a second attempt with another card is `order_id:2:auth`, a new payment as far as the PSP is concerned. A per-order key would return the first decline again.

Further rules:

- The same idempotency key with a **different** request body is rejected (`422`), so a key cannot be reused to change an order or a payment method.
- **Idempotency keys expire at the PSP.** We assume 24 h as a ceiling (doc 1, A11), so no flow relies on a key more than 12 h after its first use: capture retries stop at 12 h, refund retries at 12 h. Anything re-driven later (a dead-lettered message, a manual action) first looks the payment up by reference and acts on what it finds.
- Consumers commit Kafka offsets **after** the database transaction commits. A crash between the two causes a redelivery, which the conditional transition turns into a no-op.
- "At most one charge per order" is not left to idempotency keys alone, because different attempts have different keys. It is enforced by the two partial unique indexes on `payment_attempts` (one active attempt, one kept payment) and by the rule that a new attempt needs the PSP's confirmation that the previous one took no money (doc 7, section 7.1).

## 3.7 Partial failures

The ordering that makes all of these recoverable:

> **reserve durably → take payment → confirm → capture.**
> The units are `RESERVED` for the order in PostgreSQL before any money is requested, so a payment that succeeds can always be confirmed. For cards, money is only *held* until the order is confirmed and only *taken* at capture. For single-step methods it is taken when the customer approves.

### (a) Payment succeeded but the order write failed

```mermaid
sequenceDiagram
    participant P as PSP
    participant W as Order worker
    participant D as PostgreSQL
    participant R as Reconciler
    Note over D: units RESERVED for this order, attempt ACTION_REQUIRED
    P->>W: payment.events: attempt 1 succeeded
    W-xD: txn: attempt AUTHORISED/PAID, units SOLD, order CONFIRMED (fails / worker crashes)
    Note over W: offset not committed
    W->>W: message redelivered (possibly to another worker)
    W->>D: retry the same txn
    Note over D: succeeds - the units are still RESERVED for this order
    R->>P: periodic: list successful payments
    R->>W: success at the PSP with no kept attempt older than 2 min -> re-drive on payment.events
```

There is no race to lose: the units cannot have gone to another buyer, so the retry confirms the order. This holds for cards and for single-step methods alike. If the payment event itself was never delivered (webhook lost), the deadline sweeper's status query or the reconciler produces it.

### (b) The customer never completes the bank challenge, or fails it

| Situation | Outcome |
|---|---|
| Wrong OTP / declined in the UPI app | Attempt `DECLINED`. Order stays `PENDING`; retry allowed while the payment window is open |
| No action by `action_deadline` | Sweeper queries the PSP. Not paid → cancel or void at the PSP → attempt `EXPIRED`. Paid → success path |
| Webhook lost | Same sweeper query finds the result. The client's "I'm back from the bank" signal also triggers one status query |
| Payment window ends, nothing kept, nothing active | Order `FAILED`, units `RESERVED → AVAILABLE` in one transaction, `UnitsReleased` returns them to Redis |
| Worker crashes after the PSP said `action_required` but before recording it | Redelivery calls the PSP again with the same key and receives the same `action_required` response; the attempt is recorded then |

### (c) Reservation expires mid-payment

1. Starting checkout moves the hold to `IN_PAYMENT` and sets a 10-minute `payment_deadline`, atomically. If the hold has already expired, checkout is refused **before** the PSP is called.
2. An `IN_PAYMENT` hold is never released by a timer alone. It is released by the order's own `FAILED` or `CONFIRMED` event. At `payment_deadline + 2 min` the reaper checks PostgreSQL and releases only if there is no order, or the order is terminal and the units are `AVAILABLE`. For seated events the checkout script also removes the expiry from the seat keys, so a seat does not reappear as free in Redis while its customer is paying.
3. If the Redis hold is lost anyway (failover), the units of a customer who is already paying are safe: they are `RESERVED` in PostgreSQL and excluded from the rebuilt pools, and the open attempt continues. Two cases need the rebuild procedure in doc 2, section 2.4: a checkout accepted but not yet consumed (the rebuild waits for workers to drain those commands before computing pools), and a retry during the rebuild (the API falls back to the read model; the hold is recreated from PostgreSQL).
4. If the Redis hold was lost **before** checkout and another customer was given the same unit, the first of the two to reach a worker reserves it. The other order fails with `UNITS_UNAVAILABLE` before the PSP is called. Nobody is charged for a unit they cannot have.

### (d) PSP timeout — result unknown

A timeout is not a failure. The attempt moves to `UNKNOWN`, the units stay `RESERVED`, and no new attempt is allowed. It is resolved by (1) querying the PSP by our order reference (`attempt_id`) or, once known, the provider's payment ID, (2) the PSP webhook, or (3) a safe retry with the same idempotency key, within the key's lifetime. Only a definite "not paid" closes the attempt as unpaid. The customer sees "confirming your payment" and is not offered a retry until the answer is known, so they cannot pay twice.

The wait is bounded. At `payment_deadline + 15 min` (the resolution limit; doc 7, section 7.1) the attempt becomes `ABANDONED`, the order is closed as `PAYMENT_UNRESOLVED` and the units are released. The provider is still queried until it answers; a success after that point is a late success, below.

### (e) Late success and extra payments

| Situation | Handling |
|---|---|
| Success arrives for an attempt we closed as `EXPIRED` or `DECLINED`; order still `PENDING`; no other kept payment | Accept it: attempt → kept, order → `CONFIRMED`. If another attempt is open, cancel it at the PSP |
| Same (or the attempt was `ABANDONED` at the resolution limit), but the order is already `FAILED` and the units released | **Late success.** Card → void. Single-step → refund. Customer notified. This is the one case where a customer pays and does not get tickets; keeping units `RESERVED` until the PSP gives a definite answer, or for 15 minutes past the payment deadline without one, is what makes it rare |
| Same, but another attempt is already kept | **Extra payment.** Void or refund the later one |
| PSP reports two successes for one attempt | Unique index rejects the second record; reconciler detects the mismatch and refunds |

All reversals are started automatically within 5 minutes of detection.

### (f) Capture fails

| Situation | Handling |
|---|---|
| Timeout or transient error | Retry with the same key, backoff with jitter, up to 12 h |
| Declined, or authorisation expired or reversed | Attempt `CAPTURE_FAILED`; order `PAYMENT_RECOVERY`; units stay `SOLD`; customer has 60 min (`recovery_deadline`) to pay again; otherwise `CANCELLED` and units returned |
| Paying again | `POST /v1/orders/{order_id}/payments` checked against the read model and `recovery_deadline`, not against a hold; attempt numbers continue; the new card payment is captured at once (doc 7, section 7.1) |
| Capture worker crash | Idempotent key; the next run repeats the call safely |

### (g) Refund or void fails

Refunds are rows in `refunds` with their own state. A failed refund retries with the same key and backoff; after 12 h without success it goes to a manual queue and pages the payments on-call. Whoever picks it up first looks the refund up by reference, because the key can no longer be relied on to prevent a second refund. The order and the units do not wait for the refund: they are already `CANCELLED` / `FAILED` and `AVAILABLE`.

### (h) Queue consumer crash

- Offsets are committed after the database commit, so the message is redelivered to another worker after rebalance.
- Every step is idempotent (3.6), so reprocessing is safe wherever the crash happened: before the reservation, after it, after the PSP call, after the confirmation, or during capture.
- Cooperative rebalancing and static membership keep rebalance pauses short during a drop.
- `checkout.commands` and `payment.events` are not ordered against each other: a payment result that arrives before its order row exists is retried like any temporary error.
- A permanent error dead-letters at once; a temporary one after 5 retries (~60 s, doc 2, section 2.5), with an alert. Dead-lettering never releases units or refunds by itself: if no payment was started, the hold is released and the order `FAILED`; if one may have started, its units stay `RESERVED` until the PSP lookup by reference, a human or the reconciler resolves it, and no longer than the resolution limit: the sweeper's timer event is a separate message and closes the order.

### (i) Other cases

| Failure | Handling |
|---|---|
| Hold created but the response was lost | Client retries with the same idempotency key and receives the same hold |
| Checkout accepted but Kafka produce failed | The purchase service returns `503` and runs the reverse script: hold back to `HELD`, seat-key expiry restored, admission token unspent; client retries with the same key. If the reverse script also fails, the hold stays `IN_PAYMENT` with no order, and the reaper releases it at `payment_deadline + 2 min` |
| Client polls before the order row exists | The purchase service returns `ACCEPTED` to the signed-in owner presenting the signed receipt (doc 2, section 2.2) |
| Customer cancels during payment | The cancel releases nothing itself. The worker asks the provider to close the open attempt; units are released when the provider confirms nothing was paid (or, for a card, when only an uncaptured authorisation exists, which is voided). A single-step payment that had already succeeded confirms the order. No answer → the units wait, up to the resolution limit |
| Customer approves at the moment they cancel | Same as "pay another way": the provider's answer decides. Never both a released unit and a kept payment |
| Worker crashes between asking the provider to close an attempt and recording the answer | Redelivery repeats the close with the same key (`order_id:n:cancel`) |
| Redis account key lost or stale (purchase limit) | The worker's check in PostgreSQL, under a per-user lock, is the record: an order over the limit fails before the PSP is called |
| Instrument over its limit | Card: authorisation voided, attempt closed, order stays `PENDING`. Single-step: order confirmed and flagged for review |
| Webhook from a provider other than the attempt's | Cannot match: lookup is by `(provider, psp_payment_id)` or our reference. It is logged and counted, never applied |
| Units released in PostgreSQL but the Redis return failed | `UnitsReleased` stays in the outbox and is retried; drift reconciliation catches anything left |
| Redis primary lost | Admissions pause; replica promoted; workers drain accepted checkouts; pools rebuilt from PostgreSQL `AVAILABLE` units minus live `HELD` holds; seat keys rewritten for held, reserved and sold seats; `HELD` and `IN_PAYMENT` holds and account keys recreated; resume (doc 2, section 2.4). `RESERVED` and `SOLD` units are never returned to a pool. Baskets created in the last moments before the failover can be lost |
| Outbox relay down | Events are delayed, never lost; relay resumes from the last published row |
| Webhook service down | The PSP retries webhooks; the sweeper's status queries cover the gap |
| Session expires or is ended while the customer is paying | The order does not depend on the session. A completed payment is confirmed from the webhook and the tickets go to the account that owns the order. The customer signs in again, on any device, and finds it under their orders |
| Auth service down during a sale | Tokens are still verified locally. Purchase routes accept a token up to 45 minutes past expiry, so purchases in progress finish. Customers whose token expires before they reserve wait for refresh to return |
| A refresh token is used twice (stolen or replayed) | The session is ended and added to the revocation list; the legitimate customer signs in again. An order in progress is unaffected |
| Rate-limit counter store down | See the cache Redis breaker in 3.5: no effect on reserve or checkout |

## 3.8 Multi-AZ and multi-region

### Topology

- **Edge**: global, anycast. Waiting room, cache and bot protection run in every PoP.
- **Regional load balancer** (managed L7, across the three AZs, edge traffic only): an AZ that is lost fails its health checks and its targets are removed within seconds; traffic shifts to the other two. Not a single point of failure: it is managed and multi-AZ, and the edge can route to the standby region's balancer.
- **Regions**: at least two, each across three AZs.
- **Home region per event**: each event's inventory and orders are written in exactly one region. Other regions serve the edge, reads and the waiting room, and forward reserve/checkout to the home region over the provider backbone.
- **Standby region**: PostgreSQL asynchronous replica of the same instance class as the primary, Kafka mirrored (MirrorMaker 2 / cluster linking), Redis empty and rebuildable, stateless services warm. Its stateless services and Redis follow the home region's schedule: baseline size between drops, drop size from T-3 days to T+24 h. It is never smaller than the baseline, so the 15-minute RTO holds at any time.

Why not active-active inventory: a single item with 50K units cannot be written in two regions without either cross-region consensus on every reserve (latency and availability cost) or the risk of overselling during a partition. Splitting inventory into regional allocations is possible and is listed as a v2 option. See [ADR-0002](adr/0002-inventory-consistency.md).

Latency check for a remote user: edge 20 ms + inter-region 120–180 ms + gateway and service 20 ms + Redis 5 ms ≈ 170–230 ms p50, inside the 500 ms p99 budget.

### Replication, RPO and RTO

| Component | In-region (AZ loss) | Cross-region (region loss) |
|---|---|---|
| PostgreSQL | Synchronous standby in a second AZ, automatic failover. **RPO 0, RTO ≤ 60 s** | Asynchronous replica. **RPO ≤ 5 s, RTO ≤ 15 min** |
| Kafka | RF 3 across AZs, `min.insync.replicas=2`. RPO 0, no downtime | Mirrored topics, RPO seconds |
| Redis | Replica per shard in another AZ; failover ≤ 15 s; recent holds may be lost and are covered by the PostgreSQL arbiter | Not replicated. Rebuilt from PostgreSQL + hold log |
| Stateless services | Spread across 3 AZs, sized to run on 2 | Warm in standby at the home region's current size (baseline between drops, drop size around a drop) |
| Read model | Multi-AZ by default | Global tables / multi-region replication |
| User and session store, signing keys | Multi-AZ | Replicated to the standby region, so customers stay signed in across a regional failover; tokens issued before it remain valid |

**Money is protected beyond the database RPO.** The PSP holds an independent ledger of every payment, and each payment carries `order_id`, `hold_id` and the unit IDs as metadata. A regional failover can lose up to 5 s of commits, including reservations and confirmations. The failover procedure below therefore reconciles against the PSP ledger **before any unit is put back on sale**: lost orders and reservations are re-created while admissions are still frozen, so their units cannot have gone to anyone else. Effective RPO for payments is zero.

This is the one place where "a customer who paid cannot lose the units to another buyer" depends on a procedure, not on a database constraint. If the sale is resumed before that reconciliation is complete (PSP ledger unavailable and the incident commander decides not to wait), a lost reservation can be sold again and the original customer is refunded. The runbook default is to wait.

### Regional failover during a drop

1. Freeze admissions (`now_serving` stops). Users stay in the waiting room with a status message — the queue is the buffer that makes a 15-minute RTO tolerable.
2. Fence the old primary; promote the PostgreSQL replica; repoint workers.
3. **Reconcile with the PSP ledger first.** List the event's payments (successful and pending) for the last 30 minutes. For each one whose order or reservation is missing from the promoted database, re-create the order and re-reserve its units from the payment metadata; confirm the ones that succeeded. Nothing has been sold since the freeze, so the units are still free.
4. Rebuild Redis from PostgreSQL (doc 2, section 2.4). Baskets not yet in payment (`HELD`) are void in the new region and those users are re-admitted with priority (a re-entry token; doc 2, section 2.3). Orders in payment keep their `RESERVED` units; all payment deadlines are extended by the outage duration.
5. Resume admissions at a reduced rate and ramp.

Failover is a deliberate, rehearsed, one-command action rather than fully automatic, to avoid split-brain on inventory.

## 3.9 Sustaining 99.95%

Budget: 21.6 minutes per 30 days, counted on valid requests to reserve and checkout.

| Risk | Control |
|---|---|
| **Deployments** | Progressive delivery: canary 1% → 10% → 50% → 100% with automatic rollback on SLO burn. Rolling updates with surge capacity, readiness gates, connection draining and `PodDisruptionBudget`s. A stopping pod goes not-ready at once, waits for endpoint removal, drains in-flight requests (workers: finish the in-flight batch, commit its offsets), then closes its clients. **Change freeze** from T-24 h to T+2 h around major drops |
| **Schema changes** | Expand → migrate → contract; never a locking migration; none inside the freeze window |
| **Config and flags** | Same canary discipline as code; every flag has an owner and a documented safe default |
| **PSP outage** | Breaker opens, admissions pause, payment deadlines extended, orders wait in the log; optional secondary PSP. Users wait rather than fail, so the reservation SLO is unaffected |
| **One payment method degraded** (for example UPI at one bank) | Per-method breaker; the client hides or warns on that method; customers switch method inside the same order |
| **Redis failure** | Per-shard replicas, automatic failover, rebuild procedure; inventory isolated from cache workloads |
| **Kafka broker loss** | RF 3, `min.insync.replicas=2` tolerates one broker with no data loss |
| **PostgreSQL failover** | Workers pause and resume; user-facing reserve path does not depend on PostgreSQL |
| **AZ loss** | N+1 across three AZs; pre-scaled so two AZs carry peak |
| **Region loss** | Standby region and rehearsed failover |
| **Turnstile outage** | Only new sign-ins and signups are affected (fail closed). Turnstile is not called after sign-in; signed-in customers queue, reserve and pay as normal |
| **Auth service or rate-limit store outage** | Local token verification, purchase grace, and per-route fail-open or fail-closed rules (3.5). Neither is a dependency of reserve |
| **CDN / edge provider outage** | Secondary CDN with DNS-level failover for the largest drops; waiting-room state is in signed client tokens, so it survives a provider switch |
| **Overload** | Waiting room, load shedding, retry budgets — overload produces queueing at the edge, not errors at the origin |
| **Our own mistakes during a drop** | Kill switches, runbook, game days (doc 4) |

Design choices that make the number reachable:

- **The reserve path has two hard dependencies**: the gateway and Redis. Fewer dependencies means higher composite availability. Authentication and rate limiting add none: tokens and device proofs are verified inside the gateway process, and the reserve rate limit is counted in the same Redis script that takes the units.
- **Waiting is not failing.** A user in the queue, or seeing "confirming your order", is inside the SLO. Only errors and slow responses on valid, admitted requests spend the budget.
- **Static stability.** The data plane keeps working when the control plane (autoscaler, deploy system, config service) is down: capacity is already provisioned, tokens are verified locally, last-known config is cached.
