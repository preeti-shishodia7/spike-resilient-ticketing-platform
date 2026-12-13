# High-Level Design — diagram and walkthrough

| File | Purpose |
|---|---|
| [`hld.drawio`](hld.drawio) | Source. Open with [draw.io / diagrams.net](https://app.diagrams.net) (desktop or web) |
| [`hld.png`](hld.png) | Export for reading in the browser |
| [`hld.pdf`](hld.pdf) | Vector export for printing or zooming |

Re-export after editing the source:

```sh
drawio -x -f png -s 2 -b 20 -o docs/diagrams/hld.png docs/diagrams/hld.drawio
drawio -x -f pdf --crop     -o docs/diagrams/hld.pdf docs/diagrams/hld.drawio
```

(On macOS the binary is `/Applications/draw.io.app/Contents/MacOS/draw.io`.)

![High-level design](hld.png)

## How to read it

The legend on the image explains colours, dashed failure-boundary frames, tinted domains and line styles, and prints the numbered request flow. Two points it does not spell out:

- **Load shrinks left to right:** 500K+ req/s at the edge → at most 10K req/s of reservations → at most 1,200 payment starts/s (1,600 PSP calls/s).
- **The purchase service is one deployment** with three request pools (reserve, writes, status), each listing its routes. It contains what the brief calls the reservation service. The full service table is in [doc 2, section 2.6](../02-architecture.md#26-which-data-lives-where).

## Walkthrough (numbers match the diagram)

What each step does is in the legend; this table gives why.

| Step | | Why it is built this way |
|---|---|---|
| **0** | Sign-in before the queue | The edge verifies the token with the auth service's public key (pushed with the revocation list), so only sign-in and refresh reach the auth service. A sign-in surge or outage cannot reach reserve or checkout |
| **1** | Edge checks, in order | The edge has effectively unlimited capacity and is the only place a 250× spike can be absorbed without pre-scaling. Admitted traffic reaches the gateway through a pre-warmed, multi-AZ regional L7 load balancer |
| **2** | Reads from the CDN | 490K of the 500K req/s are reads. Cache misses (under 5%) read a snapshot the aggregator rewrites every 500 ms; they never reach a database |
| **3** | Metered admission | Converts unbounded demand into a bounded flow; origin capacity becomes a decision, not a reaction. The admission controller slows or stops when the PSP breaker opens or the order queue ages |
| **4** | Gateway checks | Access token, device proof and admission token verified locally and matched to one account and device key; per-identity and per-route limits; shedding by priority. Rejects cheaply before any stateful work |
| **5** | Atomic hold in Redis | One Lua script: idempotency key, purchase limit, unit IDs, 5-minute hold with a price snapshot, stream outbox. No check-then-act race. This is the whole synchronous path, hence p99 < 500 ms |
| **6** | Checkout: hold → `IN_PAYMENT` | A hold is not released by a timer while its payment may still succeed; the only time bound is the resolution limit, 15 minutes past the payment deadline. The write pool also takes payment retries and cancellations |
| **7** | Command to Kafka, `202` | Decouples the user from the PSP. Keying by `hold_id` spreads one hot event over all partitions; the `202` carries a signed receipt |
| **8** | Order + units `RESERVED` | Ownership is decided before any money is requested; an order that loses here never reaches the PSP. Up to 40 messages per partition in flight, in order per key |
| **9** | Start payment, park on customer action | Nothing waits for a customer typing an OTP; webhooks resume the attempt in a separate consumer group, so a slow PSP cannot delay confirmations. Breaker, priority token bucket and per-attempt idempotency key: a retry can never create a second kept payment |
| **10** | Units `SOLD`, order `CONFIRMED` | The transaction cannot lose the units, so a successful payment can always be confirmed |
| **11** | Outbox → consumers | State change and event are atomic; consumers are independent |
| **12** | Status from the read model | Status traffic stays off PostgreSQL; this channel is never shed for orders in payment |

## Data stores, queues and caches on the diagram

| Component | Role | Loss tolerance |
|---|---|---|
| CDN cache | Catalog, availability, queue status, `sold_out` flag | Fully rebuildable |
| Redis Cluster (inventory) | Unit pools, seat keys, account keys, holds (`HELD`, `IN_PAYMENT`), idempotency responses, stream outbox. | Rebuilt from PostgreSQL and the hold log after a failover. The most recent `HELD` holds may be lost; units of orders in payment are `RESERVED` in PostgreSQL and never return to a pool |
| Kafka | Hold events, checkout and payment-attempt commands, payment events (webhooks), order events | RF 3, `acks=all`; no loss on a broker or AZ failure |
| PostgreSQL | Units (`AVAILABLE` / `RESERVED` / `SOLD`), orders, payment attempts, refunds, outbox — the system of record ([ADR-0011](../adr/0011-shared-order-database.md)) | Synchronous standby in a second AZ (RPO 0); asynchronous replica in Region B (RPO ≤ 5 s) |
| Order-status read model | Projection of order events | Rebuildable from Kafka |
| Analytics store | Funnel and finance reporting | Rebuildable from Kafka |

## Failure boundaries

| Boundary | If it fails | Containment |
|---|---|---|
| **1 — Edge / CDN** | Users cannot reach the site | Secondary CDN via DNS for major drops; queue position is a signed token on the client and survives the switch |
| **2 — Home region** | AZ loss: automatic, ≤ 60 s. Region loss: admissions freeze, users wait at the edge | Three AZs sized to run on two; bulkheads between browse, reserve, checkout and workers; rehearsed failover to Region B |
| **3 — PSP** | Payments slow or failing | Circuit breaker opens (per method), admissions pause, payment deadlines are extended, orders wait in Kafka. The reservation path is unaffected |
| **4 — Standby region** | No user impact | Used only on failover; sized as the home region's current schedule (baseline between drops, drop size from T-3 days to T+24 h); RPO ≤ 5 s, RTO ≤ 15 min, PSP ledger reconciliation closes the gap |

Each green box is its own deployment with its own pools (bulkhead). Redis for inventory is separate from Redis for caching.

## Who writes which store

| Store | Written by (domain) | Deployables |
|---|---|---|
| Redis (inventory) | Inventory gate | Purchase service; inventory jobs (hold reaper, inventory releaser, hold-stream relay) |
| PostgreSQL (order database) | Order core | Order workers; the capture and refund roles of order-core jobs. The deadline sweeper and outbox relay connect but change no order state |
| Read model | Read side | Read-model projector. The purchase service only reads it (a listed cross-domain read) |
| Kafka topics | One producing domain each, except `payment.events` (webhook service, sweeper, reconciler) | — |
| User and session store (DynamoDB on-demand) | Identity | Auth service. Passwords are stored only as Argon2id hashes |
| Flag store and audit log (not drawn) | Operations | Operations API |
| None | PSP integration, assurance | Payment adapter, webhook service; reconciler, invariant checker |

A store is shared only inside its domain; no service writes another domain's store.

## Drawing notes

Simplifications that keep the image readable:

| On the image | In the design |
|---|---|
| The inventory jobs and order-core jobs boxes list several roles | Each box is one deployment; each role has its own pool and database role inside it. The reconciler and invariant checker box is two deployments (service table, doc 2, section 2.6) |
| The gateway, admission controller, operations API and assurance jobs have no tint | Gateway and admission controller belong to edge and admission, whose store is at the edge; operations and assurance are named in their boxes |
| The catalog database and the cache Redis are not drawn | They are in the store table of doc 2, section 2.6 |
| Turnstile has one line, from the auth service; the flag store and the audit log are not drawn | Turnstile is called only at signup and sign-in, never after; operators reach the operations API from the internal network (doc 8) |
| Rate limits appear only as a line in the gateway and edge boxes | Every route's limit, key and failure rule is in doc 2, section 2.3 |
| Steps 8 and 10 share one arrow from the order workers to PostgreSQL | They are two transactions, before and after the payment, by the checkout and payment-result workers |
