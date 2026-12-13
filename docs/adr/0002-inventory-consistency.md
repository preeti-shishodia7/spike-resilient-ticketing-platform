# ADR-0002: Strongly consistent inventory in a single home region per event

- **Status:** Proposed
- **Trade-off:** strong consistency of inventory vs. availability and latency under partition

## Context

Users are in multiple regions; inventory for a hot item is a single pool of 50K units. "No double-sell" is a strict guarantee. Under a network partition we cannot have both a guarantee that no unit is sold twice and the ability for every region to keep selling the same pool.

Within a region there is a second, smaller version of the same question: the fast store (Redis) replicates asynchronously and can lose recent writes on failover.

## Options

| Option | Partition behaviour | Latency | Complexity |
|---|---|---|---|
| A. One home region per event; single writer | Regions cut off from home cannot reserve (they queue) | +120–180 ms for remote users | Low |
| B. Multi-region consensus (globally distributed SQL) on every reserve | Minority side unavailable | Quorum round trip on the hot path | Medium; new database |
| C. Active-active, eventual consistency, compensate after | Always available | Lowest | Oversell possible — violates a strict guarantee |
| D. Split inventory into regional allocations | Each region sells its share | Lowest | Stranded stock; rebalancing logic; hard for seat maps |

## Decision

**Option A for writes, with a two-level guard inside the region.**

1. Each event has one home region. Reserve and checkout for that event are processed only there. Other regions serve the edge, the waiting room and cached reads, and forward writes.
2. Inside the home region, **Redis is the gate and PostgreSQL is the record**:
   - Redis grants holds atomically (Lua) for speed.
   - PostgreSQL makes the final decision with a conditional update on the unit row (`AVAILABLE → RESERVED` for one order) plus a unique index on live order items, `(event_id, unit_id)`. The order database is list-partitioned by `event_id` and a unique index on a partitioned table must include the partition key; a unit is identified by its event and its number, so the index still means "one live order per unit" (doc 2, section 2.6). The update happens **before any payment is requested**; confirmation later moves the same rows `RESERVED → SOLD` ([ADR-0007](0007-authorize-capture-idempotency.md)).
   - Units leave `SOLD` only through the cancellation transaction ([ADR-0009](0009-cancellation-refunds-chargebacks.md)).
3. Read paths (catalog, availability, queue status) are explicitly AP: served stale from the CDN during any partition or origin problem.
4. **Purchase limits follow the same gate-and-record split.**
   - Per account: an account key in Redis, checked inside the reserve script, so the reserve path still touches only Redis. PostgreSQL repeats the check under a per-user lock in the transaction that reserves the units, before any PSP call. Rejected: checking only in PostgreSQL (the customer would be refused after checkout, and holds would be wasted on orders that cannot succeed) and checking only in Redis (wrong after a failover).
   - Per payment instrument: the instrument is known only when the provider reports the result, so the check is in PostgreSQL at that point, before confirmation. A card over its limit is voided (nothing was taken). A single-step payment over its limit is confirmed and flagged for review, because refusing would hold the customer's money for days; this is a judgement.
5. **Seat keys follow the hold, not a clock.** A seat key has an expiry only while its hold is `HELD` (hold TTL + 30 s, as a backstop). The checkout script removes the expiry; from then on the key is deleted only by the order's closing event, and stays for as long as the seat is sold. Rejected: extending the expiry to the payment deadline (it would still lapse during an unresolved payment or an incident extension, and a sold seat would need a third rule). The failover rebuild writes seat keys for held, reserved and sold seats.

## Consequences

**Positive**

- No scenario — Redis failover, regional partition, replayed message — can produce two confirmed orders for one unit.
- The hot path stays a single in-region Redis call.
- Simple mental model: one writer per event.

**Negative**

- Remote users pay cross-region latency on reserve (still inside the 500 ms p99 budget).
- If the home region is unreachable, the sale for that event pauses until failover (RTO ≤ 15 min). Users wait in the queue rather than fail.
- A Redis failover can void a few recently granted holds that had not yet started payment; those users are re-admitted with priority. Customers already paying keep their units, which are `RESERVED` in PostgreSQL, and their open attempt continues; a retry during the rebuild falls back to the read model. The rebuild waits for accepted checkouts to reach PostgreSQL before it computes the pools (doc 2, section 2.4).
- An order that loses the reservation step fails before the PSP is called, so the losing customer is never asked to pay.
- The account key lives in one Redis slot (the user's home bucket). When the units come from another slot, reserve becomes claim → take → confirm: two more round trips, and a lost confirm can briefly allow a second hold, which PostgreSQL then refuses.
- The instrument limit is late by nature: after the bank challenge for cards, and after the sale for single-step methods. It also depends on the provider returning a stable fingerprint, which is an assumption to confirm by contract test.
- A seat key in payment no longer cleans itself up. A lost closing event would leave a seat looking taken; the drift check (doc 4, section 4.5) compares seat keys with PostgreSQL.
- Regional failover is a deliberate, fenced procedure, not instantaneous.

## Revisit when

Measured cross-region latency threatens the reservation SLO, or a single event's write volume outgrows one region. The next step is Option D (regional allocations with a rebalancer) for general-admission stock.
