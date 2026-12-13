# ADR-0011: One order database shared inside the order-core domain, not a database per service

- **Status:** Proposed
- **Topic:** service boundaries and data ownership

## Context

The system is deployed as about twenty small services and workers that scale independently and talk mostly through Kafka ([doc 2, section 2.6](../02-architecture.md#26-which-data-lives-where)). That invites the question a reviewer will ask first: is this microservices, and if so, why do the order workers, the capture workers and the refund workers all write the same PostgreSQL?

The textbook answer is a database per service: an inventory service owning units, an order service owning orders, a payment service owning payment attempts, each with a private store and an API.

The design depends on three transactions that each touch all three of those things ([ADR-0007](0007-authorize-capture-idempotency.md)):

| Transaction | Rows changed together |
|---|---|
| Reserve | Order inserted `PENDING`; units `AVAILABLE → RESERVED`; attempt 1 inserted; purchase-limit check |
| Confirm | Attempt → `AUTHORISED` or `PAID`; units `RESERVED → SOLD`; order → `CONFIRMED`; instrument usage; outbox row |
| Release or cancel | Order → `FAILED` or `CANCELLED`; units → `AVAILABLE`; refund or void row; outbox row |

The last drop charged customers without creating an order because a payment and an order were written in two steps with nothing tying them together.

## Options

| Option | Pros | Cons |
|---|---|---|
| A. Database per service: inventory, orders and payments each own a store and expose an API | Independent schemas and release cycles; a fault in one store is contained; the familiar picture | Confirmation becomes a saga between three of our own services. Every partial outcome (attempt marked paid, units not yet sold; units sold, order not yet confirmed) becomes a state that must be detected and compensated. This is the "charged without an order" class of failure, rebuilt inside our own system |
| B. One order database for orders, units and attempts, written by several deployables of one domain | Each of the three transactions is one local commit; constraints (`one_live_order_per_unit`, `one_active_attempt`, `one_kept_payment`) are enforced by the database across all writers | Schema coupling between those deployables; one database is a shared dependency; migrations must be coordinated |
| C. One deployable owning the database (all order-core work in one process) | No coupling between deployables | Loses the bulkheads: a capture backlog or a refund storm competes with new payments for the same workers and connections |
| D. One database for the whole system, including reservation, catalog and order status | Simplest | This is the previous design: 500K req/s reaching a relational database, and connection exhaustion |

## Decision

**Option B, with the sharing confined to one domain.**

1. **Orders, order items, inventory units, payment attempts, refunds, instrument usage, processed PSP events and the outbox live in one PostgreSQL database**, the order database. The reserve, confirm and release transactions stay single local transactions.
2. **Only the order-core deployables connect to it**: order workers, capture workers, refund workers (writers); the deadline sweeper and outbox relay (which change no order state); the event loader (which only inserts unit rows before a sale). No request-serving service has a connection. The listed cross-domain readers (hold reaper, Redis rebuild, reconciler) use read-only roles.
3. **Other data is not in this database.** The inventory gate owns the inventory Redis cluster, the read side owns the key-value read model (DynamoDB), the catalog domain owns the catalog database. Between domains, changes travel only as Kafka events; the few direct reads and the calls to the payment adapter are listed in doc 2, section 2.6.
4. **The rule for the whole system:** a store has one owning domain; sharing a store is allowed only inside that domain; no deployable writes a store outside its domain.
5. **Inside the order core the coupling is managed, not denied:**
   - one Go module contains every state transition and its SQL; each deployable imports it, so there is one implementation of "confirm" and one of "release";
   - one database role per role with the narrowest grants (capture workers cannot update `inventory_unit`; the sweeper and relay cannot change an order). Capture, refund, sweeper and relay run as roles inside one deployment, each on its own connection pool with its own database role ([ADR-0013](0013-cost-and-idle-capacity.md));
   - conditional updates under the order row lock, plus the partial unique indexes, so a writer with a bug cannot break the invariants;
   - order workers are a separate deployment for bulkheads and scaling, not for team autonomy; the background jobs share one. All are versioned and released as one unit.
6. **Every table in the order database is list-partitioned by `event_id`, and the database is not sharded.** Primary keys and the unique indexes (`one_live_order_per_unit`, `one_active_attempt`, `one_kept_payment` and the rest) all begin with `event_id`, because PostgreSQL requires a unique index on a partitioned table to include the partition key. The event is encoded in the order ID (`<event_id>.<uuid>`) so that every lookup finds its partition. Partitioning is for lifecycle and index size, not write throughput: the write rate is capped by the PSP budget (about 3,700 commits/s at the ceiling, doc 3, section 3.2). An earlier version described hash partitions by `order_id`; under that scheme `one_live_order_per_unit` could not have been created. Detail in doc 3, section 3.2.

## Consequences

**Positive**

- Confirmation is atomic. "Payment succeeded but the order write failed" is solved by retrying one transaction, and there is no state in which our own services disagree about who owns a unit.
- The only saga left is the unavoidable one, with the PSP, and it is already handled (idempotency keys, `UNKNOWN`, reconciler).
- Invariants are database constraints that hold across every writer, which is what the invariant checks in doc 4 rely on. They hold per event: uniqueness across events is not enforced by the database, and nothing needs it except provider payment IDs, which the provider issues once.
- Each worker type still scales and fails separately.

**Negative**

- **Schema coupling.** A change to `orders` or `payment_attempts` affects every order-core deployable. They cannot be released on independent schedules; migrations are expand → migrate → contract and ship for all of them together.
- **One database is a shared dependency.** If it is unavailable, order creation, confirmation, capture and refunds all stop together. This is accepted: the reserve path does not depend on it, commands wait in Kafka, and it has a synchronous standby (RPO 0, RTO ≤ 60 s).
- **Shared capacity.** A heavy query from one worker type can slow the others. Mitigated by per-role connection budgets in PgBouncer, statement and lock timeouts, and keeping analytics and status reads off this database.
- **It does not look like the textbook.** The boundary is a convention enforced by roles and review, not by a network API, so it can erode. The service table in doc 2 and the per-role grants are the guard.
- **One team in practice.** The order core cannot be split between teams with separate release trains without first doing the work in "Revisit when".
- Read-only cross-domain access (reaper, rebuild, reconciler) is still coupling to the schema, even though it cannot corrupt anything.

## Revisit when

- A second team needs to own payments or inventory on its own release cycle. The first step would be to put the order core's transitions behind an internal API, not to split the tables.
- Write volume outgrows one primary. This is not expected: the rate is capped by the PSP budget, and each event is already written on its home region's primary. If it happened, the shard key would be `event_id`, never `order_id`, so that an event's units, orders and attempts stay in one database and the confirm transaction stays local; it is not a split by service.
- Another product needs payment attempts that have no inventory units (then payments has a reason to exist as its own domain).
- A provider offers a block-then-debit flow for every method in the mix ([ADR-0007](0007-authorize-capture-idempotency.md), Option E). With no money taken before confirmation, a saga's worst case becomes a released block instead of a refund, and the cost of splitting falls.
