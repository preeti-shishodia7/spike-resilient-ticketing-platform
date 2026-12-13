# ADR-0013: Cost — capacity between drops follows the schedule; background jobs share a deployment

- **Status:** Proposed
- **Trade-off:** cost vs. risk between drops; isolation vs. number of deployments

## Context

[ADR-0004](0004-prewarm-vs-autoscale.md) settled peak capacity: pre-warm for a scheduled drop, and let the waiting room, not autoscaling, protect against what cannot be predicted. It left three things at drop size all year: a warm node pool, a Redis cluster "always sized for one large drop", and a standby region described only as "warm". The service split ([ADR-0011](0011-shared-order-database.md)) also gave each of seven low-traffic background jobs its own deployment, each needing at least two replicas for availability.

A large drop lasts hours. Everything held for it between drops is idle for most of the year. No strict guarantee and no part of the reservation SLO may be weakened to remove it.

No prices are used in this ADR except the edge list prices below, which are an example to check against a quote. The cost view and its ranking are in [doc 5, section 5.7](../05-tradeoffs.md#57-cost-view).

## Options

### Capacity between drops

| Option | Cost | Risk |
|---|---|---|
| A. Keep everything at drop size | Highest | Lowest |
| B. Size by the drop schedule; keep only what protects the seconds before the waiting room activates, and what cannot be resized safely | Lower | An unscheduled spike queues longer; a missed resize lowers the admission rate |
| C. As B, and shrink the standby region below the baseline between drops (data replicas only) | Lowest | Regional RTO between drops grows beyond 15 minutes |

### Background jobs

| Option | Pros | Cons |
|---|---|---|
| D. One deployment per job (seven) | Process isolation; a database role per process | Fourteen or more mostly idle replicas; seven things to release and watch |
| E. One deployment per domain, jobs as internal roles (two) | Five fewer deployments; one release | Shared CPU, memory and crash radius; database roles no longer separated by a process boundary |
| F. Fold the jobs into the order workers | Fewest deployments | A capture backlog or a job fault lands in the payment path's bulkhead |

## Decision

**B and E.**

### Capacity

| Item | Decision | Why |
|---|---|---|
| 5× standing headroom on the request path | **Keep**, for the gateway, reservation and checkout only | It covers the time before the waiting room activates, so it must exceed the activation trigger (3× the rolling baseline). The baseline fleet is small, so the cost is small (a judgement) |
| Warm node pool and placeholder pods | **Reduce**: T-60 min to T+2 h only | They paid a second time for the risk the waiting room already covers |
| Inventory Redis | **Reduce**: baseline size; drop size from T-3 days to T+24 h | Resharding is unsafe under load, not while idle. T-3 days puts the final spike test on the drop-size cluster |
| Standby region | **Reduce to the home region's current size**, never below baseline | Keeps the 15-minute RTO at any time. Option C is rejected because it does not |
| Kafka brokers | **Keep** | Three brokers are the floor for replication factor 3, and the drop's message rate is expected to fit them (a judgement, to confirm in the load test). If more are needed they follow the T-3 day schedule |
| PostgreSQL | **Keep** at drop size | A resize is a failover. It is the largest idle item accepted |
| Drop-time pods | **Spot** for services that already degrade safely (catalog and availability, notifications, analytics consumers, load generators). **On-demand** for everything on the reserve, checkout, payment and order-status paths | A reclaim must never be able to cost a reservation or a payment |

The rule behind the table: **the waiting room absorbs what is not provisioned, so standing capacity is needed only for the seconds before it activates.** For an unscheduled event between drops, the admission rate is capped at what the baseline Redis cluster and the ready pods have been measured to serve.

### Edge cost (example: Cloudflare list prices, 2026; to be replaced by a quote)

| Plan | Price | What it gives this design |
|---|---|---|
| Pro / Business | ~$20–25 / ~$200–250 per month | WAF managed rules, Super Bot Fight Mode, basic rate limiting; Business adds one basic waiting room. Enough for baseline traffic, not for a drop |
| Enterprise | Custom annual contract | Bot Management with per-request scores, advanced rate limiting, Waiting Room Advanced (scheduled events, queue order). **Required** for 10M queued users and 500K+ req/s |

Turnstile (the challenge widget) is free on every plan. The Enterprise contract is a fixed yearly cost, so it belongs with the always-on items, not the per-drop ones; negotiate it by drop or by peak, as in [doc 5, section 5.7](../05-tradeoffs.md#57-cost-view).

### Background jobs

1. Two deployments replace seven: **inventory jobs** (hold reaper, inventory releaser, hold-stream relay) and **order-core jobs** (deadline sweeper, capture workers, refund workers, outbox relay).
2. **Order workers and the payment adapter stay separate.** They are the payment path and its bulkhead.
3. Each role keeps its own worker pool, connection pool, database role, PgBouncer budget, metrics and on/off flag. A panic restarts the role, not the process.
4. At least two replicas in different AZs. Leader roles hold leases; the others run on every replica.
5. The same image can run any subset of roles (`JOB_ROLES`), so a role can be split out again by configuration.

### Customer-facing services

The reservation service, checkout API and order status API are one **purchase service**: one deployment serving every purchase route, scaled horizontally, with three request pools (reserve, writes, status). A route gets its own deployment only when its processing is heavy enough to slow the others; none does ([doc 2, section 2.6](../02-architecture.md#26-which-data-lives-where)). The saving is in what has to be built, tested and owned more than in compute: the pods were already sized by traffic.

## Consequences

**Positive**

- Nothing is held at drop size outside about four days per drop, except PostgreSQL.
- The sizing now matches the stated position: the waiting room is the safety mechanism, not spare capacity.
- Five fewer deployments to release, scale and watch.
- No strict guarantee depends on any of this: the guarantees are enforced in PostgreSQL and in the Redis scripts, and the reservation SLO is measured on admitted requests, which are admitted only at the rate ready capacity can serve.

**Negative**

- **An unscheduled spike between drops queues longer.** Beyond the 5× headroom, capacity arrives at node-provisioning speed (minutes; to be measured), not from a warm pool.
- **A resize is now on the path to a drop.** If the Redis or standby resize at T-3 days fails or is missed, the drop runs at a lower admission rate or T-0 moves. A drop announced with less than three days' notice has the same problem.
- **Resizing Redis back** moves keys while ordinary events are on sale. It is done at low traffic and can be postponed.
- **The standby is at baseline size between drops.** A region loss followed at once by an unscheduled spike is served at baseline until the standby scales.
- **Job roles share a release and a crash radius.** An out-of-memory kill or a deadlock in one role stops every role on that replica. A stalled outbox relay delays order status and the return of units; a stalled sweeper delays timeouts. These are delays, not wrong outcomes.
- **Database roles become per-role connections inside one process.** One workload identity can obtain all of a deployment's credentials, so the narrow grants protect against a bug in a role, not against a compromised process. The same holds for the Kafka principal and the Redis ACL user, which carry the union of their roles' rights.
- **The purchase service is one failure unit and one identity.** Reserve, checkout and status ship and fail together; request pools guard against saturation but not against a crash, and one identity holds the Redis, Kafka and read-model credentials.
- **Spot capacity can be reclaimed mid-sale.** Limited to services whose loss is already a tested degradation.

## Revisit when

- Large drops become frequent enough that the drop-size windows overlap for most of the month (then permanent sizing is cheaper and simpler).
- Unscheduled spikes are common, or measured node-provisioning time makes their queue unacceptably long (then restore a small permanent warm pool).
- A job role causes an incident through the shared process, or needs to scale very differently from its neighbours (then split it out with `JOB_ROLES`).
- PostgreSQL's idle cost becomes the largest line on the bill (then schedule its size too, with a planned failover at T-3 days).
