# ADR-0004: Pre-warm for scheduled drops; the waiting room, not autoscaling, is the safety net

- **Status:** Proposed
- **Trade-off:** over-provisioning for peak vs. autoscaling lag (cost vs. risk)

## Context

Traffic rises 250× in 30 seconds. Reactive autoscaling takes 1–7 minutes end to end (metric collection, stabilisation, pod start, node provisioning). Holding peak capacity permanently would leave a very large fleet idle more than 99% of the time. Some spikes are scheduled; others are not.

## Options

| Option | Cost | Risk |
|---|---|---|
| A. Permanent peak provisioning | Highest | Lowest |
| B. Reactive autoscaling only | Lowest | Highest — capacity arrives after the failure |
| C. Scheduled pre-warm + standing headroom + edge buffering | Peak capacity for ~2 h per drop, plus modest headroom | Low |
| D. Fully serverless origin | Pay per use | Cold starts and concurrency quotas at this ramp; connection management to Redis/PostgreSQL |

## Decision

**Option C.**

1. **Reduce what must scale.** The edge and waiting room absorb more than 95% of requests. The origin is sized for the admission budget (≈ 25K read req/s, ≈ 10K reserve req/s), not for 500K req/s.
2. **Scheduled drops:** a drop scheduler scales every tier to planned peak at T-30 min, verifies readiness, and blocks scale-in until T+60 min.
3. **Unscheduled spikes:** 5× standing headroom on the request path (it must exceed the 3× at which the waiting room activates); the waiting room activates automatically on anomaly; the admission rate follows ready capacity. The warm node pool exists only around a scheduled drop ([ADR-0013](0013-cost-and-idle-capacity.md)); between drops, more capacity arrives at node-provisioning speed while users queue.
4. **Autoscaling** uses leading signals (waiting-room size, edge RPS, in-flight requests, queue age). CPU is a backstop only.
5. **Stateful stores** (Redis, Kafka partitions, PostgreSQL) are sized in advance and never resized during a drop. "In advance" means by schedule for Redis (drop size from T-3 days), not permanently (ADR-0013).

## Consequences

**Positive**

- Survival in the first 30 seconds does not depend on anything scaling.
- Peak cost is paid for hours, not permanently.
- An unscheduled spike degrades to "users wait in a queue for a minute", not to an outage.

**Negative**

- Standing 5× headroom has a continuous cost (small in absolute terms at a 2K req/s baseline).
- Requires a reliable drop calendar and demand forecast; an under-forecast shows up as a longer queue.
- Dependence on the edge provider's capacity and correctness.
- PostgreSQL stays over-provisioned relative to the daily baseline; Redis is no longer (ADR-0013).
- An unscheduled spike between drops waits for new nodes, so its queue is longer than under a permanent warm pool.

## Revisit when

Drops become so frequent that pre-warmed windows overlap for most of the day (then a larger permanent fleet is cheaper), or unscheduled spikes regularly exceed the standing headroom.
