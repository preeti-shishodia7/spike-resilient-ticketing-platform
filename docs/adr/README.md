# Architecture Decision Records

Format: context → options → decision → consequences. Status is `Proposed` until the proposal is reviewed.

| ADR | Decision | Brief section |
|---|---|---|
| [0001](0001-waiting-room-fairness.md) | Random draw for the pre-queue, approximate FIFO afterwards | 5 — fairness vs. throughput |
| [0002](0002-inventory-consistency.md) | Strongly consistent inventory in one home region per event | 5 — consistency vs. availability |
| [0003](0003-sync-reserve-async-order.md) | Synchronous reservation, asynchronous confirmation | 5 — sync vs. async |
| [0004](0004-prewarm-vs-autoscale.md) | Pre-warm for scheduled drops; waiting room as the safety net | 5 — over-provisioning vs. autoscaling |
| [0005](0005-build-vs-buy.md) | Buy the edge and managed infrastructure; build the core | 5 — build vs. buy |
| [0006](0006-kafka-order-log.md) | Kafka as the order log, keyed by `hold_id` / `order_id` | 2 — async order pipeline |
| [0007](0007-authorize-capture-idempotency.md) | Reserve durably → take payment → confirm → capture, with idempotency keys | 3 — exactly-once effects |
| [0008](0008-customer-action-and-payment-attempts.md) | Customer action (`ACTION_REQUIRED`) as a state; payment attempts under the order | 2, 3 — order pipeline, partial failures |
| [0009](0009-cancellation-refunds-chargebacks.md) | Cancellation, refunds and chargebacks; sold units return only through cancellation | 2 — inventory and order lifecycle |
| [0010](0010-deferred-capture-and-psp-budget.md) | One PSP call budget; deferred low-priority capture; payment recovery on capture failure | 2, 3 — PSP rate limits |
| [0011](0011-shared-order-database.md) | One order database shared inside the order-core domain, not a database per service | 2 — which data lives where |
| [0012](0012-authentication-and-sessions.md) | Authentication and session handling: own sign-in with password and Turnstile, locally verified access tokens bound to a device key, purchase grace, operator access | 2 — edge traffic shaping, rate limiting and bot protection |
| [0013](0013-cost-and-idle-capacity.md) | Cost: capacity between drops sized by schedule; background jobs as roles in one deployment per domain | 3 — autoscaling and warm capacity; cost vs. risk |
