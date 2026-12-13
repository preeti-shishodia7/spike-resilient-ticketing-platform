# 6. Execution Plan

Three phases. Each one is independently shippable, reduces a specific risk, and has an explicit exit gate. The ordering principle: **fix correctness and stop the overload first with the smallest possible change, then replace the core, then add resilience.**

| Phase | Theme | Duration (estimate) | Outcome |
|---|---|---|---|
| v0 | Stop the bleeding | 3–4 weeks | The existing system survives a drop without double-sells or orphan charges |
| v1 | New reservation and order core | 10–12 weeks | Reserve p99 < 500 ms at 10K req/s; asynchronous, idempotent order pipeline with customer action, payment attempts and cancellation |
| v2 | Resilience and efficiency | One quarter | Multi-region, automated scaling, chaos-tested 99.95% |

Durations are planning estimates for a team of roughly 6–8 engineers and should be re-estimated after v0.

## v0 — Stop the bleeding (before the next drop)

No new architecture. Guards are added around the current system.

The contract for the public API is the [OpenAPI specification](api/openapi.yaml). The v0 build takes its conventions for what v0 adds to the existing routes (sign-in before the queue, `429` with `Retry-After`); the routes themselves are built to it from v1.

| Change | Fixes |
|---|---|
| Vendor waiting room and bot protection in front of the site; CDN caching for catalog and availability | 250× load reaching the origin |
| PgBouncer with a hard connection cap; statement and lock timeouts | Connection exhaustion |
| Unique constraint on sold seat/unit; conditional `UPDATE ... WHERE status = 'AVAILABLE'` | Same seat sold twice |
| Mark the seat `RESERVED` for the order in the database **before** calling the PSP, for every payment method; release it on a definite failure | Charged without an order (works for UPI and net banking, where nothing can be voided) |
| Idempotency key on every PSP call, per payment attempt; payment results taken from the PSP webhook or a status query, never from the client's return page | Double charge; orders lost when the customer does not come back from the bank page |
| Hold and payment timers reviewed against real OTP and UPI completion times | Seats released while the customer is still paying |
| Reconciliation job: PSP ledger vs. orders, every few minutes, with automatic void/refund | Anything the above misses |
| Timeouts on every outbound call; retries removed from all but one layer; jittered backoff in clients | Retry storms |
| Kill switches: pause admission, pause sale, pause checkout | Ability to stop safely |
| Sign-in required before the queue; sign-in reminder at T-24 h; the existing login service moved to its own pool and connection budget | Sign-in surge sharing fate with checkout |
| Per-route rate limits at the edge and gateway with the starting values in doc 2, section 2.3; failed-attempt caps per account and IP on sign-in | Scripted retries; password guessing |
| Kill switches and manual cancellations behind named operator accounts with multi-factor authentication, and a log of every use | Unattributable changes during an incident |
| Manual pre-scale checklist and a drop dashboard (funnel, PSP, DB connections, invariants) | Autoscaling lag; blind operation |

**Risks and mitigations**

| Risk | Mitigation |
|---|---|
| Unique constraint fails to apply because duplicates already exist | Clean up first; create the index concurrently; verify on a production copy |
| Reserved seats leak (never released after a failed payment) | Deadline sweeper; reserved-seat age on the dashboard; reconciliation |
| The existing code trusts the client's return from the bank page | Move confirmation to the webhook handler first; keep the return page as a status display only |
| Waiting-room vendor misconfiguration blocks real users | Enable first on small events; bypass switch |
| Hot row still limits throughput | Accepted in v0: the waiting room meters load to what the current database can handle. Sell-out is slower but correct |

**Exit gate:** spike test at forecast peak through the waiting room with zero invariant violations; kill-switch drill passed; one real low-risk drop run successfully.

## v1 — New reservation and order core

| Change | Notes |
|---|---|
| Purchase service with the reserve routes only (the brief's reservation service; Go) with Redis atomic holds, TTL, reaper, bucketing | Replaces the hot row |
| Tokenised inventory: `inventory_unit` rows for all stock | Uniform model for seats and GA |
| Order database list-partitioned by `event_id` from the first release, with the event encoded in the order ID; partitions created by the event loader | The unique indexes are valid on partitioned tables; finished events can be archived. Changing the partition key or the ID format later would mean rewriting every table |
| Kafka order pipeline, order workers, order and payment-attempt state machines, transactional outbox | Decouples PSP from the request path |
| Durable reservation (`RESERVED`) before payment; `ACTION_REQUIRED` with webhook service and deadline sweeper | Card OTP and UPI as the main path; nothing waits for the customer |
| Payment attempts with per-attempt idempotency keys; retry and method switch; `provider` recorded on every attempt | A decline no longer loses the tickets. The provider column is there from the first release, with one value, so a second provider needs no back-fill |
| Resolution limit for unresolved payments; customer cancel during payment (`POST /v1/orders/{order_id}/cancellations`) | No order waits on a provider for hours; a customer can leave without waiting out the window |
| Purchase limits: account key in the reserve script, PostgreSQL check at order creation, instrument check at the payment result | The stated limits are enforced |
| Seat keys without expiry from checkout; rebuild covers seat keys and account keys | Seated events behave like general admission during payment and after a failover |
| One admission, one checkout; re-entry tokens for failures that were not the customer's | Defined behaviour after a failed order |
| Service boundaries as in doc 2, section 2.6: background jobs as roles in one deployment per domain; one database role per order-core role, one shared transition module, no access to the order database from request-serving services | Shared store only inside a domain ([ADR-0011](adr/0011-shared-order-database.md)) |
| Single PSP call budget with priorities; deferred capture; payment recovery, including paying again with no hold | Consistent PSP usage; defined capture-failure outcome |
| Cancellation transaction, refunds table and refund worker, inventory releaser | Fraud and operations cancellations; units return to the pool |
| Signed order receipt and `ACCEPTED` status | No `404` between checkout and order creation |
| Order-status read model and polling/SSE API | Keeps status traffic off PostgreSQL |
| Admission controller linked to inventory, queue age and PSP breaker | Self-regulating flow |
| Checkout, payment routes and order status added to the purchase service, in the same deployment, with reserve, write and status pools | One service to own; split a route out only if a load test shows it slowing the others |
| Order workers with key-ordered concurrency inside a partition (window of 40) and a commit watermark | 1,200 payment starts/s on 64 partitions; a serial consumer reaches about 130 |
| Our own sign-in (user ID, Argon2id password, Turnstile) in the auth service: 15-minute access tokens verified locally at the edge and gateway, rotating refresh tokens, pushed revocation list ([ADR-0012](adr/0012-authentication-and-sessions.md)) | No session lookup on any purchase route; no vendor sign-in cap or SMS on the sign-in spike |
| Device key and request proof; queue, admission and re-entry tokens bound to account and device key | A copied or sold token is useless |
| Purchase grace; `GET /v1/orders` | A purchase in progress survives an expired session; orders are reachable from any device |
| Rate limits per route as designed: reserve and checkout counters in the Redis scripts, others in cache Redis with per-route fail-open or fail-closed rules; address-class scaling at the edge | Rate limiting with no new dependency on the reserve path |
| Mutual TLS between services with per-callee allow-lists; Kafka ACLs, Redis ACL users and database roles per deployable (per role inside the two job deployments) | Service identity matches data ownership |
| Operations API: roles, second approver, `ops.audit` | Controlled and audited operator actions |
| Circuit breakers, bulkheads, retry budgets, concurrency limits, deadline propagation | Fault isolation |
| Drop scheduler: automated pre-warm, drop-mode alerting | Removes manual steps |
| SLOs, burn-rate alerts, streaming invariant checker, tracing through Kafka | Observability |
| Load-test and chaos suite in CI/CD for the release pipeline | Repeatable validation |

**Migration approach (strangler):**

1. **Dark launch / shadow.** The new purchase service runs alongside the old path. Production reserve requests are mirrored to it asynchronously; its results are recorded and compared, never returned to users. The shadow stack uses its own Redis and a PSP stub, so it can never sell or charge.
2. **Dual-run on synthetic events.** Full sell-out tests in production on hidden events.
3. **Per-event cutover.** A flag on each event selects old or new path. Start with small, low-demand events; then medium; then a major drop. An event never switches path mid-sale.
4. **Canary inside an event** for stateless services: 1% → 10% → 50% → 100% with automatic rollback on SLO burn.
5. **Retire** the old path after two major drops on the new one.

**Risks and mitigations**

| Risk | Mitigation |
|---|---|
| Redis and PostgreSQL inventory disagree | PostgreSQL is the arbiter; drift reconciliation; rebuild procedure tested in chaos runs |
| New asynchronous UX confuses users ("am I confirmed?") | Clear held / complete your payment / confirming / confirmed states; held tickets visible in the wallet immediately; email on confirmation |
| Webhooks late or lost during a drop | Sweeper status queries inside the PSP budget; webhook service in its own bulkhead; tested with dropped webhooks |
| Long-lived holds stretch the sale and annoy queued users | `ALL_HELD` messaging; admission tied to free stock; timers tuned from measured completion times |
| Extra payments through retries | One active attempt, one kept payment (database indexes); automatic reversal; `payment.retry.disable` switch |
| Consumer bugs cause duplicate processing | Idempotent transitions; targeted crash-injection tests at every step |
| Team new to operating Kafka | Managed service; runbooks; game day before first real use |
| The concurrent consumer commits past unfinished work, or breaks per-key order | Offset and ordering properties tested with kill and rebalance injection before any real payment; handlers stay idempotent, so the failure mode is duplicates, not loss |
| PSP call latency differs from the 500 ms assumed (A13) | Measured in the sandbox in v0; the window is a setting; above a mean of about 2.1 s admission slows by itself |
| Migrating existing accounts and sessions to the new auth service | Migrate accounts ahead of time; legacy password hashes upgraded to Argon2id at the next sign-in (assumes the existing login uses passwords); accept old sessions in parallel for one refresh-token lifetime; never cut over inside a freeze |
| Rate limits tuned wrongly: honest customers refused, or abusers not | Every limit ships in `observe` mode first; false-positive panel; `ratelimit.scale` and `ratelimit.mode` switches; numbers set from the load test |
| Device key lost (browser data cleared) mid-queue | Sign in again and re-join: same position, new key. Covered in the load test |
| Auth service cannot hash passwords at the sign-in rate on the day | Sized at ~100 cores for the 2,000/s cap (doc 8) and proven in the sign-in-surge test; early sign-in reminders and pre-registration; joining anywhere before T-0 enters the draw |
| Two code paths during migration | Time-boxed; per-event flag; shared reconciliation covers both |
| Several workers write one database and drift apart (schema coupling) | One Go module holds every transition; per-role grants; expand → migrate → contract migrations released for all order-core deployables together |
| Resolution limit too short for a provider that resolves slowly: refunds instead of tickets | Per-event setting; tuned from the measured time-to-answer; `PAYMENT_UNRESOLVED` rate on the dashboard |
| Provider gives no usable instrument fingerprint | Contract test per provider and method; `limit.instrument.mode` can be set to flag-only; the account limit does not depend on it |

**Exit gate:** spike, sell-out, soak, slow-humans, retry-and-switch, post-drop and chaos profiles pass at **1.5× forecast peak**; reserve p99 < 500 ms at 10K req/s and the stress test reaches 20K req/s before shedding; zero invariant violations across all runs including Redis-failover (general admission and seated), worker-crash, dropped-webhook, late-success, never-resolved-payment and cancel-during-challenge injections; no account above its purchase limit; sign-in-surge and rate-limit profiles pass with reserve p99 unchanged and under 1% of honest customers receiving a `429`; token replay from another account or device refused in every case; every kept payment has a confirmed order and every reversal completes; game day completed; one medium real drop completed on the new path.

## v2 — Resilience and efficiency

| Change | Notes |
|---|---|
| Second region as warm standby; home-region routing; rehearsed regional failover | RPO ≤ 5 s, RTO ≤ 15 min. Sized as the home region's current schedule: baseline between drops, drop size from T-3 days |
| Autoscaling on leading signals; warm pool and placeholder pods in the drop window only | Handles unscheduled spikes without manual action: 5× headroom, then the waiting room while nodes arrive |
| Waiting-room auto-activation on anomaly for any event | Viral and bot-driven spikes |
| Secondary PSP with failover | Removes the largest single external dependency |
| Chargeback handling (`DISPUTED`), evidence export, authenticate-first variant where the PSP supports it | Completes the payment lifecycle; faster confirmation for some methods |
| Customer-initiated cancellation or resale, if the product wants it | Uses the v1 cancellation path |
| Regular chaos programme and quarterly game days | Keeps the guarantees true over time |
| Schedule-based sizing of Redis and the standby region; spot capacity for degradable drop-time pods only; cost per drop reported after each sale ([ADR-0013](adr/0013-cost-and-idle-capacity.md)) | Removes capacity that sat idle between drops |
| Evaluate: in-house waiting room; regional inventory allocations | Only if vendor cost or cross-region latency justify it ([ADR-0005](adr/0005-build-vs-buy.md), [ADR-0002](adr/0002-inventory-consistency.md)) |
| Post-sale fraud and bot analytics feeding admission policy | Fairness |
| User and session store and signing keys replicated to the standby region | Customers stay signed in across a failover |
| Just-in-time operator roles for the drop window; audit review automated | Least privilege outside drops |

**Risks and mitigations**

| Risk | Mitigation |
|---|---|
| Failover causes split-brain on inventory | Fencing; single-writer rule per event; one-command, human-approved procedure; rehearsed monthly |
| Autoscaling misbehaves during a drop | Scheduled pre-warm stays as the primary mechanism; scale-in disabled in drop mode; manual override |
| Secondary PSP has different semantics (customer-action flows, expiry, cancellation, idempotency) | Adapter contract tests per method; a small steady share of traffic kept on the secondary so the path is always exercised. An attempt never moves between PSPs (`payment_attempts.provider`, in place since v1); a retry may use the other one. Webhook paths, status queries, captures, refunds and reconciliation are all per provider (doc 7, section 7.1) |

**Exit gate:** regional failover drill within RTO with zero invariant violations; unscheduled-spike test passes with no human action; 2× forecast peak sustained; three consecutive months at or above 99.95%.

## Validation techniques used in every phase

| Technique | How it is applied | What it catches |
|---|---|---|
| **Shadow traffic** | Mirror production requests to the new component; compare outputs and latency offline; side effects stubbed | Behavioural differences and performance under real request shapes, at zero user risk |
| **Canary release** | Progressive percentage by traffic for stateless services; progressive by event size for stateful changes; automated analysis against SLO burn and invariants; automatic rollback | Regressions that only appear with real users |
| **Load tests** | Spike, stress, soak and sell-out profiles on a production-identical stack (doc 4) | Capacity limits, leaks, queueing behaviour |
| **Chaos experiments** | Dependency failure injection during load | Whether the fault-tolerance design actually works |
| **Game day** | Team runs a simulated drop with injected failures using the real runbook | Gaps in people, process and tooling |
| **Invariant gate** | Oversell, duplicate charge and orphan-charge checks after every test and every real drop | Correctness regressions — any violation blocks the next phase |

**Code quality gates**, for all Go code from v0; CI fails the build when any is broken:

- Unit test coverage of at least 80% per service; a change that takes a service below 80% fails the build.
- `golangci-lint` passes with zero findings.
- No `//nolint` directives anywhere; CI fails if one is present. A rule that does not fit is changed in the shared lint configuration, by review, not silenced in the code.

## Timeline against the next big drop

| When | Milestone |
|---|---|
| T-8 weeks | Phase scope frozen for this drop; anything not ready stays behind its flag |
| T-4 weeks | Full load + chaos suite on the release candidate |
| T-2 weeks | Game day |
| T-1 week | Kill-switch drill; failover rehearsal (v2) |
| T-3 days | Redis (home and standby) resized to drop size while idle; standby region scaled to drop size |
| T-2 days | Final spike test at 1.5× forecast, on the drop-size stores |
| T-24 h | Change freeze; sign-in reminder sent to pre-registered and returning customers |
| T-60 min | Redis pools loaded and verified; auth service pre-scaled; war room open; operator roles and second approvers confirmed |
| T-30 min | Capacity pre-warmed; waiting room open; go / no-go |
| T-0 | Random draw; admission begins at 10% and ramps to full over 60 s |
| Sell-out + 60 min | All card captures complete (target: within 60 min of each confirmation) |
| T+2 h | Freeze lifted; stateless scale-in; warm pool released |
| T+24 h | Redis and the standby region back to baseline size, once no hold or unresolved payment remains and the reconciler is clean |
| T+48 h | Reconciliation signed off; review held; actions filed |

A phase that misses its exit gate does not ship for that drop. The previous phase, which has already been proven on a real drop, remains in service.
