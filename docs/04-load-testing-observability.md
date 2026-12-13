# 4. Load Testing & Observability

## 4.1 Load testing plan

### Environment and tooling

| Item | Choice |
|---|---|
| Where | A production-identical stack in the production account and regions, on a synthetic event that real users cannot see. Staging is too small to reveal connection, quota and network limits |
| Load generators | k6 (distributed) from at least three geographic regions, through the real CDN and WAF with an allow-listed test identity |
| User model | Realistic journey: sign in or refresh (30% / 70%) → browse → join queue → poll → reserve → checkout → poll order status → **complete the bank challenge** → confirmed, with think time, abandonment (20% before checkout), a payment mix (60% UPI through Intent and QR, 30% card, 10% other), challenge time of 30–90 s, 25% first-attempt failure with retry or method switch (deliberately conservative; a second run uses 10–15%), and a bot-like cohort |
| PSP | Provider sandbox for functional runs; a **PSP simulator** for volume, with configurable latency, error rate, rate limiting, timeouts, payments that stay pending for hours, instrument fingerprints, a second provider identity with its own webhook secret, `action_required` responses for card challenge, UPI Intent, UPI QR and legacy Collect, close-payment requests that succeed, fail or race with an approval, webhook delay / loss / duplication / reordering, late success after expiry, capture declines and refund failures |
| Data | 50K-unit synthetic event; 10M synthetic accounts |
| Pass gate | Every run ends with the invariant checks in 4.5. **A run with one oversold unit or one unmatched charge fails, whatever the latency looked like** |

### Profiles

| Profile | Shape | What it proves |
|---|---|---|
| **Spike** | 2K → 500K req/s in 30 s, hold 15 min, drop to baseline in 60 s | Edge absorbs the ramp; origin stays inside its admission budget; p99 < 500 ms on reserve; clean recovery with no retry echo |
| **Double spike** | Two spikes 5 min apart | No leftover state (stuck holds, lag, open breakers) from the first |
| **Stress** | Reserve path stepped 10K → 20K → 40K req/s until it breaks | Where the limit is, which component fails first, and that it fails by shedding, not collapsing |
| **Soak** | 3× baseline for 8–12 h, with a drop every hour | Leaks: memory, connections, goroutines, Redis keys without TTL, outbox growth |
| **Sell-out** | 10M users, 50K units, run to completion | End-to-end correctness; time to sell out; behaviour of the `sold_out` path and of late hold expiry |
| **Unscheduled** | Spike on an event with no pre-warming, between drops: no warm pool, Redis at baseline size | Waiting room auto-activation time; origin stays inside the 5× headroom until nodes arrive; time for new nodes; admitted-request SLO holds while the queue grows; the admission cap for the baseline Redis cluster (this test sets it) |
| **Bot** | 30% of traffic scripted, no think time, many accounts per IP | Share of inventory obtained by bots; cost to legitimate users |
| **Sign-in surge** | 3M full sign-ins and 7M refreshes in the 30 min before T-0, with the global sign-in cap at 2,000/s and the Turnstile stub then slowed to time out | Sign-in sheds on its own bulkhead; reserve and checkout latency do not move; everyone who joined before T-0 enters the draw; auth service holds 2,000 password hashes/s and 20,000 refreshes/s |
| **Rate limits, honest and hostile** | 50K simulated customers behind 20 carrier addresses; a scripted farm on datacentre addresses; clients that ignore `poll_after` and `Retry-After`; one account hammering reserve | Share of honest customers who receive a `429` or a challenge (target: under 1% a `429`, starting value); the farm is held to the limits; every route returns the documented status and `Retry-After`; tune each number in doc 2, section 2.3 from the result |
| **Slow humans** | Every customer takes 3–5 min on the challenge; 40% abandon it | Holds live for minutes: admission follows free stock, `ALL_HELD` state behaves, units return and are resold, no worker or connection is held while customers think |
| **Retry and switch** | 50% of first attempts declined; customers retry with another method | Per-attempt keys work; kept payments per order never exceed 1; the payment window is not extended |
| **Post-drop** | Capture backlog of all card orders, plus a batch of fraud cancellations | Captures finish within 60 min at low priority; cancelled units return to the pool and are resold; refunds complete |
| **Order database at 1.5×** | Order workers driven with the PSP simulator at near-zero latency and the adapter's bucket raised, so that PostgreSQL and not the PSP budget is the limit: about 5,600 commits/s of the real transaction mix (1.5 × the 3,700 derived in doc 3, section 3.2) for 15 min, on one event's partitions with a history of archived-size events attached, through PgBouncer at production caps, **synchronous standby on, in a second AZ**. Repeated with the standby slowed | Reports commit latency (mean and p99), PgBouncer client wait time and clients waiting, lock waits and replication lag, per role. Worker lag age stays flat and no PgBouncer queue builds at 1.5×; the measured transaction time replaces assumption A14 and sets the PgBouncer cap; a query that does not prune to one partition shows up as a planning-time outlier |
| **Seated sell-out** | A seated event; every customer takes 6–9 min to pay; other customers keep requesting the same seats | No seat key expires during payment; nobody reaches checkout for a seat that is being paid for; `UNITS_UNAVAILABLE` stays at zero outside failover tests |
| **Purchase limits** | Accounts that try to buy again after a confirmed order; one card used from many accounts; requests that fall over to another bucket | The second reserve is refused in Redis with no PostgreSQL call on the reserve path; no account ends above its limit; cards over the instrument limit are voided, single-step ones flagged |
| **Second turns** | 30% of orders fail or are cancelled by the customer; those customers try to reserve again at once | A spent admission token is refused; they rejoin at the back; returned units go to the queue in order; re-entry tokens appear only for failures that were not the customer's (ours, or a provider that never answered) |

### Dependency failure injection (chaos)

Each experiment is run during a spike, with a written hypothesis and an abort condition.

| Injection | Expected behaviour |
|---|---|
| PSP latency 10 s, then 100% timeouts for 2 min | Breaker opens; admissions pause; payment deadlines extended; no double charge; orders complete after recovery |
| PSP returns `429` at half the contracted rate | Token bucket adapts; queue age rises; admission slows; no errors to users |
| PSP sends duplicate and out-of-order webhooks | Idempotent handling; no state regression |
| PSP webhooks dropped for 5 min | Sweeper status queries resume orders; no order fails for lack of a webhook |
| Late success: PSP reports expired, then success 3 min later | Accepted if the order is still open; otherwise voided or refunded within 5 min |
| Provider never resolves 1% of UPI payments (pending for 2 h, then half succeed) | Orders close as `PAYMENT_UNRESOLVED` at `payment_deadline + 15 min`; units return and are resold; every late success is refunded; none is left open |
| Customer cancels mid-challenge; provider closes it, refuses, reports it already paid, or does not answer | Units are released only on a confirmed "not paid" or a voided card authorisation; an already-paid single-step payment confirms the order; no unit is released while its payment is kept |
| Capture declined for 2% of orders | Orders enter `PAYMENT_RECOVERY`; customers pay again through the same endpoint with no hold present; unpaid ones cancel at `recovery_deadline` and units return |
| `psp.failover` during a drop, with captures and refunds outstanding at the first provider | New attempts go to the second provider; every call about an earlier attempt still goes to its own provider; webhooks from both are applied to the right attempts |
| Refund API failing for 30 min | Refunds queue and retry; orders and units are not blocked |
| Customer approves in the UPI app at the moment "pay another way" closes the attempt | First success wins; the other payment is closed or reversed; one kept payment |
| Simulator forgets idempotency keys after 12 h; a dead-lettered capture and a failed refund are re-driven at 13 h | Handler looks the payment up by reference first; no second capture or refund |
| Kill a Redis primary mid-sale, with checkouts in the queue and customers mid-challenge (general admission and seated) | Failover < 15 s; rebuild drains accepted checkouts first; holds, seat keys and account keys recreated; open attempts complete; retries served from the read model; **zero oversell** and no unit of an accepted checkout returned to the pool |
| Regional failover with 5 s of PostgreSQL commits dropped | PSP-ledger reconciliation re-creates lost reservations and orders before admissions resume; no paid customer loses units |
| Kill 30% of order workers | Rebalance; redelivery; no duplicate captures |
| Kill a worker at each step (after reserve, after start payment, after the payment event, during capture) | Order resumes on redelivery; no duplicate PSP effect; nothing stuck past its deadline |
| Kafka broker loss | No data loss; produce latency within timeout |
| PostgreSQL primary failover | Workers pause < 60 s; reserve path unaffected |
| Fail the outbox relay for 5 min | Status delayed, then catches up; no lost events |
| AZ blackhole | Capacity holds on two AZs; SLO held |
| 200 ms latency and 5% packet loss between services | Timeouts and retry budgets hold; no storm |
| Clock skew on a node | Hold expiry uses Redis server time; unaffected |
| Bad config push (wrong hold TTL) | Canary detects; rollback |
| PSP stub mean latency raised from 500 ms to 2 s, then to 4 s | At 2 s payment starts stay at about 1,200/s (2,560 in flight). At 4 s the workers become the limit, lag age grows and admission slows; no error |
| Order worker killed with its windows full; a rebalance forced during the first wave | Up to 40 messages per partition are processed again; no second charge, no duplicate order; the committed offset never passed an unfinished message |
| Status-poll flood and SSE streams at the per-pod cap on the purchase service; then Kafka and the read model made unavailable | Reserve and writes keep their pools and their latency; new streams fall back to polling; no pod leaves rotation (readiness follows inventory Redis only), so reserve keeps serving while writes or status answer `503` |
| Read model slowed to 1 s | Status degrades with `poll_after`; checkout p99 unchanged (pre-filter skipped); reserve untouched |
| One role in order-core jobs panics in a loop; then the whole process is killed (out of memory) on one replica | The role restarts alone; on the kill, leases move to the other replica within seconds; order status and unit returns are delayed, nothing is wrong; the split-out runbook step works |
| Spot capacity reclaimed during the sale | Only catalog, notification and analytics pods are lost; the CDN serves browse stale; reserve, checkout and order status do not move |
| Region loss between drops (standby at baseline size) | Failover within the 15-minute RTO at baseline load |
| Cache Redis (rate-limit counters) down mid-sale | Reserve and checkout unaffected, limits still enforced by the scripts; order routes fail open; sign-in falls to its stricter local limit; the payment adapter holds the PSP budget on static shares |
| Turnstile down for 10 min during the sale | No effect on signed-in customers; new sign-ins fail closed with "sign-in is busy" and complete after recovery |
| Auth service down for 20 min during the sale | No sign-outs mid-purchase; purchases in progress complete under the purchase grace; no order is lost |
| A valid admission token replayed from another account, and from another device with the seller's access token | Refused at the gateway both times (account mismatch; device proof fails) |
| A session revoked mid-sale; the revocation push then blocked | Refused within seconds when the push works; within the token's life when it does not; lag alert fires |
| Signing key rotated during a test | Both keys accepted; no failed verification |
| Customer returns from the bank with an expired token; closes the browser; signs in on a second device | Order status available under the purchase grace, then under `GET /v1/orders`; a paid order is confirmed in every case |

### Game days

| When | Activity |
|---|---|
| T-4 weeks | Full spike + sell-out + chaos suite on the release candidate |
| T-2 weeks | **Game day**: on-call team runs the drop using the real runbook while a separate "red" team injects two unannounced failures. Scored on detection time, mitigation time and invariant results |
| T-1 week | Regional failover rehearsal; kill-switch drill (every switch pulled and restored) |
| T-2 days | Final spike test at 1.5× forecast; freeze begins at T-24 h |
| After the drop | Blameless review; every surprise becomes a test case or an alert |

## 4.2 Signals that matter

Organised around the questions on-call must answer in seconds.

### "Are users being served?" (symptoms — these page)

| Signal | Why |
|---|---|
| Reservation success rate, split by outcome (`held`, `sold_out`, `rejected_shed`, `error`) | `sold_out` and `shed` are intended outcomes; only `error` is failure |
| Reserve and checkout latency p50 / p99 / p99.9 at the gateway | The SLO |
| Time from checkout to the bank challenge being shown; time from PSP result to `CONFIRMED`, p50 / p99 | The parts of the wait that are ours |
| Customer time on the challenge, by method | Not ours, but it sets hold lifetime and sell-through |
| Error-budget burn rate | How fast we are heading for an SLO miss |

### "Is the flow balanced?" (the funnel)

| Signal | Why |
|---|---|
| Waiting-room size, arrival rate, admission rate, `now_serving` | Demand versus metering |
| **Queue depth and age** per consumer group: checkout workers on `checkout.commands`, payment-result workers on `payment.events` (age of the oldest message, not just lag count) | Checkout age maps to user wait and hold expiry risk; payment-result age delays confirmation of paid orders |
| **Dead-lettered messages per topic** | Any message on the `payment.events` dead-letter topic during a drop pages; on the checkout one it raises a ticket |
| Active holds by state (`HELD`, `IN_PAYMENT`), hold expiry rate, hold-to-order conversion | Health of the reservation step |
| Payment attempts by state and method; success rate per method and per bank; attempts per order | A failing method or bank shows here first |
| Age of the oldest `ACTION_REQUIRED` and `UNKNOWN` attempt; orders closed as `PAYMENT_UNRESOLVED`, by provider and method | Stuck customer actions; a provider that has stopped answering |
| Customer cancels by outcome (released, confirmed instead, waiting); reserves refused by `LIMIT_REACHED` and `ADMISSION_USED`; re-entry tokens issued | The new paths, and an early sign of our own failures (re-entry) or of scripted repeat buying |
| Capture backlog and age; refund backlog and age | Deferred work that must still finish |
| Inventory: available / held / sold, per event | Sell-through and stuck inventory |
| PSP: calls/s against the 1,600 budget by priority class, latency, error and timeout rate, breaker state per method, webhook arrival delay | The ceiling of the system |

### "What is about to break?" (saturation — these warn)

| Signal | Why |
|---|---|
| In-flight requests against the concurrency limit, per service | Leading indicator of shedding |
| Shed rate by priority class | Confirms shedding hits the right traffic |
| Retry rate and retry-budget exhaustion | Early sign of a storm |
| Redis: command latency, CPU per shard, slow scripts, memory, replication lag | Single-threaded per shard; saturation is abrupt |
| PostgreSQL: active connections against the PgBouncer cap, clients waiting, lock wait, replication lag | The previous incident's failure point |
| Kafka: under-replicated partitions, produce latency, rebalance count | Pipeline health |
| Regional load balancer: 5xx rate, healthy targets per AZ, connection count | An AZ dropping out, or the balancer not pre-warmed |
| Pods ready against desired; warm-pool remaining | Scale-out progress |
| CDN edge-served ratio and origin offload | If this drops, the origin is about to see the real spike |
| Checkout workers: calls in flight per partition, windows full, distance between the newest read offset and the committed one; measured mean and p99 of start-payment calls | Whether the workers or the PSP budget is the limit, and whether A13 holds |
| Purchase service: use of the reserve, write and status pools, open SSE streams against the cap | A status surge approaching the point where it would be throttled |
| Cost per drop and per confirmed order, by component (from billing exports, after the sale) | Checks the ranking in doc 5, section 5.7, and shows when a per-user vendor fee has become the largest line |
| Sign-in: rate, success, latency; refresh rate and failures; share of customers already signed in at T-30 min | Whether the audience will be ready at T-0 |
| `429` and challenge rate by route, key type (account, device, IP) and address class; share going to signed-in, good-score customers | Limits that are hitting honest customers (false positives) or missing abusers |
| Token checks failing at the gateway, by reason (expired, bad proof, account or device mismatch, revoked); purchase-grace use; revocation-list lag | Token theft or resale attempts; an auth service problem showing up as grace use |
| Counter-store latency and fallbacks in force | Rate limiting degraded |

### Logs and traces

- **Logs**: structured JSON with `trace_id`, `event_id`, `user_id` (hashed), `hold_id`, `order_id`, `idempotency_key`. Sampled on success under load (1%), always kept for errors and for every state transition of an order.
- **Traces**: OpenTelemetry, propagated through HTTP and Kafka headers so that one trace covers reserve → checkout → worker → PSP → commit. Tail-based sampling keeps all slow and failed traces.
- **Audit trail**: the Kafka log itself; every hold and order transition can be replayed for one `order_id`.

## 4.3 SLIs and SLOs

| SLI | Definition | SLO (30 days) |
|---|---|---|
| Reservation availability | Admitted `POST /v1/events/{event_id}/holds` requests answered without a server error (`held` and `sold_out` are both good) ÷ admitted requests | 99.95% |
| Reservation latency | Admitted reserve requests answered in < 500 ms at the gateway | 99% |
| Checkout acceptance | `POST /v1/orders` on a valid hold answered `202` in < 1 s | 99.95% |
| Challenge delivery | Accepted checkouts whose bank challenge (or result) is available to the client within 5 s | 99% |
| Confirmation after payment | Successful PSP results that reach `CONFIRMED` within 5 s | 99% |
| Order completion | Accepted checkouts that reach `CONFIRMED` or `FAILED` by `payment_deadline + 2 min` | 99.9% (every order by the resolution limit + 2 min: a hard bound, see 4.5) |
| Capture | Card orders captured within 60 min of confirmation | 99.9% |
| Queue liveness | Queue status served successfully in < 1 s | 99.9% |
| Sign-in | Sign-in and refresh requests inside the caller's limits that succeed (a "sign-in is busy" answer within the global cap counts as good) | 99.9% for refresh; 99.5% for full sign-in, which depends on Turnstile |
| Browse availability | Catalog and availability requests served (fresh or stale) | 99.95% |
| Correctness | Oversold units; more than one kept payment per order; a successful payment with neither a confirmed order nor a reversal in progress after 5 min | **0** — a hard invariant, not a budget |

What is deliberately **not** counted as failure: a `429` to a caller over its own rate limit (tracked separately, because one sent to an honest customer is a false positive), users waiting in the queue, `sold_out` and `ALL_HELD` responses, requests rejected for lacking a valid admission token, and payments declined by the bank or abandoned by the customer (tracked per method, because a sudden change is still an incident).

## 4.4 Alerting, and avoiding fatigue during an intentional spike

| Principle | Implementation |
|---|---|
| Page on symptoms, not causes | Pages come from SLO burn and correctness invariants. CPU, pod counts and raw request rate never page |
| Use ratios, not absolutes | "Error ratio > x" is unaffected by a 250× traffic increase; "requests > N" or "queue > N" would fire on every successful drop |
| Multi-window, multi-burn-rate | Page at 14.4× burn over 1 h **and** 5 min; page at 6× over 6 h and 30 min; ticket at 1× over 3 days. The short window stops flapping; the long window stops noise |
| Count intended rejections separately | Shed requests and `sold_out` are labelled and excluded from the error SLI, but graphed |
| **Drop mode** | The drop scheduler sets a flag for T-30 min to T+60 min that (a) switches saturation alerts to drop-calibrated thresholds, (b) silences anomaly detectors that learn from the baseline, (c) routes warnings to the drop war-room channel instead of the pager, (d) leaves SLO-burn and invariant pages untouched |
| Thresholds as age, not depth | "Oldest checkout message > 30 s" rather than "lag > 10,000" |
| One incident, one page | Alerts grouped by event and by dependency; downstream alerts inhibited while an upstream alert (for example PSP breaker open) is firing |
| Every page has a runbook link and an owner | An alert without an action is deleted |
| A dedicated drop dashboard | One screen: funnel, SLO burn, PSP, queue age, invariants, kill-switch state. People watching a dashboard do not need to be paged for things they can see |

## 4.5 Detecting oversell, duplicate charges and stuck reservations

Three layers: prevention (constraints), real-time detection (streams), and reconciliation (independent comparison).

| Problem | Real-time detection (seconds) | Reconciliation (minutes) | Automatic response |
|---|---|---|---|
| **Oversell** | Invariant checker consumes `order.events`: a `unit_id` in two live orders, or `reserved + sold > total` for an event | Every minute: live `order_items` grouped by `unit_id` having count > 1; sold count versus configured capacity | Page immediately; **auto-pause the sale** for that event; later order flagged for refund and re-seating |
| **Extra payment** (double charge) | Checker consumes `payment.events`: more than one successful payment for an `order_id`, or a success on a closed attempt | Every minute during a drop (hourly otherwise): pull PSP transactions by time window and compare with `payment_attempts` — successes with no kept attempt, kept attempts the PSP does not know, amount mismatches | A reversal is requested on `payment.events`; the order worker records it and the refund worker voids or refunds the extra payment; page if the count exceeds a small threshold |
| **Paid, no order** | Successful payment event with no `OrderConfirmed` within 2 min | PSP ledger versus `orders` | Re-drive the confirmation (units are still `RESERVED`). If the order is already closed: void or refund, started within 5 min; notify the customer |
| **Stuck customer action** | Gauge: attempts `ACTION_REQUIRED` past `action_deadline + 60 s`; attempts `UNKNOWN` for more than 2 min | Sweep with PSP status query | Resolve from the PSP answer; warn if the count grows. At the resolution limit the order is closed automatically (`PAYMENT_UNRESOLVED`); page if those closures rise for one provider or method |
| **Stuck reservation** | Gauge: `HELD` holds past `expires_at + 30 s`; `IN_PAYMENT` holds past `payment_deadline + 2 min` whose order has no active attempt; any hold past the resolution limit + 2 min | Sweep comparing Redis holds with order and unit states | Reaper retry; release when PostgreSQL shows no order or a terminal order with units `AVAILABLE`; page if the count grows |
| **Stuck order** | Orders `PENDING` past `payment_deadline + 2 min` with no active attempt; any order `PENDING` past the resolution limit + 2 min; `PAYMENT_RECOVERY` past `recovery_deadline`; a cancel requested more than 2 min ago with no active attempt and the order still open | Same sweep | The sweep publishes the timer event and an order worker fails or cancels the order and releases the units. An order open past the resolution limit should not exist: it pages, because the closer itself has failed |
| **Abandoned attempt not yet answered** | Gauge: `ABANDONED` attempts with no definite provider answer, by age | PSP status query, per provider | Keep querying; refund or void on success; listed in the reconciliation report until answered |
| **Purchase limit exceeded** | Checker consumes `order.events`: units in live orders per `(user, event)` above the limit | Query on `orders`; `instrument_usage` per fingerprint above the limit | Should be zero for accounts; page and flag the orders for review. Instrument breaches on single-step methods are expected and go to the review queue |
| **Seat free in Redis but not in PostgreSQL** | — | Seated events: a `RESERVED` or `SOLD` seat with no seat key, or a seat key with an expiry on an `IN_PAYMENT` hold | Rewrite the key; page if it recurs (a second customer was being sent to checkout for nothing) |
| **Call sent to the wrong provider** | Counter: a PSP call or an applied webhook whose provider differs from `attempt.provider` | Reconciler matches per provider | Should be zero; any occurrence pages |
| **Capture overdue** | Gauge: oldest `AUTHORISED` attempt on a `CONFIRMED` order | — | Warn at 2 h; page at 6 h; hard limit 12 h |
| **Refund not completed** | Gauge: refunds `REQUESTED` or `FAILED` older than 1 h | PSP refund status versus `refunds` | Retry with the same key up to 12 h; then manual queue and page |
| **Key used past its lifetime** | Counter: PSP calls made with an idempotency key first used more than 12 h earlier | — | Should be zero; any occurrence pages, because the PSP may treat it as a new request |
| **Token misuse** | Counter: admission or queue tokens presented with a different account or device key; refresh tokens used twice | — | The request is refused; a reused refresh token ends the session; a rise pages the fraud on-call |
| **Operator action without record** | Checker: a flag change or `ops.commands` message with no matching `ops.audit` entry | Daily comparison of the flag store history with the audit log | Should be zero; any occurrence pages security |
| **Inventory drift** | — | Per event: `pool + HELD (Redis) = AVAILABLE (PostgreSQL)`; `IN_PAYMENT (Redis) = RESERVED`; `AVAILABLE + RESERVED + SOLD = total`; seated: seat keys = `HELD + RESERVED + SOLD`; account keys against live orders per user | Rebuild pools from PostgreSQL when drift is detected and the event is quiescent |

The reconciler is deliberately a **separate codebase path with read-only access to the order tables** and its own PSP credentials, so that a bug in the order pipeline is not repeated in the thing that checks it.

## 4.6 Runbook: live incident during a drop

### Before the drop

- War room staffed from T-60 min: Incident Commander (IC), operations lead, payments lead, communications lead, scribe. Vendor contacts (CDN, PSP, cloud) on a bridge for the largest drops.
- Capacity schedule: Redis (home and standby) and the standby region at drop size since T-3 days, verified by the T-2 day spike test; warm pool and placeholder pods present from T-60 min.
- Sign-in readiness: reminder sent at T-24 h; auth service pre-scaled at T-60 min (password hashing included); Turnstile reachable from every region; no signing-key rotation due inside the freeze.
- Access: everyone in the war room has signed in to the operations console and holds the role they need; second approvers are named for the actions that need one (doc 8).
- Go / no-go checklist at T-30 min: share of expected audience already signed in, capacity pre-warmed, Redis pools loaded and counted, PSP confirmed, flags at defaults, dashboards green, rollback artefacts ready.

### Kill switches and controls

All are feature flags that take effect in under 10 seconds, need no deploy, are tested at the T-1 week drill, and are logged when used. They are set only through the operations API: each needs a role, some need a second approver, and every use is written to the audit trail (doc 8). Switches that stop or slow need one person.

| Switch | Effect | Use when |
|---|---|---|
| `admission.pause` | `now_serving` stops; users wait in the queue | **First move for almost any incident.** Buys time at no correctness cost |
| `admission.rate` | Lower or raise the admission rate | Downstream slow; or capacity proven and queue is long |
| `sale.pause(event)` | Reserve returns "sale paused"; existing holds and payments continue | Suspected oversell or inventory drift |
| `checkout.pause` | No new payments or retries start; holds and payment deadlines are extended | PSP incident; suspected double charge |
| `hold.ttl.extend` | Extend all live holds (and their seat keys), payment and recovery deadlines and customer-action deadlines by N minutes. The resolution limit moves with them | Payment delays not caused by the user |
| `payment.resolution.limit(event)` | Change the resolution limit for an event (default 15 min past the deadline) | A provider is slow to resolve pending payments but is answering; or a long-running sale |
| `order.cancel.pause` | Customer cancels of in-payment orders are refused with a retryable error; orders run to their normal end | Suspected wrong releases |
| `limit.instrument.mode(event)` | `enforce` (void cards over the limit) or `flag-only` | Provider fingerprints look unreliable |
| `payment.method.disable(method)` | Hide a method in the client and reject new attempts with it | One method or bank is failing (for example UPI) |
| `payment.retry.disable` | No second or third attempts before confirmation. Paying again in payment recovery is not affected | Suspected extra payments |
| `capture.pause` | Stop the capture workers | Free PSP budget; suspected capture fault. Watch the 12 h limit |
| `capture.immediate(event)` | Force immediate capture for every order of an event. It cannot do the reverse: orders confirmed less than 48 h before the event are always captured immediately | Extra caution on a high-risk event |
| `refund.auto.pause` | Automatic refunds queue for manual release | Suspected wrong refunds |
| `auth.signin.rate` | Lower or raise the global sign-in cap | Auth service hashing CPU saturated, or Turnstile slow |
| `auth.grace.extend` | Lengthen the purchase grace beyond 45 min | Auth service down for a long time while purchases are open |
| `ratelimit.mode(route)` | `enforce` or `observe` (count and log, do not refuse) | A limit is hitting honest customers. Needs a second approver, because it weakens a control |
| `ratelimit.scale(route, factor)` | Multiply a route's limits | Tighten under attack (one person); loosen (second approver) |
| `psp.failover` | Route **new attempts** to the secondary provider. Calls about existing attempts stay with their own provider | Primary PSP down for more than a few minutes |
| `features.nonessential.off` | Search, recommendations, history off | Origin saturation |
| `cache.stale.extend` | Serve stale catalog and availability for longer | Read-path trouble |
| `bot.challenge.level` | Raise challenge difficulty | Bot surge |
| `scale.override` | Manual replica count per service | Autoscaler slow or wrong |
| `region.failover` | Start the regional failover procedure | Region unusable (IC approval required) |

### Response flow

1. **Detect** — page or dashboard. Declare an incident; IC named; scribe starts the timeline.
2. **Stabilise** — pull `admission.pause` unless there is a clear reason not to. Users in the queue are safe.
3. **Protect correctness** — check the invariant panel. If oversell or duplicate charges are suspected: `sale.pause` and/or `checkout.pause` immediately. Correctness outranks revenue and speed.
4. **Diagnose** — work down the funnel: edge → gateway → Redis → Kafka age → workers → PSP → PostgreSQL. The first stage where input exceeds output is the bottleneck.
5. **Mitigate** — use the matching switch; scale manually if capacity is the cause; roll back if a change is the cause. Prefer reversible actions.
6. **Resume** — raise the admission rate in steps (10% → 50% → 100%), watching queue age and burn rate.
7. **Communicate** — see below.
8. **Close** — run full reconciliation; confirm invariants; blameless review within 48 hours.

### Quick reference

| Symptom | First action | Then |
|---|---|---|
| Reserve p99 rising | Lower `admission.rate` | Check Redis shard CPU and slow scripts; scale the purchase service |
| Queue age rising | Pause admission | Check PSP rate and latency, worker count, PostgreSQL waits |
| Message on a dead-letter topic | Order-core on-call inspects its error header | Fix the cause, then re-drive through the normal topic; handlers are idempotent, so a re-drive is safe |
| PSP breaker open | Confirm admission paused; extend holds | Contact PSP; consider `psp.failover` |
| Oversell alert | `sale.pause(event)` | Identify affected orders; reconcile; root cause before resume |
| Duplicate-charge alert | `checkout.pause`, `payment.retry.disable` | Confirm automatic reversals; check the attempt indexes and idempotency-key path |
| Success rate of one payment method falls | `payment.method.disable(method)` | In-queue and checkout banner; contact the PSP |
| `ACTION_REQUIRED` age growing, webhooks late | Check the webhook service and PSP status | Raise sweeper query rate within budget; `hold.ttl.extend` |
| Orders closing as `PAYMENT_UNRESOLVED` | Check which provider and method | `payment.method.disable(method)`; raise `payment.resolution.limit` if the provider is answering slowly; confirm late successes are being refunded |
| Re-entry tokens rising | Find which failure is causing them (Redis failover, `UNITS_UNAVAILABLE`, `PAYMENT_UNRESOLVED`) | `admission.pause` until understood |
| Capture backlog older than 2 h | Check PSP budget and capture workers | Raise capture priority after the drop; escalate before 12 h |
| Origin RPS far above the admission budget | Check edge-served ratio and token validation | Raise bot challenge; verify the waiting room is active |
| Redis failover | Confirm admission paused | Run the pool rebuild; resume at reduced rate |
| One job role stalled or crashing (outbox lag, sweeper lag, capture backlog) | Turn the role off with its flag if it is harming the others | Split it out: deploy the same image with `JOB_ROLES` set to that role alone; fix after the sale |
| Stores not at drop size at go / no-go | Do not resize inside the freeze | Lower the admission rate to what the current size was measured to serve, or delay T-0 |
| Sign-in failing or slow before T-0 | Check Turnstile status and auth-service CPU; lower `auth.signin.rate` to what it can take | Banner "sign-in is busy"; consider delaying T-0 if a large share of the audience is not signed in |
| Honest customers receiving `429` (false-positive panel) | Find the route and key type | `ratelimit.scale` up or `ratelimit.mode(route)` observe, with a second approver; check address-class data for the affected network |
| Token-misuse counter rising | Raise `bot.challenge.level` | Revoke the sessions involved; review after the sale |
| Cache Redis (rate limits) down | Confirm reserve and checkout are unaffected and the adapter is on static shares | Restore; watch sign-in, which is on its stricter local limit |

### Communication

| Audience | Channel | Rule |
|---|---|---|
| Users in the queue | In-queue banner (edge-served, so it works when the origin does not) | Within 2 min of a pause: "The sale is paused. You have not lost your place." |
| Users mid-checkout | In-page message and email | "Your tickets are still held. Do not pay again." |
| Users owed a refund | Email and order page | The refund reference, and an honest statement that arrival depends on their bank |
| Public | Status page, social channels | Honest, time-stamped updates at least every 15 min |
| Internal | Incident channel; exec summary every 30 min | IC is the single source of truth |
| Partners (promoter, PSP, CDN) | Named contacts on the bridge | Early, not after the fact |
