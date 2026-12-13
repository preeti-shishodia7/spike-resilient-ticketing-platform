# 5. Trade-off Analysis

Each trade-off below has a decision. The full reasoning, alternatives and consequences are in the linked ADR.

| # | Trade-off | Decision | ADR |
|---|---|---|---|
| 1 | Fairness vs. throughput and simplicity | Random draw for the pre-queue, approximate FIFO afterwards, stateless signed tokens | [0001](adr/0001-waiting-room-fairness.md) |
| 2 | Strong consistency of inventory vs. availability and latency | Strongly consistent inventory in one home region per event (CP); everything read-only is AP | [0002](adr/0002-inventory-consistency.md) |
| 3 | Synchronous vs. asynchronous confirmation | Synchronous reservation, asynchronous payment and confirmation | [0003](adr/0003-sync-reserve-async-order.md) |
| 4 | Over-provisioning vs. autoscaling lag | Pre-warm for scheduled drops, small permanent headroom, waiting room as the safety net | [0004](adr/0004-prewarm-vs-autoscale.md) |
| 5 | Build vs. buy | Buy the edge (CDN, WAF, bot protection, waiting room at first) and managed data infrastructure; build the reservation and order core | [0005](adr/0005-build-vs-buy.md) |
| 6 | Queue vs. log for the order pipeline | Kafka, keyed by `hold_id` / `order_id` | [0006](adr/0006-kafka-order-log.md) |
| 7 | Decide unit ownership after payment (void or refund the loser) vs. before it | Reserve units durably before any money is requested; then pay, confirm, capture | [0007](adr/0007-authorize-capture-idempotency.md) |
| 8 | One payment per order vs. retry and method switching; blocking vs. parked customer action | Payment attempts under one order, one active at a time; `ACTION_REQUIRED` parked and resumed by webhook | [0008](adr/0008-customer-action-and-payment-attempts.md) |
| 9 | Write off cancelled units vs. return them to the pool | Cancel order and release units in one transaction; refund asynchronously; units return to the live pool | [0009](adr/0009-cancellation-refunds-chargebacks.md) |
| 10 | Capture immediately vs. defer | One PSP budget of 1,600 calls/s; capture at lowest priority, within 60 min; pay-again window if capture fails | [0010](adr/0010-deferred-capture-and-psp-budget.md) |
| 11 | Database per service vs. one order database shared inside a domain | Orders, units and payment attempts in one PostgreSQL, written only by the order-core workers; other domains own their own stores and are reached through Kafka | [0011](adr/0011-shared-order-database.md) |
| 12 | Session lookup on every request vs. locally verified tokens; build vs. buy sign-in | Our own sign-in (user ID, password, Turnstile); our auth service issues 15-minute access tokens verified locally, bound to a device key; revocation by a pushed list; a 45-minute purchase grace | [0012](adr/0012-authentication-and-sessions.md) |
| 13 | Capacity held between drops vs. cost; one deployment per job vs. fewer deployments | Only the request path keeps standing headroom; warm pool, Redis and the standby region are sized by the drop schedule; background jobs run as roles in one deployment per domain | [0013](adr/0013-cost-and-idle-capacity.md) |

Rows 1–5 are the trade-offs named in the brief and are discussed below. Rows 6–13 are supporting decisions; 5.6 summarises what each gave up.

## 5.1 Fairness (FIFO waiting room) vs. throughput and simplicity

| Option | Fairness | Cost |
|---|---|---|
| Strict global FIFO | Highest in theory | Needs one globally ordered sequencer at 300K+ joins/s — a single hot component. Also rewards whoever has the fastest script and the lowest latency, which in practice means bots |
| Pure lottery | Equal chance for everyone present | Arriving later is not penalised at all; users dislike the lack of any ordering after the sale opens |
| **Random draw before T-0, approximate FIFO after** (chosen) | Equal chance for everyone who arrives on time; reasonable ordering after | Ordering is only approximate (seconds) across regions |
| No queue, first request wins | None | Maximum thundering herd; this is what failed |

**Why:** strict FIFO is the most expensive option and is not actually the fairest — it converts network speed into priority. A random draw removes the incentive to hammer the site at T-0, which removes the herd, and lets queue state be a signed token on the client plus one shared number. What is given up is the ability to tell a user "you were exactly number 48,201"; positions are approximate.

## 5.2 Strong consistency of inventory vs. availability and latency under partition

| Option | Under a network partition | Normal latency |
|---|---|---|
| **Single home region, strongly consistent** (chosen) | Users cut off from the home region cannot reserve; they wait in the queue. No oversell | +120–180 ms for remote users |
| Active-active with consensus per reserve | Minority side unavailable; no oversell | Quorum round trip on every reserve |
| Active-active, eventually consistent | Both sides keep selling; **oversell is possible** | Lowest |
| Regional inventory allocations | Each region sells only its share; no oversell | Lowest, but stock can be stranded in a quiet region and needs rebalancing |

**Why:** overselling is the one outcome the business has ruled out, so on the write path consistency wins over availability. The waiting room makes that affordable: a user who cannot reach the home region is *waiting*, not *failing*. Reads (catalog, availability, queue status) take the opposite side and stay available with stale data. Regional allocations are the planned next step if cross-region latency becomes a problem.

## 5.3 Synchronous confirmation vs. asynchronous processing

| | Synchronous end-to-end | **Sync reserve + async confirm** (chosen) |
|---|---|---|
| User experience | One request, one answer | Instant "tickets held", then "confirmed" a few seconds later |
| Latency under load | Bound to the slowest dependency (PSP: seconds, sometimes timeouts) and to the customer's 30–90 s on a bank challenge | Reserve path is Redis-only: p99 < 500 ms |
| Customer action (OTP, UPI approval) | A connection or worker held open per waiting customer | A parked state; nothing waits |
| Failure coupling | PSP slowness holds connections open up the whole stack | PSP slowness grows a queue; nothing upstream is blocked |
| Throughput | Limited by PSP rate at the front door | Front door limited by Redis; PSP drains at its own pace |
| Complexity | Low | Higher: state machine, idempotency, polling/SSE, reconciliation |
| Failure recovery | Ambiguous timeouts in the user's face | Retried and reconciled in the background |

**Why:** the question a buyer needs answered quickly is "did I get the tickets?" — and that is answered synchronously. "Has my payment gone through?" cannot be answered quickly in any design where a bank asks the customer for an OTP or an approval, so it must not sit inside a request. The extra complexity is real, but it is exactly the machinery (state machine, idempotency, reconciliation) required to fix "charged without an order" anyway.

## 5.4 Over-provisioning for peak vs. autoscaling lag

| Option | Cost | Risk |
|---|---|---|
| Permanent peak capacity | Very high: a 250× fleet idle more than 99% of the time | Lowest |
| Pure reactive autoscaling | Lowest | Highest: minutes of lag against a 30-second ramp; this is what failed |
| **Scheduled pre-warm + 5× standing headroom on the request path + edge buffering** (chosen) | Peak capacity paid for about 2 hours per drop; modest standing headroom | Low: unscheduled spikes are absorbed by the waiting room while capacity catches up |

**Why:** most of the 250× never reaches the origin, so the fleet that must be pre-warmed is sized for the admission budget (tens of thousands of req/s), not for 500K. That makes pre-warming cheap. For unpredictable spikes the system does not try to scale faster than the traffic grows; it makes users wait at the edge, where capacity is effectively unlimited and paid per request.

## 5.5 Build vs. buy

| Capability | Decision | Reason |
|---|---|---|
| CDN, WAF, DDoS | Buy | Global footprint cannot be replicated; commodity |
| Bot protection | Buy | An arms race that needs cross-customer signal and a dedicated team |
| Regional load balancer (L7, multi-AZ) | Buy (managed) | Commodity; multi-AZ, health checks and connection draining included; pre-warm is a provider request |
| Waiting room | **Buy for v0/v1**, revisit in v2 | Fastest way to remove the largest risk before the next drop. Building later is justified only by per-user cost at 10M scale or by needing tight coupling between admission and inventory |
| Customer sign-in (accounts, Argon2id passwords, failed-attempt caps) | **Build** (moved from buy) | No vendor limit or per-user fee on the sign-in spike, and no SMS. The cost is owning password storage and its attacks (5.6) |
| Turnstile (human check at signup and sign-in) | Buy | Needs cross-site signal we do not have |
| Auth service (our tokens, refresh, revocation) | **Build** (thin) | It decides what is on the request path. Our own tokens keep sign-in off everything after it and let tokens carry the device key |
| Queue / log | Buy managed Kafka | Operating Kafka is not a differentiator; the partitioning and consumer design is ours |
| Redis, PostgreSQL, DynamoDB | Buy managed | Same reasoning |
| MongoDB for the key-value data | **Rejected** | Every access is a single-key lookup, so its query features go unused, and a provisioned cluster is paid for while idle between drops. It would be the choice if the team already ran it or the platform had to stay cloud-neutral |
| Redis for sessions and the wallet | **Rejected** | Failover can lose recent refresh-token rotations, so a genuine refresh looks like token reuse and ends the session mid-sale; memory is billed around the clock for data kept for weeks or months; the inventory Redis must stay isolated, so it would be a third cluster. Acceptable for the order-status read model alone, but one store for all four datasets is simpler |
| Reservation and order core | **Build** | This is the product's correctness and the source of the last incident; no vendor owns the no-double-sell and no-double-charge guarantees for us |
| Admission controller | Build (thin) | It encodes our own capacity model and connects the vendor queue to our inventory and PSP state |
| Reconciliation | Build | Specific to our data model and PSP |
| Observability | Buy the platform, build the SLOs and dashboards | |

**Why:** buy what is commodity or an arms race; build what encodes the business invariants. Vendor lock-in at the edge is limited by keeping admission tokens in our own signed format, so the waiting-room vendor can be replaced without touching the origin.

## 5.6 Smaller trade-offs taken

Cost is treated separately in [5.7](#57-cost-view).

| Choice | Gave up | Gained |
|---|---|---|
| Redis as the reservation gate, PostgreSQL as the record | A few baskets not yet in payment can be lost on a Redis failover, and retries pause during the rebuild | Sub-millisecond atomic holds without risking a double-sell |
| One row per unit, even for GA | 50K rows per event instead of one counter | No hot row; uniform model for seats and GA |
| UPI treated as single-step, although block-then-debit (UPI Reserve Pay) exists | A refund, not a void, in the rare late-success and extra-payment cases on the main payment method | The ordinary, most widely supported UPI flow; no bet on a newer mandate flow whose adoption and success rate we have not measured |
| Reserve units before payment (all methods) | A PostgreSQL write at the start of each payment; units can sit reserved for the 10-minute window, and up to 15 minutes more while a payment is unresolved | The losing buyer is never asked to pay; a successful payment can always be confirmed, including on UPI where nothing can be voided |
| Long payment window (10 min) and holds that normally live up to 15 min | Sell-out has a tail of returned units; "sold out" comes later | Customers have time for an OTP or UPI approval and one or two retries |
| One active payment attempt at a time | No parallel methods; switching from a payment the PSP cannot close can cost up to 5 min | No routine double debits |
| Deferred capture, tickets issued at confirmation | Card revenue settles up to an hour later; a ticket can exist briefly against an uncaptured authorisation (so any order confirmed less than 48 h before the event is captured immediately; a drop held inside that window plans for about 950 starts/s) | The whole drop-time PSP budget goes to starting payments, and card buyers get a usable ticket at once |
| One order database for orders, units and attempts, shared by the order-core workers | Schema coupling between those workers, one database as a shared dependency, coordinated migrations | Confirmation stays one transaction; no saga between our own services |
| Order database list-partitioned by `event_id`, not sharded | Uniqueness is enforced per event, not globally (a provider payment ID is unique across events only by the provider's word); every query must name the event; partitions are created and archived as an operational task; a hot event is one partition | The unique indexes can exist at all; a finished event is removed by detaching partitions; the working set during a drop is one event |
| The event is encoded in the order ID (`<event_id>.<uuid>`) | An opaque ID: the format is a contract and provider references are longer | Every path that has an order ID can find the partition, including provider webhooks and a customer quoting an order number |
| Resolution limit: an unresolved payment is closed 15 min after the payment deadline | A customer whose bank completes the payment later is refunded instead of getting tickets | Units are never stranded for hours by a pending payment; they return while people are still queueing |
| Customer cancel honoured only when no money has been taken | Cancel is not instant with a slow bank; a single-step payment approved just before the cancel stands | Units are never released while a payment for them may be kept |
| One admission buys one checkout; after a failed payment the customer rejoins at the back | A customer failed by their bank loses their place | Returned units go to the people who were waiting, not to whoever retries fastest |
| Account limit checked in Redis at reserve and again in PostgreSQL; instrument limit only after the provider responds | Two extra round trips when units come from another slot; a card over its limit is refused after the OTP; single-step instrument breaches are caught after the sale | The reserve path still touches only Redis; the limit that matters most (per account) holds at the record |
| Seat keys lose their expiry at checkout | A leaked key no longer cleans itself up once in payment; it depends on the order's closing event and the drift check | A seat being paid for never looks free |
| Access tokens verified locally, with no session lookup | Revocation takes seconds, and up to the token's life if the push fails | No store on the reserve path; an identity outage does not touch signed-in customers |
| Purchase grace: purchase routes accept a token up to 45 min past expiry | A stolen token is usable on those routes for up to an hour (still bound to the device key and the revocation list) | An auth-service outage or an expired token cannot stop a purchase in progress |
| Sign-in required to join; no place kept for anonymous arrivals | Someone who finishes signing in after T-0 joins at the back instead of entering the draw | No anonymous token to farm; the queue holds only accounts, so per-account limits apply from the first step |
| Free accounts with our own sign-in | The per-account purchase limit is weaker: accounts cost nothing to create | Defended by Turnstile and rate limits at signup, accounts must exist before the pre-queue opens to enter that sale, and the per-payment-instrument limit becomes the main control |
| Passwords instead of one-time codes | Credential stuffing becomes our problem | Covered by Turnstile, the failed-attempt cap per account and IP, and edge bot scoring |
| Password recovery out of scope | A customer who forgets the password cannot recover the account in this proposal | No email or phone is collected, so no new personal data and nothing off the sale path to run; adding it later means an email used only for resets |
| Per-IP limits only before sign-in, scaled by address class, challenge before block | An attacker inside a carrier's address pool gets the generous ceiling; honest customers behind busy addresses sometimes see a challenge | Customers on mobile networks and in offices are not throttled as a group |
| Reserve and checkout rate limits counted in the inventory scripts; other routes fail open if the counter store is down | Limits on order routes are weaker during a cache outage; sign-in is slower (fails closed) | Rate limiting adds no dependency to reserve or checkout |
| Second approver for actions that move money, release stock in bulk or weaken a control | Slower in an incident; needs a second person on call | A single compromised or mistaken operator cannot refund, cancel or fail over on their own |
| Pay-again window after a capture failure | A few units held unpaid for up to 60 min | A confirmed customer is not cancelled for something that is not their fault |
| Cancelled units return to the live pool | "Sold out" is not final while the sale is open | Fraud and bot cancellations put stock back on sale |
| Signed receipt for order status before the row exists | One more signed token | Checkout acceptance still depends only on Redis and Kafka |
| Coarse, slightly stale availability | Exact live counts | 95%+ of traffic never reaches the origin |
| Manual (one-command) regional failover | A few minutes of RTO | No split-brain on inventory |
| Change freeze around drops | Delivery speed for about a day | Removes the most common cause of incidents |
| One purchase service (reserve, checkout, payments, status) as one deployment with three request pools; split a route out only when its processing would slow the others | **One failure unit for every purchase route**: a crash, out-of-memory kill or bad release takes reserve, checkout and status down together on that pod (the pools guard against saturation, not a crash). **One identity holding Redis, Kafka and read-model credentials**, so a compromised pod has all three. One release train; the read model is read from outside its domain | One service to build, test, deploy and own; no route meets the rule for its own deployment (doc 2, section 2.6), and it can be split later if a load test shows one does |
| Order workers process up to 40 messages per partition concurrently, in key order | The simple one-at-a-time consumer; more redelivery after a crash; a custom commit watermark | 1,200 payment starts/s on 64 partitions, which a serial consumer misses by about ten times |
| Background jobs as roles in one deployment per domain | The process boundary between job roles: shared release, CPU, memory and crash radius; database roles guard against bugs, not a compromised process | Five fewer deployments to run, each of which needed at least two replicas |
| Warm pool only around a drop; Redis and standby sized by the drop schedule | An unscheduled spike between drops queues longer; a missed resize lowers the admission rate | No capacity at drop size outside about four days per drop |

## 5.7 Cost view

No prices are used here (ADR-0013 gives edge list prices as an example only). The ranking is a judgement from what each cost multiplies by; it is to be checked against the first bills and vendor quotes, and doc 4 reports cost per drop after each sale.

| Component | Cost type | Scales with | Between drops |
|---|---|---|---|
| CDN and edge delivery | Per request and per GB | Audience × poll rate and page weight (10M users, 500K+ req/s) | Baseline traffic only |
| Waiting room (bought) | Per user, usually by users queued or peak concurrency; set by the contract | Users in the queue (10M) | Nothing, unless the contract has a minimum |
| Bot protection (bought) | Per request, or a flat tier with overage | Edge requests | Baseline tier |
| Turnstile | Per request or flat tier (set by the contract) | Signups and full sign-ins (30% of the audience, A12) | Near zero |
| PostgreSQL: primary, synchronous standby, cross-region replica | **Fixed** | Sized for the drop's write rate; not resized | Same size. The largest idle item we keep |
| Inventory Redis (home and standby) | Fixed baseline + per drop | Reserve rate | Baseline size; drop size for about four days per drop |
| Kafka and its mirror | Fixed (three-broker floor) + storage | Retention × message volume | Same brokers; storage follows retention |
| Request-path services (gateway, purchase service) | Fixed (5× baseline) + per drop | Admission budget, for hours | 5× a small baseline |
| Other stateless services, order workers, payment adapter, the two job deployments | Small fixed + per drop | Lag, PSP budget | Minimum replicas |
| Standby region compute | Fixed baseline + per drop | Mirrors the home region | Baseline |
| Auth service | Small fixed + per drop | Password hashing: ~100 cores at the 2,000/s sign-in cap, for the pre-sale hour (doc 8) | Minimum replicas |
| Read model, session and user store (DynamoDB) | Per request (on-demand capacity) | Order-status polls; sessions and refreshes | Near zero |
| Cache Redis, flag store, audit log, operations API | Fixed, small | — | Same |
| Observability | Per GB and per metric series | Request volume and sampling rate | Baseline |
| Notifications (email, push, SMS) | Per message | Orders and reminders | Near zero |
| Load tests and rehearsals | Per test | A full spike test costs about one drop of origin compute plus the generators | None |
| PSP fees | Per transaction | Sales | Not an infrastructure cost; listed so it is not forgotten |

### Expected ranking (judgement)

| Rank | Group | What the ranking rests on |
|---|---|---|
| 1 | Per-user and per-request vendor fees at the edge: delivery, waiting room, bot protection and Turnstile | They multiply by 10M users or 500K req/s. Everything behind the waiting room multiplies by 10K–25K req/s, and only for hours |
| 2 | Always-on stateful capacity: PostgreSQL ×3, Kafka, baseline Redis, the standby region | Billed every hour of the year and idle for most of them |
| 3 | Observability and load tests | Volume-priced; a spike at full sampling or a weekly full-scale test can exceed the drop's own compute |
| 4 | Drop-time stateless compute and the workers | Sized for the admission budget and paid for hours |

Which of 1 and 2 is larger over a year depends on the number of large drops: group 2 is fixed, group 1 is per drop. With few drops the fixed stores dominate; with many, the per-user fees do.

### What was removed, and what was kept

| Item | Before | Now | Risk added |
|---|---|---|---|
| Background jobs | Seven deployments | Two, with internal roles | Shared release and crash radius (doc 2, section 2.6) |
| Reservation service, checkout API, order status API | Three services | One purchase service, one deployment | One failure unit and one identity for every purchase route |
| Warm node pool and placeholder pods | Permanent | T-60 min to T+2 h | An unscheduled spike between drops waits for nodes; users queue longer |
| Standing headroom | 5× on the request path | Unchanged, stated as request path only | None. Kept because it must exceed the waiting-room trigger (3×) and is small |
| Inventory Redis | Always at drop size | Baseline; drop size from T-3 days to T+24 h | A missed or failed resize, or a drop announced at short notice, runs at a lower admission rate |
| Standby region | Always warm, size not stated | Mirrors the home region's current size, never below baseline | Region loss in the hours after a short-notice drop is announced meets a baseline-size standby |
| Kafka brokers | Sized for a large drop | Unchanged: already at the three-broker floor (judgement, to confirm in the load test) | None |
| PostgreSQL | Sized for a large drop | Unchanged: a resize is a failover | None; the idle cost is accepted |
| Drop-time pods of degradable services | On-demand | Spot | Reclaim mid-sale; limited to services that already degrade safely |

### The bought waiting room and bot protection at 10M users

This is the cost that grows with success: it is charged per user in the queue, and a drop puts 10M there.

| Lever before building | Effect |
|---|---|
| Sign-in before the queue, one position per account | Fewer billable "users" that are scripts |
| One cached status object, server-controlled `poll_after` | Fewer billable requests per waiting user |
| Contract by drop or by peak, with a volume tier at 10M | Removes the linear term |
| Refresh instead of full sign-in | Fewer Turnstile checks and password hashes |

**What would trigger building the waiting room** (bot protection stays bought: it needs signal from many customers):

1. Yearly waiting-room fees (per-user price × users per drop × drops per year, or the minimum commitment) exceed the yearly cost of a small team to build and run one.
2. The vendor will not price by drop or cap the per-user term at 10M.
3. The vendor cannot support a behaviour the design depends on: the draw by account, or tokens bound to a device key (doc 2, section 2.3; doc 8).

The design keeps this option cheap: queue and admission tokens are already in our own signed format, the status is one cached object and the only shared state is `now_serving`, so a replacement needs edge compute and a cache, not a new origin system ([ADR-0005](adr/0005-build-vs-buy.md)).
