# 1. Problem Understanding & Goals

## 1.1 What happened

| Symptom in the last drop | Root cause class |
|---|---|
| p99 latency 300 ms → 25 s | Unbounded queueing: every tier accepted more work than it could finish |
| Database hit connection limits | Each app instance opened its own connections; scale-out of the app tier multiplied them |
| Users charged without an order | Payment and order write were two non-atomic steps with no idempotency, no recovery path |
| Same seat sold twice | Check-then-act on inventory (`SELECT` available → `UPDATE`) with no atomic guard or uniqueness constraint |

The first two are **capacity** failures. The last two are **correctness** failures that the capacity failure exposed: timeouts and retries turned latent race conditions into real double-sells and orphaned charges.

## 1.2 The numbers that drive the design

| Quantity | Value | Consequence |
|---|---|---|
| Baseline | 2,000 req/s | |
| Peak | 500,000+ req/s within 30 s (250×) | Reactive autoscaling cannot keep up; capacity must already exist or demand must be buffered |
| Waiting room | 10M concurrent users | 10M clients polling every 20 s is itself 500K req/s. Queue status must be served from the edge cache |
| Inventory | 50K units of one item | **99.5% of users must be told "no".** The cheapest possible "no" is the main product requirement |
| Read:write | 50:1 | ≈ 490K reads/s, ≈ 10K writes/s. Reads must never reach the database |
| Payment provider (PSP) | Rate limited, occasional timeouts | The machine-side ceiling of the sale: about 1,200 payment starts per second inside the PSP budget (A1) |
| Payment in the hardest market the design must handle (India, used as the worked example) | A card payment requires two-factor authentication, usually an OTP; UPI needs an approval in the customer's app | Every payment includes a human step of 30–90 s. Holds live for minutes, not seconds, and the customer's time — not the PSP — paces the sale |
| SLO | 99.95% availability, p99 < 500 ms on reservation | 21.6 min of error budget per 30 days; a single bad drop can spend all of it |

**Assumptions added** (not in the brief; each is a tunable, not a constant):

| # | Assumption | Used for |
|---|---|---|
| A1 | PSP contracted limit is 2,000 API calls/s (every call counts: start, capture, void, refund, status query), p99 2 s, 30 s hard timeout. We use 80%: 1,600 calls/s ≈ 1,200 payment starts/s during a drop | Admission rate, worker concurrency |
| A2 | Max 4 units per order, mean 2 → roughly 25K successful orders for the hot item | Sell-through time |
| A3 | Hold TTL is 5 minutes to start checkout, then a 10-minute payment window (15 minutes in normal operation; retries never extend it, an incident on our side does, and a payment the provider cannot resolve can hold the units up to 15 minutes more). About 20% of holds are abandoned before checkout | Admission over-subscription factor, sell-through time |
| A4 | Each event has one **home region** where its inventory is written | Consistency model (see [ADR-0002](adr/0002-inventory-consistency.md)) |
| A5 | Every sellable unit has an ID, including general-admission stock (50K units = 50K rows) | Removes the single hot row / hot counter |
| A6 | Users are authenticated before they join the queue. The credential is a 15-minute access token issued by our auth service after sign-in with user ID, password and a Turnstile check, and verified locally (doc 8) | Per-account limits, bot control |
| A7 | Cloud-neutral design; AWS names are used only as examples | |
| A8 | The platform is global and payment rules differ by market. The payment design is built for the hardest case, and India is used as the worked example, not as the only market. There, card payments require two-factor authentication, usually an OTP (3-D Secure). UPI is single-step by default (a block-then-debit form exists and is not used here, see [ADR-0007](adr/0007-authorize-capture-idempotency.md)); net banking and some wallets are single-step: no separate authorise and capture. UPI is offered through Intent and QR; Collect is a shrinking exception | Payment flow, guarantees |
| A9 | Payment mix about 60% UPI, 30% cards, 10% other. About 25% of first attempts fail or are abandoned (deliberately conservative); half of those succeed on a retry (our estimate, unsourced) | PSP budget, sell-through time |
| A10 | A card authorisation stays capturable for at least 24 h (to be confirmed per PSP and card network; one provider's default window is 3 days) | Deferred capture |
| A11 | The PSP honours idempotency keys for 24 h (a ceiling: no flow relies on a key for more than 12 h), sends signed webhooks, supports a status query by our order reference or the provider's payment ID, and lets us expire or close a pending payment | Retries, customer action |
| A12 | Full sign-ins and signups are capped at 2,000 per second, our own choice that sizes the auth service's password-hashing CPU (doc 8, section 8.2). About 70% of the audience arrives with a live session and needs only a token refresh; 30% need a full sign-in. Planning estimates, unsourced, to be replaced by measurement | Sign-in capacity before a drop |
| A13 | The mean latency of a start-payment call to the PSP is 500 ms (A1 gives only the p99, 2 s). Our planning assumption, unsourced, to be replaced by sandbox and production measurements | Worker concurrency: how many provider calls must be in flight to use the PSP budget |
| A14 | One order-database transaction on the payment path takes 10 ms on average, statements plus commit, with a synchronous standby in a second AZ; about half is the wait for the standby. Our planning assumption, unsourced, to be replaced by the load test in doc 4 | Connections needed at the PostgreSQL write ceiling (doc 3, section 3.2) |
| A15 | A chargeback can arrive up to 120 days after the event date. A placeholder of ours with no source; the real window is set by the card networks and each provider and must be taken from the contract | When a finished event's partitions may be archived (doc 2, section 2.6) |

### Sources for the assumptions

A1–A7 and A12–A14 are design choices or planning figures of ours. A15 is a claim about the outside world for which we have no source yet; it is a placeholder. A8–A11 are claims about the outside world, so this is what each rests on. Most of the evidence is vendor documentation and press or secondary reports, not regulator text or audited data; only the first row is a regulator source. Each must be re-checked against the PSP we actually contract with.

| # | Claim | Rests on | Strength |
|---|---|---|---|
| A8 | Domestic card-not-present payments need two factors of authentication, at least one dynamic. SMS OTP is allowed but is not the only option | [RBI, Authentication Mechanisms for Digital Payment Transactions Directions, 2025](https://rbi.org.in/scripts/NotificationUser.aspx?Id=12898&Mode=0), compliance by 1 April 2026 | Regulator, primary |
| A8 | Ordinary UPI payments are single-step. A block-then-debit form exists: one-time mandate (since 2018), extended as Single Block Multiple Debits and renamed UPI Reserve Pay in October 2025 | [Complinity summary of the NPCI circular](https://complinity.com/legal-update/npci-issues-enhancements-in-upi-single-block-multiple-debits-upi-reserve-pay--20722/) | Secondary summary of a scheme circular; we have not read the circular itself |
| A8 | UPI Collect is being withdrawn for merchants in favour of Intent and QR | [PayU integration notice](https://docs.payu.in/docs/upi-collect-disablement-information): collect flow deprecated from 28 February 2026 with limited exemptions | One vendor's notice. Reports of NPCI's exact scope conflict, so the design does not depend on collect being either present or absent |
| A9 | UPI about 60%, cards about 30% | [NORBR, payment methods in India](https://www.norbr.com/payworldtour/payment-methods-in-india): an e-commerce estimate of about 55% UPI and 25% credit cards | Vendor market overview; our figures are in the same range, not derived from it |
| A9 | 25% of first attempts fail or are abandoned | [Razorpay blog](https://razorpay.com/blog/payment-success-rate-optimization-india/): e-commerce payment success of 85–90% | Vendor benchmark. Our 25% is **deliberately conservative** and includes customers who abandon the challenge, which a success-rate benchmark may not count |
| A9 | Half of failed first attempts succeed on a retry | Nothing | **Our estimate, no source.** To be replaced by measured data from the first drops |
| A10 | An authorisation stays capturable for at least 24 h | [Razorpay capture settings](https://razorpay.com/docs/payments/payments/capture-settings): manual capture window defaults to 3 days (minimum 12 minutes), after which uncaptured payments are auto-refunded | One provider's documentation, as an example that 24 h is within a real provider's range. The actual window is a PSP setting to confirm |
| A11 | Idempotency keys are honoured for 24 h | [Stripe API, idempotent requests](https://docs.stripe.com/api/idempotent_requests): keys may be pruned once they are at least 24 hours old | One provider's documentation. It makes 24 h a **ceiling, not a margin** (see below) |
| A11 | Signed webhooks; status lookup by our reference or the provider's payment ID; expiry on a pending payment | Common provider features | Not verified for a specific PSP. "Status query by idempotency key" is **not** something providers document, and the design does not use it |

Consequences drawn from these:

- **The design needs a customer step, not an OTP specifically.** If the second factor becomes a device prompt or biometric, nothing changes.
- **No flow may rely on an idempotency key more than 12 hours after its first use.** The longest same-key retry loops are capture (12 h limit) and refund (12 h, then manual). Anything re-driven later than that (a dead-lettered message, a manual retry) first looks the payment up by reference and acts on what it finds.
- **Sell-through and PSP-budget figures inherit A9's weakness.** They are planning numbers until a load test and a real drop replace them.

## 1.3 Failure modes of the naive architecture under a 250× spike

The naive system is: load balancer → stateless app → one relational database, with payment called inline.

| Failure mode | Mechanism | What the user sees |
|---|---|---|
| **Hot row** | Every purchase runs `UPDATE inventory SET available = available - 1 WHERE item_id = X`. One row, one row lock; 10K writers queue behind it. Lock wait time grows with queue length | Requests hang, then time out |
| **Connection exhaustion** | App autoscaling adds instances; each brings a pool. 500 pods × 20 connections = 10,000 connections against a database that performs best with a few hundred active. The database spends its time context switching | `too many connections`, 5xx |
| **Retry storm** | Timeouts trigger retries in the client, the gateway and the service. Three layers × 3 retries = up to 27× amplification, arriving exactly when the system is slowest | Outage outlasts the spike (metastable failure) |
| **Thundering herd** | At T-0 millions of clients fire at the same millisecond. Caches expire together and every request recomputes the same value. All clients reconnect together after any blip | Spike on top of the spike |
| **Unbounded queues** | Each tier buffers instead of rejecting. Work is completed after the client has already given up, so throughput of *useful* work falls to near zero | 25 s p99 |
| **Autoscaling lag** | CPU-based scaling needs metric scrape + stabilisation window + pod start + node provisioning: 2–5 minutes. The spike peaks in 30 seconds | Capacity arrives after the damage |
| **Check-then-act inventory race** | Two requests read "seat free", both write "sold" | Same seat sold twice |
| **Non-atomic pay-then-write** | Charge succeeds, order `INSERT` times out, nobody reconciles | Charged, no order |
| **Ambiguous payment timeout** | PSP call times out; the app retries without an idempotency key | Double charge |
| **Shared fate** | Browsing, reserving and paying share thread pools and the same database. Browse traffic starves checkout | Paying customers fail because of window-shoppers |
| **Sign-in shares fate with checkout** | Millions sign in just before the sale through the same pools and database as purchases; every request also loads a session from a shared store | Paying customers fail because of people signing in; one store outage signs everyone out |
| **Bots** | Scripted clients take a disproportionate share of both capacity and inventory | Real fans lose, load is higher than organic demand |

## 1.4 Goals

| Goal | Target | How it is measured |
|---|---|---|
| Edge throughput | 500K req/s sustained, 1M req/s burst | Edge request rate, edge-served ratio ≥ 95% |
| Origin read throughput | 25K req/s (cache misses and personalised reads) | Per-service RPS and saturation |
| Reservation throughput | 10K req/s designed, 20K req/s load-tested | Reservation RPS at p99 < 500 ms |
| Reservation latency | p99 < 500 ms, p50 < 80 ms (measured at the gateway) | Latency SLI |
| Availability | 99.95% per 30 days on reservation and checkout paths | Good requests / valid requests |
| Sign-in capacity (starting values) | 2,000 full sign-ins/s (A12) and 20,000 token refreshes/s, on capacity separate from reserve and checkout | Sign-in success and latency; reserve p99 unchanged during a sign-in surge |
| Time to absorb a spike | **0 s** — the edge and waiting room are always on, so nothing has to scale before traffic is safe | Origin RPS stays under the admission budget |
| Time to scale out origin | Scheduled: pre-warmed by T-30 min. Unscheduled: 5× headroom on the request path at once; beyond that, node-provisioning time (minutes, to be measured), during which the waiting room holds users. Within a drop window: ≤ 90 s from the warm pool | Pod-ready time |
| Overselling | **Zero** | `sold_units ≤ total_units`; no unit with two orders |
| Double charges | **Zero** kept. An extra payment is reversed automatically, started within 5 min of detection | Kept payments per order ≤ 1 |
| Charged without order | Cards: **zero** (nothing is captured before confirmation). Single-step methods: reversal started within 5 min | Reconciliation backlog |
| System-side confirmation time | p99 < 5 s from the PSP's result to `CONFIRMED`; bank challenge shown to the customer within 5 s of checkout (p99) | Excludes the customer's own time on the challenge |
| RPO | 0 for confirmed orders and payments inside a region (AZ loss); ≤ 5 s on full region loss, repaired from the PSP ledger | Replication lag |
| RTO | AZ loss ≤ 60 s, automatic. Region loss ≤ 15 min, during which the waiting room holds users | Failover drills |

## 1.5 Strict guarantees vs. degradable behaviour

The design rule: **spend consistency only where money or inventory changes hands; everywhere else, buy availability and latency with staleness.**

### Strict — never violated, even during partial failure

| Guarantee | Enforced by |
|---|---|
| A unit is sold at most once | Atomic hold in Redis (fast gate) **and** a conditional reservation of the unit row in PostgreSQL (final arbiter), plus a unique index on live order items |
| No money is requested until the units are durably reserved for that order | The worker reserves the units in PostgreSQL before its first PSP call. An order that cannot reserve fails without the PSP being called |
| A customer keeps at most one payment per order | Per-attempt idempotency keys; one active attempt at a time; one kept payment per order (unique indexes); any extra successful payment is reversed automatically |
| A payment we keep always has a confirmed order | Units are reserved first, so a successful payment can always be confirmed. The reconciler closes any gap |
| A confirmed order is never lost | Synchronous multi-AZ commit; Kafka `acks=all` |
| A repeated request has the same effect as one request | Idempotency keys on reserve, checkout, payment retry and consumers |
| The amount charged is the amount of the hold | Computed by the server at reserve time; never accepted from the client |
| A paid order is never lost to an expired or ended session | The order belongs to the account, not the session. Confirmation needs no session; the tickets are in the account's wallet on next sign-in, from any device |
| A queue or admission token works only for the account and device it was issued to | Tokens carry the account and the device key; the gateway checks both against the access token and the request's device proof |

### How "no charge without an order" is worded per payment method

The guarantee is the same in intent but not identical in mechanism, and the documents and customer messages say so.

| | Cards (authorise, then capture) | UPI as used here, net banking, wallets (single-step) |
|---|---|---|
| When money leaves the customer | At capture, after the order is confirmed | When the customer approves, before the order is confirmed |
| If the order is not confirmed | The authorisation is voided. **Nothing was ever taken** | **A refund is started automatically within 5 minutes.** Arrival depends on the bank (hours to several working days) |
| How often that happens | Whenever a payment is authorised but the order then fails | Only on a late success after the order was closed (including an order closed because the provider gave no answer in time), or an extra payment — the units are reserved before the customer pays, so a normal success cannot lose them |
| Strict promise | Never charged without an order | Never left paid without either an order or a refund in progress. Within a region, never lose the tickets to another buyer after paying; across a regional failover this is kept by reconciling with the PSP ledger before resale (doc 3, section 3.8) |

### Degradable — relaxed on purpose under load

| Behaviour | Normal | Under stress |
|---|---|---|
| Availability counts | Fresh to ~1 s | Coarse buckets ("available / few left / sold out"), up to 30 s stale |
| Queue ordering | Random draw for pre-queue, then arrival order | Approximate FIFO within a few seconds; never strict |
| Queue position and ETA | Updated every few seconds | Updated every 30 s, shown as a range |
| Order confirmation | Within 2–5 s of the customer completing the bank challenge | "We're confirming your payment" for longer; units stay reserved until the PSP gives a definite answer, for at most 15 min past the payment deadline. After that the order is closed and a payment that completes later is refunded |
| Capture of card payments | Within 60 min of confirmation (immediately for any order confirmed less than 48 h before the event starts). Tickets are issued at confirmation and do not wait for it | Up to 12 h |
| Refund arrival | Started within 5 min | Start delayed; arrival is always bank-dependent |
| Catalog freshness | 60 s | Minutes (stale-if-error) |
| New sign-ins | Seconds | "Sign-in is busy" with `Retry-After` (Turnstile or the auth service unavailable). Customers already signed in are not affected; joining anywhere before T-0 costs nothing because positions are drawn |
| Revoking a session | Seconds | Up to the remaining life of the token if the revocation push is down |
| Search, recommendations, history | On | Off (feature flag) |
| Emails and push notifications | Seconds | Minutes |
| Analytics | Near real time | Hours behind |

A stale "available" count is safe because it is only a hint: the reservation call is the single source of truth and can always answer "sold out".
