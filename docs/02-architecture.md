# 2. Proposed Architecture

## 2.1 The core idea

> **Turn an unbounded demand spike into a bounded, metered flow — and do it at the edge.**

Demand is 500K req/s and cannot be controlled. Supply is 50K units and a payment provider (PSP) accepting 2,000 API calls/s, of which we use 1,600. The origin processes only **what the sale can actually complete**, never 500K req/s; the rest is answered cheaply before it reaches a server we scale.

Four layers do this, each reducing load for the next:

| Layer | Sees | Lets through | Mechanism |
|---|---|---|---|
| Edge / CDN | 500K+ req/s | ~10–20K req/s expected (< 5%); gateway ceilings allow 35K | Cache, bot filtering, waiting room |
| API gateway | ≤ 25K req/s reads, ≤ 10K req/s writes | Valid, admitted, in-budget requests | Admission token check, rate limits, load shedding |
| Reservation (Redis) | ≤ 10K req/s | ≤ 50K concurrent holds (one per unit; expired/failed holds return to the pool) | Atomic hold with TTL |
| Order pipeline (Kafka → workers → PSP → PostgreSQL) | ≤ 1,200 payment starts/s (≤ 1,600 PSP calls/s) | Confirmed orders | Rate-limited, idempotent, asynchronous |

PSP budget derivation: [doc 7, section 7.1](07-payments.md#71-payments-customer-action-attempts-and-methods). Services and data ownership: [2.6](#26-which-data-lives-where); authentication: [doc 8](08-authentication.md).

Diagram: [source](diagrams/hld.drawio), [export](diagrams/hld.png), [walkthrough](diagrams/README.md).

![High-level design](diagrams/hld.png)

## 2.2 Request flow

The diagram shows the hardest payment case (India as worked example): the bank requires the customer to act (card OTP via 3-D Secure, or approval in a UPI app). Where a bank asks for nothing, "start payment" answers *authorised* at once, skipping those steps.

"Purchase service" is one deployment serving every purchase route (2.6).

```mermaid
sequenceDiagram
    autonumber
    participant C as Client
    participant E as Edge (WAF, rate limit, cache, login check, waiting room)
    participant A as Auth service (gateway auth route)
    participant T as Turnstile
    participant G as Gateway and purchase service
    participant X as Redis
    participant K as Kafka
    participant W as Order worker
    participant P as PSP / bank
    participant D as PostgreSQL

    C->>E: GET event page / availability
    E-->>C: Cached response (no origin call, no login)
    C->>A: POST /v1/sessions (user ID, password, Turnstile token)
    A->>T: siteverify (before the password check)
    T-->>A: valid
    A-->>C: Access token (15 min, device-bound) + refresh token
    C->>E: Join queue (access token + device proof checked at the edge)
    E-->>C: Signed queue token (position)
    loop every poll_after (5-30 s)
        C->>E: GET /v1/events/{event_id}/queue-entries/current (cached, no token)
    end
    C->>E: GET /v1/events/{event_id}/queue-entries/current + queue token, login (position <= now_serving)
    E-->>C: Admission token (HMAC, 10 min)
    C->>G: POST /v1/events/{event_id}/holds (admission token, Idempotency-Key)
    G->>X: Lua: take unit(s), create hold, TTL 5 min, price snapshot
    X-->>G: hold_id, amount, expires_at
    G-->>C: 201 hold (p99 < 500 ms)
    C->>G: POST /v1/orders (hold_id, payment method token, Idempotency-Key)
    G->>X: Lua: hold HELD -> IN_PAYMENT, payment_deadline = now + 10 min
    G->>K: CheckoutRequested (key = hold_id, amount from the hold)
    G-->>C: 202 Accepted, order_id, receipt
    K->>W: consume
    W->>D: 1 txn: order PENDING, units AVAILABLE -> RESERVED (conditional), attempt 1 CREATED
    W->>P: start payment (idempotency key = order_id:1:auth)
    P-->>W: customer action required
    W->>D: attempt 1 -> ACTION_REQUIRED, outbox row
    Note over W: message complete, worker moves on - nothing waits for the customer
    C->>G: GET /v1/orders/{order_id} (poll or SSE)
    G-->>C: PENDING, payment ACTION_REQUIRED, next_action, action_deadline
    C->>P: Customer enters OTP / approves in UPI app
    P->>G: Webhook: payment result (signed)
    G->>K: payment.events (key = order_id)
    K->>W: consume
    W->>D: 1 txn: attempt AUTHORISED or PAID, units RESERVED -> SOLD, order CONFIRMED, outbox row
    C->>G: GET /v1/orders/{order_id}
    G-->>C: CONFIRMED
    Note over W,P: Cards only, later and at low priority: capture (key = order_id:1:capture)
```

Three properties matter:

1. **The synchronous path (up to "201 hold") touches only Redis:** no relational database, PSP or cross-service chain, so p99 < 500 ms is achievable at 10K req/s.
2. **Money moves only on the asynchronous path**, rate-limited to the PSP budget, every step idempotent and replayable.
3. **No money is requested until the units are durably reserved in PostgreSQL for that order:** ownership is decided before payment.

### What each route requires

"Login" = a valid access token plus a device-key proof, checked locally at the gateway ([doc 8](08-authentication.md)). Bodies: [OpenAPI specification](api/openapi.yaml); choices this document leaves open are marked `x-assumption`.

| Route | Requires | Notes |
|---|---|---|
| `POST /v1/users` | Device key, Turnstile token | Creates the account (user ID, password). Auth route group, own bulkhead, off the purchase path |
| `POST /v1/sessions` | Device key, Turnstile token | Sign-in; returns access and refresh tokens. Same route group |
| `POST /v1/sessions/refresh` | Refresh token + device proof | Silent refresh, about every 10 min; no Turnstile |
| `POST /v1/events/{event_id}/queue-entries` | Login | Queue token; one position per account |
| `GET /v1/events/{event_id}/queue-entries/current` | Nothing to poll; login + queue token to collect admission | No token: one CDN object for everyone. Called queue token: returns the admission token (2.3) |
| `POST /v1/events/{event_id}/holds` | Login + **admission token** (or re-entry token, 2.3) | The only route needing it; spent when checkout starts |
| `DELETE /v1/holds/{hold_id}` | Login + owns the hold | Cancels a `HELD` basket; units return at once |
| `POST /v1/orders` | Login + owns a live hold | **No admission token:** the hold proves admission. **No amount:** the price is fixed at reserve time in the hold and sent to the PSP by the worker; a request with an amount is rejected |
| `POST /v1/orders/{order_id}/payments` | Login + owns the order | Retry, or pay again in payment recovery (doc 7, section 7.1) |
| `POST /v1/orders/{order_id}/cancellations` | Login + owns the order | `202`; units released only once the provider confirms no money moved |
| `POST /v1/orders/{order_id}/payments/status-checks` | Login + owns the order | "Back from the bank": one provider status query per attempt; the client's claim is never used |
| `GET /v1/orders/{order_id}` | Login + owns the order | An expired token is covered by the purchase grace (doc 8) |
| `GET /v1/orders` | Login | Open and recent orders: the way back from another device |
| `POST /v1/webhooks/psp/{provider}` | That provider's signature | Never shed; one path per provider |

**Status straight after checkout.** A worker writes the order row well under a second after the `202` (under load, within the 30 s queue-age limit). The `202` carries a **signed receipt** `{order_id, hold_id, user_id, accepted_at}`; the owner's `GET /v1/orders/{order_id}` with the receipt and no row yet returns `200` **`ACCEPTED`**, never `404`. The receipt is not a credential: login and ownership still apply. A receipt older than 15 minutes with no order alerts (a lost command; doc 4's stuck-hold sweep also catches it). Checkout still needs only Redis and Kafka.

## 2.3 Traffic shaping at the edge

**Order of checks at the edge:**

1. WAF and bot protection.
2. Edge rate limiting (IP, network class, device).
3. Cache: public pages (catalog, availability, shared queue status) are answered here, with no login.
4. Login check: the edge verifies the access token's signature, expiry, revocation list and device proof locally. A client that is not signed in is sent to sign in and gets no queue position.
5. Virtual waiting room: pre-queue, draw, queue token, admission token.

The edge only verifies tokens; signup, sign-in and refresh reach the auth service through the gateway's auth route group (doc 8).

**Load balancing at three levels.** *Global:* anycast routes each user to the nearest edge location. *Regional:* a managed multi-AZ L7 load balancer in front of the API gateway; it accepts only edge traffic, health-checks targets and drains connections on deploys. *Internal:* zone-aware least-request balancing between services.

### Virtual waiting room

| Aspect | Design |
|---|---|
| When active | Always on for scheduled drops (opens T-30 min). Auto-activates for any event when edge RPS or origin latency crosses a threshold, which covers unscheduled spikes |
| Pre-queue | Everyone who joins (signed in) before T-0 is placed by **random draw** at T-0: joining early gives no advantage, which removes the thundering herd at its source. Signed in after T-0: back of the queue (doc 5, section 5.6) |
| After T-0 | Approximate FIFO (per-PoP sequence blocks merged by timestamp) |
| State | **Stateless for the server.** The client holds a signed token `{event_id, user_id, device key, position, issued_at}`. The only shared state is one number per event: `now_serving` |
| Polling | `GET /v1/events/{event_id}/queue-entries/current` → `{now_serving, eta_hint, poll_after}`, one CDN object for everyone (TTL 2 s): 10M pollers cost the origin about one request per PoP per 2 s. `poll_after` is server-controlled and jittered, so one cached response can slow 10M clients |
| Admission | When `position ≤ now_serving`, the client calls the status route again with its queue token, access token and device proof. The edge checks all three name the same account and device key and mints an **admission token** (HMAC, bound to user, device key and event, 10 min; its ID is derived from the account's position, so two devices cannot produce two admissions). Not cached; a replay returns the same ID. The gateway verifies it with no lookup |
| Admission controller | Advances `now_serving` under a **rate** limit (≤ 5,000 users/s, from reservation capacity) and a **concurrency** limit tied to free stock (below). Slows or stops when the PSP breaker opens or order-queue age grows |

### Admission follows free stock, not elapsed time

A hold lives up to 15 minutes (5 to start checkout, 10 to pay; up to 15 more if a payment stays unresolved, doc 7, section 7.1), because a person must type an OTP or approve in another app. Holds do not turn over in seconds, so a steady admission rate would send people to an empty pool.

| Rule | Detail |
|---|---|
| Concurrency limit | Admitted users without a hold ≤ units in Redis pools ÷ mean units per order × 1.2 |
| Pool empty, not sold out | `ALL_HELD`: admission pauses. "All tickets are in baskets. Keep your place — some will be released." |
| Units return | Expired holds, failed payments, cancellations; admission resumes in proportion |
| `sold_out` | Set at the edge only when `sold = total` in PostgreSQL (from `order.events`); no further request reaches the origin |

Expected sell-out (estimates, until load tests): all 50K held in 0–30 s; ~70% paid by 3 min; the other 30% return over 1–15 min, re-admitted in waves; > 90% sold by ~20 min, tail to ~45 min.

### Rate limiting

**Every number here is a starting value to be tuned in load tests.** Trust order: **account > device key > IP**; a signed-in request with device proof is limited by account and device, never by IP.

| Layer | Key | Algorithm | Counters live in |
|---|---|---|---|
| Edge | IP (IPv6 /64), ASN class, device key, bot score | Vendor token bucket per PoP | Edge vendor |
| Gateway, per identity | Account, device key, order | GCRA token bucket | Cache Redis; **inside the existing Lua scripts for reserve and checkout**; in-process bucket as first line and fallback |
| Gateway, per route | Route | Adaptive concurrency (AIMD on latency) | In process |
| Business limits | Account, order, event | Checks in the Redis scripts and PostgreSQL | Inventory Redis, order DB — rules, not counters |
| Payment adapter | Provider, priority class | Priority token bucket, 1,600 calls/s (80% of contract) | Cache Redis; static per-instance share as fallback |

Responses: too fast → `429` + jittered `Retry-After`; shedding → `503` retryable (`429` on reserve), admission kept; business limit → `409` with a code (`LIMIT_REACHED`, `ATTEMPTS_EXHAUSTED`, `ADMISSION_USED`), no retry.

#### Every route

| Route | Key and limit | When exceeded |
|---|---|---|
| `POST /v1/users` | IP 10/h × address class; device 3/h; shares the global 2,000/s cap (A12) | `429`; global: "sign-in is busy" |
| `POST /v1/sessions` | IP 60/min × address class; device 5/min; global 2,000 sign-ins/s (A12). Failed attempts: account 5 per 15 min, then a 15-min lock; IP 50 per 15 min × address class | `429`; global: "sign-in is busy"; lock: `429`, `Retry-After: 900`, same message for unknown user and wrong password |
| `POST /v1/sessions/refresh` | Session 1 per 60 s (burst 3); device 10/min | `429` |
| `POST /v1/events/{event_id}/queue-entries` | Account 3/min, one position per event; device 3/min | `429` (a repeat returns the same position) |
| `GET /v1/events/{event_id}/queue-entries/current` | Device or IP 1 per 2 s, burst 10, at the edge; the call with a queue token counts in the same bucket | `429`, `Retry-After` = `poll_after` |
| Browse (catalog, availability) | IP × class, 120/min | `429` from the edge |
| `POST /v1/events/{event_id}/holds` | Account 5 per 10 s and 5 baskets per admission, **counted inside the reserve script**; route concurrency sized to 10K req/s | `429` (2–4 s); sixth basket `409 ADMISSION_USED` |
| `DELETE /v1/holds/{hold_id}` | Account 5/min | `429` |
| `POST /v1/orders` | Hold 5/min inside the checkout script; one checkout per hold (idempotent) | `429` |
| `POST /v1/orders/{order_id}/payments` | Order 5/min; business limit 3 attempts per phase | `429` or `409 ATTEMPTS_EXHAUSTED` |
| `POST /v1/orders/{order_id}/cancellations` | Order 3/min | `429` |
| `POST /v1/orders/{order_id}/payments/status-checks` | Order 6/min; one provider query per attempt | `200` with current status and **no** provider query |
| `GET /v1/orders/{order_id}` | Poll: order+device 1/s, burst 5. SSE: 2 per order, 4 per account | `429`; bounded, never shed |
| `GET /v1/orders` | Account 10/min | `429` |
| `POST /v1/webhooks/psp/{provider}` | Valid signature: **no limit**, bulkhead at 2× PSP budget. Invalid: 10/s per IP, then dropped at the edge | `503`, provider retries; sweeper covers gaps |

#### Before login, shared IPs and region scope

- **Before an account exists** (signup, sign-in, browse): device key (never trusted alone), Turnstile, bot score, failed-attempt caps, IP/ASN class and the global cap protecting the auth service's hashing CPU.
- **Bot score bands:** likely human → limits as above; uncertain → limits × 0.25, proof-of-work 2–5 s, interactive challenge; likely automated → blocked at the edge. Proof-of-work makes a device farm pay per device; one position per account removes the gain of many devices.
- **Shared IPs** (carriers, offices): IP limits apply only to unauthenticated routes, scaled by address class (mobile/shared egress × 20, residential × 1, datacentre × 0.1) and raised for addresses with many well-behaved signed-in devices. Over the limit an address is **challenged before it is blocked**; hard `429` only at 10×. Given up: an attacker in a carrier pool inherits the generous ceiling, held only by device and account limits and proof-of-work.
- **Region scope:** purchase-route counters are effectively global (an event's purchases are all in its home region); edge limits per PoP; sign-in counters per region; payment bucket per provider in the home region.

#### When the counter store is unavailable

The gateway allows 20 ms for a cache-Redis counter; on timeout or open breaker each route follows its rule; the in-process bucket always applies.

| Route | Rule | Reason |
|---|---|---|
| `POST /v1/events/{event_id}/holds`, `POST /v1/orders` | **Not affected**: counted in the inventory Redis scripts they call | The reserve path keeps two dependencies: gateway and inventory Redis |
| Order routes (payments, cancel, check, status) | **Fail open** | Money in motion; the limits that matter are in PostgreSQL |
| `POST /v1/sessions/refresh` | **Fail open** | A failed refresh must not sign someone out mid-purchase |
| `POST /v1/users`, `POST /v1/sessions` | **Fail closed to the local bucket** at ¼ normal | Failed-attempt caps must hold, or password guessing is unlimited |
| Turnstile `siteverify` fails or times out | **Fail closed**: "sign-in is busy" | An unverified sign-in is the credential-stuffing path; refresh skips Turnstile (doc 8) |
| Queue, browse | Edge counters; if those fail, fail open with proof-of-work raised | The queue still meters the origin |
| Payment adapter bucket | **Static share** (1,600 ÷ instances) | Exceeding the PSP contract hurts every order |

### Bot protection

Layered; no single control works:

1. Edge WAF and managed bot scoring (bought, not built).
2. Login required to queue; one queue position per account; purchase limits per account and per payment instrument (below).
3. Invisible challenge / proof-of-work whose difficulty rises with bot score.
4. Queue, admission and re-entry tokens bound to account, device key and event, so a copied or sold token is useless (doc 8).
5. For the highest-demand drops: pre-registration ("verified fan"), so the draw is over known accounts.
6. Post-sale velocity and graph analysis; suspicious orders cancelled via the cancellation path ([doc 7, section 7.2](07-payments.md#72-cancellation-refunds-and-chargebacks)), which refunds and returns the units.

### Purchase limits: where each is enforced

Each event sets `max_units_per_account` and `max_units_per_instrument` (a product decision, e.g. 4).

| Limit | Enforced where | On breach |
|---|---|---|
| Units per account (fast gate) | **Redis, inside the reserve script**: the account key holds units in the user's live hold and live orders; `held + bought + requested ≤ limit`. No PostgreSQL call on the reserve path | `409 LIMIT_REACHED`, nothing taken |
| Units per account (record) | **PostgreSQL, in the worker's reservation transaction, before any PSP call**, under an advisory lock on `(user_id, event_id)` | Order `FAILED` (`LIMIT_EXCEEDED`); PSP never called |
| Units per payment instrument | **PostgreSQL, when the payment result arrives** (with the provider's card/UPI fingerprint), under a lock on `(event_id, instrument_fp)` | Card: authorisation voided, may pay with another instrument. Single-step (money taken): order confirmed, **flagged for post-sale review** |

The release script (hold expiry/cancel) and the inventory releaser (order confirmed, failed or cancelled) update the account key; it is rebuilt from PostgreSQL after a Redis failover (2.4). Redis is the fast gate, PostgreSQL what holds. Given up: the instrument check runs after the bank challenge, and for single-step methods it detects rather than prevents (refusing would hold an honest family's money for days on a weak identifier; `limit.instrument.mode` switches an event to flag-only). It assumes a stable provider fingerprint (confirm per provider by contract test).

### After a failed or cancelled order: who gets another turn

> **One admission buys one checkout.** The reserve script records the admission token's ID on the account key and the checkout script marks it spent; a second reserve with a spent token gets `ADMISSION_USED`. A basket that expires or is cancelled *before* checkout does not spend the token.

| How the order ended | Whose doing | Next |
|---|---|---|
| `UNITS_UNAVAILABLE`; basket lost in a Redis or regional failover | Ours | **Priority re-entry** |
| `PAYMENT_UNRESOLVED` (no definite provider answer by the resolution limit) | Provider's or bank's | **Priority re-entry**; a later bank success is refunded automatically |
| `ATTEMPTS_EXHAUSTED`, `PAYMENT_TIMEOUT`, `CUSTOMER_CANCELLED`, unpaid `PAYMENT_RECOVERY` | Customer had their turn | **Rejoin at the back** |
| `LIMIT_EXCEEDED` | — | Nothing further for this event |

A **re-entry token** has the admission-token format, marked `reentry`, bound to user and event, 10 minutes, single use (ID = `order_id`, or `hold_id` for a lost basket). It comes in the order-status response, or from the purchase service refusing a missing hold during a declared rebuild. It skips the queue, not the stock, and counts against the admission concurrency limit, displacing a new admission instead of adding load (rate on the drop dashboard). The failed order's units return to the shared pool. Given up: a customer declined three times by a faulty bank loses their place; a bank fault cannot be told reliably from a customer error.

### Request coalescing

| Layer | Technique |
|---|---|
| CDN | Request collapsing (concurrent misses → one origin request) and `stale-while-revalidate` |
| Service | Go `singleflight`: concurrent callers for the same key share one backend call |
| Data | Availability computed once every 500 ms by an aggregator and published; readers never trigger a computation |

## 2.4 Inventory reservation design

### Model: every unit is a token

Each sellable unit has an ID, including general-admission (GA) stock; a seat is a unit with a location. No single `available = available - 1` row or key to contend on; buyers take distinct tokens.

| Where the unit is | Redis | PostgreSQL `inventory_unit.status` |
|---|---|---|
| Free | In a pool | `AVAILABLE` |
| In a basket | Hold `HELD` | `AVAILABLE` |
| Being paid for | Hold `IN_PAYMENT` | `RESERVED` (for one `order_id`) |
| Sold | No hold | `SOLD` |
| Returned (failed payment, cancellation) | Back in a pool | `AVAILABLE` |

### Redis data layout (per event)

| Key | Type | Content |
|---|---|---|
| `inv:{evt:B}:pool` | SET | Available unit IDs in bucket `B` (GA), `B` = 0..N-1 |
| `seat:{evt:S}:<seat_id>` | STRING | `hold_id` (seated events, set with `NX`), `S` = section. Expires only while the hold is `HELD` |
| `acct:{evt:H}:<user_id>` | HASH | Purchase-limit and admission state: `hold`, `o:<order_id>` units per live order, admission `jti` / `spent` / `n` (baskets), `rl` (rate-limit window). `H = hash(user_id) mod N` |
| `hold:{evt:B}:<hold_id>` | HASH | `user_id, unit_ids, amount, currency, state (HELD / IN_PAYMENT), expires_at, payment_deadline, attempts, cancelling` |
| `holds:exp:{evt:B}` | ZSET | `hold_id` scored by next reaper check |
| `idem:{evt:B}:<key>` | STRING | Stored response for an idempotency key, TTL 24 h |
| `outbox:{evt:B}` | STREAM | `HoldCreated / HoldReleased / HoldExpired` |

The `{evt:B}` hash tag pins a bucket's keys to one slot for one atomic script; for seated events the bucket is the section, so a hold and its seats share a slot.

### Atomic hold (one Lua script, one round trip)

```
reserve(bucket, user_id, qty, price, idem_key, ttl, token_id, limit):
  if idem:<key> exists           -> return stored response      (idempotent replay)
  if acct.rl over 5 in 10 s      -> return RATE_LIMITED         (per-account rate limit, no other store)
  if acct.hold exists            -> return that hold            (one hold per user per event)
  if acct.spent == token_id      -> return ADMISSION_USED       (one admission, one checkout)
  if acct.n >= 5                 -> return ADMISSION_USED       (5 baskets per admission)
  if sum(acct.o:*) + qty > limit -> return LIMIT_REACHED        (purchase limit per account)
  reclaim up to 10 expired HELD holds from holds:exp (lazy release)
  if SCARD(pool) < qty           -> return SOLD_OUT_IN_BUCKET
  units = SPOP(pool, qty)
  write hold hash (state = HELD, amount = qty x price + fees), ZADD holds:exp, XADD outbox, SET idem:<key>
  HSET acct hold = (hold_id, bucket, qty), jti = token_id, n = n + 1
  return hold_id, units, amount, expires_at
```

A script runs atomically: no check-then-act window.

- **Account key in another slot.** GA requests go to the user's home bucket first (one script). When units come from another slot it becomes **claim** (home bucket, 10 s expiry) → **take** (other bucket) → **confirm** (home). A crash leaves a claim that expires; a lost confirm could briefly allow a second hold, stopped by the PostgreSQL limit check and expiring in 5 minutes.
- **Seated events.** The take is `SET seat:<id> hold_id NX PX (ttl + 30 s)` per seat, all-or-nothing. The expiry is a basket backstop only, **removed at checkout** (`PERSIST`), so a seat being paid for or sold never frees itself by time.

### Hold timers and release

| Timer | Value | Why |
|---|---|---|
| Hold TTL (`HELD`) | 5 min | Review the basket and press pay |
| Payment window (`IN_PAYMENT`) | `payment_deadline` = checkout + 10 min; **not extended by retries or customer actions** | Queue wait (≤ 30 s), an OTP or UPI approval, up to three attempts |
| Maximum hold life | 15 min normally; 30 min at most if a payment stays unresolved (5 + 10 + 15) | Bounds how long a unit is out of the pool unsold |
| Resolution limit | `payment_deadline + 15 min`, per event (doc 7, section 7.1) | Longest wait for a definite provider answer; then the order closes, units return |
| Operational extension | Deadlines of **all** open holds and orders extended by an incident's length (PSP breaker open, Redis rebuild, regional failover, `checkout.pause`, `hold.ttl.extend`) | Customers must not lose tickets to our outage; the only way a hold outlives the figures above |
| Customer-action deadline per attempt | Card challenge 5 min, UPI 5 min, net banking / wallet 6 min; never after `payment_deadline − 30 s` | Room for a second attempt |
| New-attempt cut-off | Not with < 2 min left | Don't start what cannot finish |
| Reaper check for `IN_PAYMENT` | `payment_deadline + 2 min` | Safety net only |

| Event | Action |
|---|---|
| Checkout started | Script moves `HELD → IN_PAYMENT`, sets `payment_deadline`, marks the admission token spent; an expired hold is refused before money is requested. Seated: every seat key must still carry this `hold_id`, and loses its expiry |
| `HELD` hold times out or is cancelled | Release script returns units. A **reaper** scans the expiry ZSET every second, and the reserve script reclaims a few per call, so release does not depend on the reaper |
| `IN_PAYMENT` hold | **Never released by time alone.** Released by the order's `FAILED` (units back to the pool) or `CONFIRMED` (hold deleted) event from the PostgreSQL outbox. A customer cancel only flags it `cancelling` |
| `IN_PAYMENT` past `payment_deadline + 2 min` | Reaper asks PostgreSQL; releases only if no order exists, or it is terminal with units `AVAILABLE`. Present 2 min past the resolution limit → stuck-hold signal |
| Order confirmed | Hold deleted; units `SOLD`; seat keys stay without expiry; account key held → bought. Units return only via cancellation ([doc 7, section 7.2](07-payments.md#72-cancellation-refunds-and-chargebacks)) |
| Order failed or cancelled | PostgreSQL sets units `AVAILABLE` and emits `UnitsReleased`; the inventory releaser returns them to Redis idempotently and updates the account key |

Returns always go **PostgreSQL first, Redis second**: a unit is never offered in Redis while PostgreSQL records it as reserved or sold.

### Hot-key handling

- **Tokenised units** spread contention over 50K members instead of one counter.
- **Bucketing**: N pools (default 16) on different slots. A request goes to `hash(user_id) mod N`, tries up to two others if empty, then a sweeper path checks all; near sell-out the edge shows "few left", so the slower tail is acceptable.
- **Admission control is the real protection:** at ≤ 10K reserve req/s one Redis primary could carry the load; bucketing is headroom.
- **Seat maps**: per-seat keys, hash-tagged per section, so a popular event spreads naturally.
- **Read side**: availability reads never touch the pools; they read the 500 ms snapshot.

### Redis is the gate, PostgreSQL is the record

Redis replication is asynchronous, so a failover can lose the newest holds. The design assumes it will:

- A worker's first step, **before any PSP call**, is one PostgreSQL transaction that inserts the order and runs `UPDATE inventory_unit SET status='RESERVED', order_id=$1 WHERE unit_id=$2 AND status='AVAILABLE'` per unit. The first commit owns the units.
- An order that loses goes to `FAILED` (`UNITS_UNAVAILABLE`); **the PSP is never called**, so there is nothing to void or refund.
- Confirmation is `... SET status='SOLD' WHERE status='RESERVED' AND order_id=$1`, which cannot be lost to another buyer.

A Redis failure can cost a few customers an unpaid basket and delay a retry; it cannot double-sell or charge for a unit someone else gets.

### Rebuild after a Redis failover

Order matters: rebuilding pools before in-flight checkouts reach PostgreSQL would put their units back on sale.

| Step | Action |
|---|---|
| 1 | Admissions pause; reserve and checkout return `503` retryable for affected buckets; the waiting room holds users |
| 2 | Replica promoted (≤ 15 s) |
| 3 | **Drain first:** workers consume `checkout.commands` up to the failover offset (bounded by the 30 s queue-age stop). Every accepted checkout is now `RESERVED` in PostgreSQL or failed |
| 4 | Pools = PostgreSQL `AVAILABLE` units minus units of live `HELD` holds replayed from `inventory.holds`. Seated: keys without expiry for every `RESERVED`/`SOLD` seat; keys with remaining time for replayed `HELD` seats |
| 5 | Holds **recreated**: `HELD` from the hold log with original expiry; `IN_PAYMENT` from PostgreSQL `PENDING` orders with deadline, attempt count and cancel flag. Account keys from PostgreSQL live orders plus replayed holds |
| 6 | Counts verified (`pool + HELD = AVAILABLE`, `IN_PAYMENT = RESERVED`); admissions resume at a reduced rate |

If step 3 cannot complete, the rebuild subtracts the units named in unconsumed `CheckoutRequested` commands; it never proceeds on the hold log alone.

Customer impact: queued users wait longer; relayed baskets are restored; a basket not yet relayed is lost and its owner **re-admitted with priority**; accepted checkouts show `ACCEPTED` longer; **customers already paying are unaffected** (workers, webhooks and confirmation do not read Redis), and a retry during the rebuild is served from the read model, the worker re-checking PostgreSQL. Replays find the restored hold or derive the same `order_id`, so nothing duplicates.

## 2.5 Asynchronous order pipeline

### Queue or log: a log (Kafka)

A replayable log absorbs bursts in front of the flat PSP budget, can be rewound after a bug (a queue deletes on ack), feeds independent consumers (workers, projector, notifications, analytics, invariant checker), keeps per-key order and is the reconciliation timeline ([ADR-0006](adr/0006-kafka-order-log.md)).

### Topics and partitioning

| Topic | Key | Partitions | Notes |
|---|---|---|---|
| `inventory.holds` | `hold_id` | 64 | Relayed from the Redis stream outbox |
| `checkout.commands` | `hold_id` | 64 | `CheckoutRequested`, `PaymentAttemptRequested`, `PaymentCheckRequested`, `OrderCancelRequested`. Same key, so a cancel is always read after its checkout |
| `payment.events` | `order_id` | 64 | PSP webhooks, status-query results and deadline events from the sweeper, re-drives from the reconciler |
| `order.events` | `order_id` | 64 | Relayed from the PostgreSQL outbox; includes `UnitsReleased` |
| `ops.commands` | `order_id` | 8 | Operator actions on orders, only from the operations API, with actor and approver |
| `ops.audit` | actor | 8 | Append-only operator audit; also copied to write-once storage |
| `*.retry`, `*.dlq` | same | 8 | One of each per source topic (below) |

**The key is never `event_id`** (a hot drop on one partition and consumer); `hold_id` / `order_id` spread an event over all partitions and keep each purchase in order. Correctness does not rely on cross-topic ordering: every handler takes the order row lock and applies a conditional transition. Settings: RF 3 across AZs, `min.insync.replicas=2`, idempotent producers with `acks=all`.

**Retries and dead letters.** Permanent errors (bad data, broken constraint) dead-letter at once; temporary ones get up to 5 retries via the retry topic, exponential backoff with full jitter, ~60 s in total (assumptions), then dead-letter. Dead-lettering alone never releases units or refunds: no payment started → hold released, order `FAILED`; a payment may have started → units stay `RESERVED` until a PSP lookup by reference resolves it ([doc 3, section 3.7](03-scalability-fault-tolerance.md#37-partial-failures)). Alerting, re-drive: doc 4.

### Worker throughput: concurrency inside a partition

**Two worker groups**, two deployments of one order-worker image (same code, state machines, tables), each its own consumer group: **checkout workers** consume `checkout.commands` and wait on the PSP (slow); **payment-result workers** consume `payment.events`, one transaction per message (fast, and urgent: they confirm paid orders). A shared window would let a PSP slowdown delay confirmations (split rule, 2.6). Each scales on its topic's lag age with its own PgBouncer pool limit; payment-result workers have their own window (8 per partition, assumption). The two topics are not mutually ordered: a result arriving before its order row is retried (bounded, above).

One message at a time with a 500 ms mean PSP call (A13, unsourced) gives 2 starts/s per partition, ≈ 130/s over 64 — a tenth of the 1,200/s budget, which needs 600 calls in flight at the mean, 2,400 at the 2 s p99 (A1).

**Decision:** process **concurrently inside a partition, in order per key**:

| Aspect | Design |
|---|---|
| Ordering | In-process lane by key hash, one message at a time: a purchase stays in order, different purchases run concurrently |
| Window | Checkout workers: ≤ **40 in flight per partition**: 64 × 40 = 2,560, just above the 2,400 needed at p99. A full window pauses the partition |
| Offset commit | The highest offset below which **every** message has completed; never past one in flight. About once a second and on rebalance |
| Database | No transaction open across a provider call (write, commit, call, write the answer), so 2,560 in flight need far fewer connections |
| Ceiling | min(PSP budget 1,200/s, 2,560 ÷ mean latency). Above ~2.1 s mean, workers bind, lag age grows, admission slows (30 s rule); at p99 > 8 s the breaker opens |

Given up: a crash or rebalance redelivers up to a window (idempotent handlers, PSP calls reuse keys; repeats spend budget); one slow call holds back its partition's commit point (bounded by the 10 s provider timeout); the custom consumer loop needs the most testing (doc 4). The alternative, ~2,400 partitions per topic, cannot be reduced later ([ADR-0006](adr/0006-kafka-order-log.md)).

### Idempotency

At-least-once delivery, exactly-once effects, as every step is idempotent: client `Idempotency-Key` (stored response replayed); `order_id` derived from `hold_id` (`<event_id>.<uuid>`, 2.6) with `ON CONFLICT DO NOTHING` and conditional unit updates; attempt key `(event_id, order_id, attempt_no)`; PSP key `order_id:n:<operation>`; conditional transitions (`WHERE state = <expected>`); webhooks signature-verified and de-duplicated on `(provider, PSP event ID)` in the applying transaction; transactional outbox, consumers de-duplicating on `event_id`. Full table: [doc 3, section 3.6](03-scalability-fault-tolerance.md#36-idempotency-and-exactly-once-effects).

### Two state machines: the order and its payment attempts

An order can have several payment attempts (a declined card, then UPI); separate attempts allow a retry without a second order or charge ([ADR-0008](adr/0008-customer-action-and-payment-attempts.md)).

**Order**

```mermaid
stateDiagram-v2
    [*] --> ACCEPTED: 202 returned (no row yet)
    ACCEPTED --> PENDING: order row + units RESERVED (1 txn)
    ACCEPTED --> FAILED: units unavailable or over the purchase limit (PSP never called)
    PENDING --> CONFIRMED: an attempt is AUTHORISED or PAID, units SOLD (1 txn)
    PENDING --> FAILED: no payment kept (exhausted, timed out, cancelled or unresolved), units AVAILABLE
    CONFIRMED --> PAYMENT_RECOVERY: capture failed for good
    PAYMENT_RECOVERY --> CONFIRMED: a new attempt is PAID
    PAYMENT_RECOVERY --> CANCELLED: not paid by the recovery deadline
    CONFIRMED --> CANCELLED: customer, fraud or operations
    CONFIRMED --> DISPUTED: chargeback opened
    DISPUTED --> CONFIRMED: dispute won
    DISPUTED --> CANCELLED: dispute lost
    FAILED --> [*]
    CANCELLED --> [*]
```

| Order state | Units | Customer sees |
|---|---|---|
| `ACCEPTED` | Held in Redis | "We have your request" |
| `PENDING` | `RESERVED` | "Complete your payment" (bank challenge or retry) |
| `CONFIRMED` | `SOLD` | Tickets issued now, whatever the payment method |
| `PAYMENT_RECOVERY` | `SOLD` | "Pay again within 60 minutes to keep your tickets" (tickets suspended) |
| `DISPUTED` | `SOLD` | Tickets frozen until the dispute is decided |
| `FAILED` | `AVAILABLE` | "Not purchased. You have not been charged" (or "a refund is on its way"). `close_reason` decides what they may do next (2.3) |
| `CANCELLED` | `AVAILABLE` | Cancelled after confirmation; payment voided or refunded |

**Payment attempt**

```mermaid
stateDiagram-v2
    [*] --> CREATED
    CREATED --> ACTION_REQUIRED: PSP needs the customer (OTP, UPI approval)
    CREATED --> AUTHORISED: card, no challenge
    CREATED --> DECLINED
    CREATED --> UNKNOWN: PSP timeout
    ACTION_REQUIRED --> AUTHORISED: card challenge passed
    ACTION_REQUIRED --> PAID: single-step method approved
    ACTION_REQUIRED --> DECLINED: challenge failed
    ACTION_REQUIRED --> EXPIRED: deadline passed, PSP confirms not paid
    ACTION_REQUIRED --> UNKNOWN: PSP cannot say
    ACTION_REQUIRED --> CANCELLED: closed at the PSP on request, confirmed unpaid
    UNKNOWN --> ABANDONED: resolution limit reached, order closed
    UNKNOWN --> AUTHORISED: resolved
    UNKNOWN --> PAID: resolved
    UNKNOWN --> DECLINED: resolved
    AUTHORISED --> PAID: capture ok
    AUTHORISED --> CAPTURE_FAILED: capture declined or authorisation expired
    AUTHORISED --> VOIDED: voided before capture (cancellation or instrument limit)
    PAID --> REFUNDED: cancellation, or an extra payment reversed
    PAID --> CHARGED_BACK: dispute lost
```

`CREATED`, `ACTION_REQUIRED` and `UNKNOWN` are **active** (money may still move); `AUTHORISED` and `PAID` are **kept**; the rest are closed. `ABANDONED` is the only one closed **without** a definite answer; a later success is reversed (doc 7, section 7.1). A closed-unpaid attempt reporting success later is kept if the order is still `PENDING` with none kept (first success wins), else reversed.

## 2.6 Which data lives where

| Store | Data | Why this store |
|---|---|---|
| **CDN / edge KV** | Static assets, event pages, catalog JSON, availability snapshot, queue status, `sold_out` flag | Closest to users; absorbs 95%+ of requests; up when the origin is not |
| **In-memory (Redis Cluster)** | *Inventory cluster:* pools, seat keys, holds with TTL, expiry index, account keys, idempotency responses. *Cache cluster (separate, shared infrastructure):* rate-limit counters, catalog cache, availability snapshot, PSP token bucket | Sub-millisecond atomic operations and native TTL. Nothing here is the only copy of something we cannot lose |
| **PostgreSQL, order database** | `inventory_unit`, `orders`, `order_items`, `payment_attempts`, `refunds`, `instrument_usage`, `psp_events`, `outbox` | Money and ownership need transactions, unique constraints and conditional updates (`AVAILABLE` → `RESERVED` only if still available). Writes are bounded by the PSP budget, within one primary. Written only by order-core workers via PgBouncer; no request-serving service connects |
| **PostgreSQL, catalog database** | Event configuration, price list, purchase limits | Small, rarely written, read through caches; shares nothing with the order database |
| **Key-value: DynamoDB, on-demand capacity** (or the cloud's equivalent) | Sessions, user store (account ID, user ID, password hash, created-at) and queue pre-registrations (the large load), order-status read model, ticket wallet. Sessions and users in separate tables and credentials | Single-key lookups, no joins. Keeps sign-in and polling off PostgreSQL: refresh alone is ~17K writes/s (derived: 10M users refreshing a 15-min token about every 10 min). Native TTL for sessions and pre-registrations; near-zero cost between drops. Pre-warmed before a drop: a cold on-demand table throttles on a sudden jump |
| **Event log (Kafka)** | Holds, checkout commands, payment and order events | Burst buffer, replay, fan-out, audit trail |
| **Analytics (ClickHouse / warehouse + object storage)** | Funnel, sell-through, payment success by method, bot signals, finance | Columnar scans, fed from Kafka; never queries production |

### Order database essentials

Every table is `PARTITION BY LIST (event_id)`; every primary key and unique index starts with `event_id` (PostgreSQL requires it). No DEFAULT partition, so a row for an unloaded event fails loudly. Constraints carrying the strict guarantees:

```sql
-- inventory_unit: PK (event_id, unit_id); status IN ('AVAILABLE','RESERVED','SOLD'); order_id set while RESERVED/SOLD
-- orders: PK (event_id, order_id); order_id = UUIDv5(hold_id); amount computed by the server from the hold

ALTER TABLE orders ADD UNIQUE (event_id, hold_id);                       -- one order per hold

CREATE UNIQUE INDEX one_live_order_per_unit ON order_items (event_id, unit_id)
  WHERE released_at IS NULL;                                             -- no double-sell

CREATE UNIQUE INDEX one_active_attempt ON payment_attempts (event_id, order_id)
  WHERE state IN ('CREATED','ACTION_REQUIRED','UNKNOWN');                -- one attempt where money may move

CREATE UNIQUE INDEX one_kept_payment ON payment_attempts (event_id, order_id)
  WHERE state IN ('AUTHORISED','PAID');                                  -- at most one payment kept

-- payment_attempts also: UNIQUE (event_id, order_id, client_key), UNIQUE (event_id, provider, psp_payment_id)
-- psp_events: PK (event_id, provider, psp_event_id)                     -- webhook de-duplication
-- outbox: PK (event_id, outbox_id), written in the same transaction as the state change
```

**Partitioned by event, not sharded.** Partitioning is for lifecycle and index size (a finished event is detached and archived in one step); writes are capped by the PSP budget (about 3,700 commits/s): one primary per home region carries them. The order ID contains the event (`<event_id>.<uuid>`), so lookups find their partition. Derivation and archival: [doc 3, section 3.2](03-scalability-fault-tolerance.md#32-sharding-and-partitioning).

### Services and domains

About twenty small Go services and workers, those on the customer path deployed and scaled separately (bulkheads, doc 3, section 3.5), talking mostly through Kafka. Synchronous calls only where a customer waits (gateway → purchase service) and from workers to the payment adapter.

**Not a database per service, on purpose.** A store is owned by a **domain**, a small group of deployables sharing one model and code module; sharing stops at the domain. Confirmation is one PostgreSQL transaction moving attempt, units and order together; splitting those tables would need a saga and reopen "charged without an order" ([ADR-0011](adr/0011-shared-order-database.md)).

| Domain | Store it owns | Deployables |
|---|---|---|
| **Edge and admission** | Edge KV (`now_serving`, sale-state flags); tokens are held by the client | Edge (bought), admission controller, API gateway |
| **Identity** | User store, session store; signing keys | Auth service (Turnstile bought) |
| **Catalog and availability** | Catalog database | Catalog and availability service, availability aggregator |
| **Inventory gate** | Inventory Redis | **Purchase service** (one deployment), **inventory jobs** (hold reaper, inventory releaser, hold-stream relay) |
| **Order core** | Order database | Order workers (checkout, payment-result), **order-core jobs** (deadline sweeper, capture, refund, outbox relay), event loader |
| **PSP integration** | None | Payment adapter, webhook service |
| **Read side** | Read model; notification log | Read-model projector, notification service |
| **Assurance** | Its own findings | Reconciler, invariant checker |
| **Operations** | Flag store, audit log | Operations API |

Rules:

1. **Every store has one owning domain; no deployable writes outside its domain.** Others learn of changes from Kafka.
2. **Cross-domain reads are listed, read-only:** hold reaper and Redis rebuild → order database; purchase service → read model (its schema is a versioned contract); reconciler → order database, Redis counts and PSP ledgers; event loader → catalog; edge and gateway → public keys and revocation list; every deployable → flag store (pushed, cached locally: switches work when the operations API does not).
3. **Inside the order core**, each role has its own database role with the narrowest grants (capture cannot touch `inventory_unit`; sweeper and relay cannot change an order); all transition SQL lives in one shared Go module.
4. **Each Kafka topic has one producing domain**, except `payment.events` (webhook service, sweeper, reconciler), consumed only by the payment-result workers.

| Deployable | What it does | Writes | Scales on |
|---|---|---|---|
| **API gateway** | Verifies access tokens, device proofs, admission/re-entry tokens locally; rate limits; priority shedding | Rate-limit counters | In-flight requests; pre-warmed |
| **Admission controller** | Advances `now_serving`; sets `ALL_HELD`, `sold_out`; slows on breaker, queue age, low capacity | Edge KV | Fixed, 3 replicas, one leader |
| **Auth service** | Signup, sign-in (Turnstile check, Argon2id), refresh, logout, revocation; publishes public keys and revocation list | User store, session store, signing keys (KMS) | Sign-in/refresh rate; pre-scaled (~100 cores at the sign-in cap, doc 8) |
| **Catalog and availability service** | Serves CDN misses | Catalog cache | Edge request rate |
| **Availability aggregator** | Snapshot every 500 ms | Availability snapshot | Fixed, one leader per event group |
| **Purchase service** (one deployment, three request pools) | *Reserve:* `POST /v1/events/{event_id}/holds`, `DELETE /v1/holds/{hold_id}` (the brief's reservation service). *Write:* checkout, payments, cancel → `202`; status-checks → `202` if it queues a provider query, else `200`. *Status:* `GET /v1/orders/{order_id}` (poll/SSE), `GET /v1/orders` | Pools, seat keys, holds, account keys, idempotency, stream outbox; produces `checkout.commands`; reads read model | Pre-warmed from waiting-room size; then reserve-pool use, CPU as backstop |
| **Inventory jobs** (one deployment) | Hold reaper; inventory releaser (applies order outcomes to Redis); hold-stream relay | Redis pools, holds, keys; produces `inventory.holds` | Releaser lag age |
| **Order workers**: checkout and payment-result (two deployments, one image) | Order and attempt state machines. *Checkout:* purchase limits, start payments, cancel. *Payment-result:* confirm, fail | `orders`, `order_items`, `inventory_unit`, `payment_attempts`, `instrument_usage`, `psp_events`, `outbox` | Own topic's lag age, own PgBouncer limit; window 40 / 8 per partition |
| **Order-core jobs** (one deployment) | Capture (deferred, low priority); refunds and voids; deadline sweeper (publishes to `payment.events`); outbox relay | `payment_attempts`, `refunds`, `orders` (capture outcomes), `outbox` marker; produces `order.events` | Capture backlog age |
| **Event loader** | Inserts `inventory_unit` rows before a sale; schedules pre-warming | `inventory_unit` (insert only) | Calendar |
| **Payment adapter** | The only path for PSP calls: breakers, priority token bucket, timeouts, routing per provider | Token-bucket state | Fixed, sized to the PSP budget and 2,560 concurrent calls; pool per provider |
| **Webhook service** | Verifies signature, stamps provider, publishes; no database connection | Produces `payment.events` | Request rate; never shed |
| **Read-model projector**, **notification service** | Order-status read model and wallet; email and push | Read model; delivery log | Lag age |
| **Operations API** | The only way an operator changes anything; checks role and second approval, writes audit | Flag store, `ops.audit`, `ops.commands` | Fixed, 3 replicas |
| **Reconciler**, **invariant checker** | Compare PSP ledgers, orders, units, Redis counts; stream oversell / extra-payment / paid-no-order checks; can set `sale.pause` | Findings; reconciler produces `payment.events` | Fixed / with partitions |

Design notes:

- **The payment adapter is a service, not a library**: one PSP budget is enforced across four kinds of caller, at the cost of one more hop (own bulkhead, pool per provider).
- **The sweeper and reconciler change nothing themselves**: they publish to `payment.events` and the payment-result workers apply the transition, so order, capture and refund workers are the only writers of order, attempt and unit state.
- **Background jobs run as roles in one deployment per domain** ([ADR-0013](adr/0013-cost-and-idle-capacity.md)): seven jobs in two deployments, each role with its own pools, database role, metrics, on/off flag and panic recovery. Given up: shared release and crash radius; one workload identity reaches every role's credentials. A stalled job delays outcomes, never makes them wrong (strict guarantees live in PostgreSQL and the Redis scripts). Any role can be split out by configuration (`JOB_ROLES`).
- **The purchase service is one deployment** (reservation, checkout and order-status APIs). **Split rule:** a workload gets its own deployment only if its work can slow others in the same pod. No purchase route meets it: each request is one Redis script call plus at most one Kafka append or read-model lookup (or a mostly idle SSE stream). The order workers do meet it, hence two worker groups (2.5). **Three request pools** (reserve, writes, status) have their own concurrency limits: a status flood cannot take a reserve or checkout slot. SSE streams are capped per pod; beyond that, a poll answers. **Readiness is gated on inventory Redis only**: a Kafka or read-model outage makes writes or status answer `503` (status with `poll_after`) without leaving rotation; reserve keeps serving. Status load is bounded by orders in the sale (~25K for the hot item), not the 10M in the queue, who poll the CDN. Given up ([doc 5, section 5.6](05-tradeoffs.md#56-smaller-trade-offs-taken)): one failure unit for every purchase route, one identity holding Redis, Kafka and read-model credentials. Gained: one service to build, test, deploy and own, one hold and receipt implementation; split if a load test shows a route meeting the rule.

## 2.7 Caching strategy

| Layer | What | TTL / policy | Invalidation |
|---|---|---|---|
| **CDN** | Static assets | 1 year, content-hashed names | New file name |
| | Event page, catalog JSON | 60 s + `stale-while-revalidate=300` + `stale-if-error=3600` | Purge by surrogate key on edit |
| | Availability summary (coarse buckets per section) | 1 s + `stale-while-revalidate=5` + `stale-if-error=30` | Time only |
| | Queue status | 2 s | Time only |
| **Redis** | Availability snapshot per event | Rewritten every 500 ms by the aggregator | Overwrite |
| | Catalog objects | 5 min, jittered ±10% | Event-driven delete on change |
| **Local in-process (Go)** | Event config, price list, catalog, availability snapshot | 250 ms – 5 s, jittered, with `singleflight` | Time; config changes pushed by pub/sub |

Rules so the cache is not a failure mode:

- **Never expire in sync**: jitter every TTL.
- **Never let a miss stampede**: CDN collapsing, `singleflight`, serve stale while one caller refreshes.
- **Never compute on read**: hot values (availability) are pushed on a timer.
- **Cache the "no"**: `sold_out` at the edge makes the day's most common answer free.
- **Never cache a decision**: reserve and checkout are not cached; only idempotent responses are stored.
- **Never cache per-order status at the CDN**: it carries the bank challenge.

## 2.8 Pre-warming vs. autoscaling

| | Scheduled drop | Unscheduled spike (viral or bot) |
|---|---|---|
| Edge | Waiting room opens at T-30 min | Auto-activates when edge RPS > 3× rolling baseline or origin p99 breaches; the edge is the buffer |
| Stateless services | Floor raised to planned peak at T-30 min from pre-registration counts; ceiling kept ≥ 1.3× the floor (assumption), so a drop above forecast still scales; scale-in blocked until T+60 min | Request path (gateway, purchase service) always holds 5× baseline, above the 3× waiting-room trigger. More capacity arrives at node-provisioning speed while the waiting room holds users and admission follows ready capacity |
| Redis | Resized to drop size at T-3 days, while idle (no resharding under load); keyspace loaded and verified at T-60 min; resized back after T+24 h | Baseline size; admission capped at its measured capacity |
| Kafka | Partitions fixed (64); both worker groups scaled at T-30 min | Each group autoscales on its lag age; brokers stay at the RF 3 floor |
| PostgreSQL | Event partitions created at load; PgBouncer limits set; replica lag checked; no schema change within 24 h | Nothing to scale: writes capped by design |
| CDN | Hot objects pre-fetched to PoPs | — |
| PSP | Advance notice; limit confirmed | Circuit breaker and admission throttle |
| Regional load balancer | Pre-warmed to planned peak: it cannot scale itself through a 2K → 500K req/s jump in 30 s | Sized for the 5× baseline floor; the waiting room caps what passes the edge |
| Connections | Pools, TLS sessions and JIT paths warmed by synthetic traffic at T-10 min | Kept warm by the baseline |

**Cost:** between drops nothing stays at drop size except what cannot be resized safely (PostgreSQL) or is at its floor (Kafka brokers). The standby region mirrors the home region's current size ([ADR-0013](adr/0013-cost-and-idle-capacity.md)).

**Position:** pre-warm everything predictable; the waiting room, not autoscaling, is the safety net for the rest. Autoscaling is for cost after the first minute, not survival in the first 30 seconds ([ADR-0004](adr/0004-prewarm-vs-autoscale.md)).

## 2.9 Payments, cancellation and refunds: summary

Full design: [doc 7](07-payments.md). Relied on here:

| Topic | Design |
|---|---|
| Hardest case | The customer must act on every payment and common methods cannot be voided; India is the worked example (A8) |
| Ordering rule | Reserve units durably in PostgreSQL → take payment → confirm → capture |
| Customer action | "Start payment" usually answers *action required*; the attempt parks as `ACTION_REQUIRED`; the result comes by webhook on `payment.events` |
| Attempts | Up to 3 per order before confirmation, each with its own PSP key `order_id:n:<operation>`; at most one active attempt and one kept payment |
| Deadlines | Hold 5 min; payment 10 min from checkout; no definite answer → closed 15 min later, late success reversed |
| Single-step methods | UPI, net banking, some wallets take money at once: late or extra successes are refunded, not voided |
| PSP budget | 1,600 calls/s, about 1,200 payment starts/s. Card capture is deferred at lowest priority; tickets do not wait for it |
| Cancellation | Before confirmation: units released only once the provider confirms no money moved. After: one transaction cancels the order and returns units; a void or refund follows, with retries |
| Chargebacks | Order becomes `DISPUTED`; tickets revoked only on a lost dispute, by policy |

## 2.10 Authentication and access control: summary

Full design: [doc 8](08-authentication.md); decision: [ADR-0012](adr/0012-authentication-and-sessions.md).

| Topic | Design |
|---|---|
| Rule | State changes and personal data need an access token and device proof, else `401` at edge or gateway; only public cached content, signup and sign-in are anonymous |
| Customer identity | Our auth service: user ID, password (Argon2id), Turnstile; 15-minute signed access token, rotating refresh token |
| Verification | Local at edge and gateway (cached public keys, pushed revocation list); nothing on the reserve path calls the auth service |
| Device key | Tokens carry its thumbprint, requests a signed proof: a copied or sold token fails |
| Sign-in | Own route group, service, store and limits; positions drawn at T-0 |
| During a purchase | Purchase routes accept a token up to 45 min past expiry; orders belong to the account, not the session |
| Services | Workload identity per deployable, mutual TLS with allow-lists, rights per the ownership rules in 2.6 |
| Operators | SSO with MFA, roles, a second approver for dangerous actions, audit trail; all through the operations API |
| Data protection | No card data (provider token only), encryption in transit and at rest, IDs only in logs and Kafka: [doc 8, section 8.6](08-authentication.md#86-data-protection) |
