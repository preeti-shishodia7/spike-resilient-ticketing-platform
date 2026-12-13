# 7. Payments, Cancellation and Refunds

This document holds the payment design in full: how a payment is started and resumed, what happens when the customer must act, retries and switching method, deadlines, single-step methods, the PSP call budget, capture, and what happens to orders that are cancelled, refunded or disputed. The short version is in [doc 2, section 2.9](02-architecture.md#29-payments-cancellation-and-refunds-summary).

The platform is global and payment rules differ by market. The design is built for the hardest case it must handle: a market where the customer must act on every payment and where the most common methods take the money in one step and cannot be voided. India is that case and is used as the worked example throughout (assumption A8 in [doc 1](01-problem-and-goals.md)). Where a market asks for less — a card payment that is authorised with no challenge — the same state machines apply and the `ACTION_REQUIRED` step is simply not entered.

Decisions are recorded in [ADR-0007](adr/0007-authorize-capture-idempotency.md), [ADR-0008](adr/0008-customer-action-and-payment-attempts.md), [ADR-0009](adr/0009-cancellation-refunds-chargebacks.md) and [ADR-0010](adr/0010-deferred-capture-and-psp-budget.md).

## 7.1 Payments: customer action, attempts and methods

### The ordering rule

> **Reserve durably → take payment → confirm → capture.**
> Ownership of the units is decided in PostgreSQL before any money is requested. Money is captured only after the order is confirmed.

Decision records: [ADR-0007](adr/0007-authorize-capture-idempotency.md) (ordering and idempotency), [ADR-0008](adr/0008-customer-action-and-payment-attempts.md) (customer action and attempts), [ADR-0010](adr/0010-deferred-capture-and-psp-budget.md) (capture and the PSP budget).

### Customer action is the normal case

In the worked example (India) a card payment requires two-factor authentication, usually an OTP through 3-D Secure, and UPI needs an approval in the customer's app. "Start payment" therefore usually answers *customer action required*, not *authorised*.

`POST /v1/orders` carries the payment method as a provider token from its hosted fields or SDK, never card details (doc 8, section 8.6).

| Step | What happens |
|---|---|
| 1 | The worker starts the payment. The PSP answers `action_required` with a `next_action` (3-D Secure redirect or SDK parameters, UPI intent link or QR code) |
| 2 | The worker stores the attempt as `ACTION_REQUIRED` with `next_action` and `action_deadline`, writes the outbox row, commits the offset and **moves to the next message**. No worker, thread or connection waits for the customer |
| 3 | The client learns of it through the existing order-status poll or SSE stream and shows the bank challenge |
| 4 | The customer completes it with the bank |
| 5 | The PSP sends a signed webhook. The webhook service verifies the signature and publishes to `payment.events`; a payment-result worker applies it, dropping a duplicate on the provider's event ID |
| 6 | A worker consumes the event and resumes: the attempt becomes `AUTHORISED` (card) or `PAID` (single-step), and in the same transaction the units become `SOLD` and the order `CONFIRMED` |

Three things make this robust:

- **Webhooks are not trusted to arrive.** A deadline sweeper queries the PSP for any attempt still `ACTION_REQUIRED` at its deadline. When the client returns from the bank page it may also ask the server to check, which triggers one status query. The client's own claim of success is never treated as proof.
- **The challenge has a deadline at the PSP too.** The expiry is set on the PSP payment itself where the provider supports it (expiry of the UPI intent or QR reference, 3-D Secure session timeout), so an abandoned challenge dies on their side as well as ours.
- **Status polling for orders in payment is never shed**, because it is now the channel that delivers the bank challenge.

### UPI: Intent and QR first

| Flow | How the customer pays | Status in this design |
|---|---|---|
| **Intent** (mobile) | `next_action` opens the customer's UPI app with the payment pre-filled; they approve with their PIN | Default on mobile |
| **QR** (desktop, or a second device) | `next_action` is a dynamic QR code; the customer scans it with a UPI app and approves | Default on desktop |
| **Collect** (a request pushed to the customer's UPI ID, waiting in their app) | The customer finds the request and approves it | A shrinking exception. One provider's notice deprecates it for merchants from 28 February 2026 with limited exemptions, and reports of the scheme's exact scope conflict (doc 1, sources). Offered only where the PSP still supports it and never as the default |

Why this matters to the design: with Intent and QR the payment is started by the customer from a reference we created. Nothing sits in their app waiting to be approved later, so closing the reference at the PSP ends the attempt. A collect request, by contrast, stays pending in the customer's app until it expires. The deadlines and the switching rule below are written for Intent and QR, with collect as the slower special case.

### Customer-action deadlines

These are our choices, not bank rules, and are to be tuned from measured completion times.

| Method | Deadline | Reasoning |
|---|---|---|
| Card challenge | 5 min | Time to receive and enter an OTP or approve a prompt, with slack for a resend |
| UPI Intent / QR | 5 min | The customer is already in the flow (app switch or scan, then PIN). There is no bank-side pending request whose expiry we must match, so the same figure as cards is used. Two attempts fit in the 10-minute payment window |
| UPI Collect, where still offered | The provider's collect expiry, capped at 5 min | The request cannot always be withdrawn; see switching, below |
| Net banking / wallet redirect | 6 min | Login plus a second factor on the bank's own site |

### Abandonment and failed challenges

| Case | Handling |
|---|---|
| Customer fails the challenge (wrong OTP, declines in UPI app) | PSP reports failure → attempt `DECLINED` → order stays `PENDING`; the customer may retry or switch method while the payment window is open |
| Customer never completes it | At `action_deadline` the sweeper queries the PSP. Not paid → the attempt is closed at the PSP (`order_id:n:cancel`) and becomes `EXPIRED`. Paid → treated as success |
| PSP cannot give a definite answer | Attempt `UNKNOWN`. Units stay `RESERVED`. Resolved by status query, webhook or reconciler. No new attempt is allowed meanwhile. Bounded by the resolution limit (below) |
| Payment window ends (`payment_deadline`) with no kept payment and no active attempt | Order `FAILED`; units `RESERVED → AVAILABLE` in the same transaction; `UnitsReleased` returns them to the Redis pool; the customer is told "not purchased, not charged" |
| Three attempts used | Same as the window ending |
| A worker picks up a command after its `payment_deadline` has already passed (long queue delay) | Order `FAILED` without calling the PSP; units released. Normally prevented by the 30 s queue-age stop and by deadline extension during PSP incidents |
| Payment window ends while an attempt is still active | The order waits for that attempt to resolve, then fails or confirms. Normally that is quick: the attempt has its own deadline and the PSP its own expiry. The wait is bounded by the resolution limit (below); until then, units are not released while money may still move |
| Customer cancels during payment | See "Customer cancel during payment", below |

### Unresolved payments: the resolution limit

An attempt in `UNKNOWN` used to hold its units until the provider gave a definite answer. A pending UPI payment can stay pending for hours, so that wait now has an end.

| Rule | Detail |
|---|---|
| Limit | An order with no definite answer at **`payment_deadline + 15 min`** is closed. In payment recovery the same limit runs from `recovery_deadline` |
| What closing does | The sweeper publishes the timer event. A worker, in one transaction: attempt `UNKNOWN → ABANDONED`, order `FAILED` with `close_reason = PAYMENT_UNRESOLVED` (`CANCELLED` in recovery), units `AVAILABLE`, outbox rows. A close request is sent to the provider (`order_id:n:cancel`) without waiting for the answer |
| If the payment later succeeds | The existing late-success path: card → void, single-step → refund, started within 5 minutes of detection, customer notified. The sweeper keeps querying an `ABANDONED` attempt (through the payment adapter) until the provider gives a definite answer, and the reconciler's ledger comparison catches it independently, so detection does not depend on a webhook arriving |
| Incidents | The limit is measured from `payment_deadline`, which is extended by every operational extension in doc 2, section 2.4 (PSP breaker open, Redis rebuild, regional failover, `checkout.pause`, `hold.ttl.extend`). A provider outage therefore does not close orders; a single payment the provider cannot resolve does |
| The customer | Told "we could not confirm your payment; if your bank completes it, it is refunded automatically", and given priority re-entry (doc 2, section 2.3) |

Why 15 minutes. This is a **judgement**, held as a per-event setting and to be tuned from the measured time providers take to resolve a pending payment.

| Consideration | Effect on the number |
|---|---|
| It has to fit inside the life of the sale | On the expected shape in doc 2, section 2.3 (itself an estimate), over 90% is sold by about 20 minutes and the tail runs to about 45. A first-wave order has its payment deadline at about T+11 min; with 15 minutes its units are back by about T+26 min, while people are still queueing. Waiting hours would return them to an empty waiting room |
| It must not turn slow successes into refunds | By `payment_deadline` every attempt has already passed its own 5–6 minute action deadline and at least one status query. The limit adds 15 minutes of further queries on top |
| Sales that stay open for days | The setting can be longer; waiting costs less there |

What is given up: "units are never released while money may still move" now has a time bound. After the limit the units are released without a definite answer, so a customer whose bank completes the payment later has paid and receives a refund, not tickets; on UPI that refund can take days. We accept this for a small number of payments so that the units go to someone in the queue.

### Customer cancel during payment

`POST /v1/orders/{order_id}/cancellations` with an `Idempotency-Key` → `202`. The purchase service flags the Redis hold `cancelling` and appends `OrderCancelRequested` to `checkout.commands`. The request itself releases nothing: units leave `RESERVED` only in the order's own closing transaction, in line with the rule that units are not released while money may still move.

| State when the worker processes the cancel | Handling |
|---|---|
| `ACCEPTED` (order row not yet created) | The cancel has the same Kafka key as the checkout command and is read after it, so one of the rows below applies |
| `PENDING`, no active attempt | One transaction: order `FAILED` (`CUSTOMER_CANCELLED`), units `RESERVED → AVAILABLE`, outbox `UnitsReleased` |
| `PENDING`, attempt `CREATED` or `ACTION_REQUIRED` | `cancel_requested_at` is set and no further attempt is accepted. The worker asks the provider to close the payment (`order_id:n:cancel`, the same call as "pay another way") |
| … provider confirms closed and unpaid | Attempt `CANCELLED`; then the "no active attempt" row |
| … provider reports a card already authorised | Nothing has been taken and only we can capture. One transaction: attempt `VOIDED`, order `FAILED`, units released; the void is sent and retried as in 7.2 |
| … provider reports a single-step payment already paid | The money has moved, so the cancel cannot be honoured by releasing units. The order is `CONFIRMED` as for any success and the customer is told the payment had already gone through. Leaving now is a cancellation of a confirmed order (7.2), if the event's policy allows it |
| … provider cannot close it, or gives no answer (attempt `UNKNOWN`) | Units stay `RESERVED`. The customer sees "cancelling — waiting for your bank". The attempt ends at its action deadline, or at the resolution limit if there is still no definite answer |
| `CONFIRMED` or later | `409`: use cancellation of a confirmed order (7.2) |
| Already `FAILED`, or a replay | No-op; same response |

Further rules: a cancel cannot be withdrawn; cancel requests are in the never-shed class with other in-flight payment traffic; the provider call uses the "status query, void, cancel" priority; afterwards the customer rejoins the queue at the back (doc 2, section 2.3).

The two "already" rows are a judgement: the customer's cancel is honoured wherever no money has been taken, and a completed single-step payment stands. What is given up: a cancel is not instant when the bank is slow, and a customer who approved a UPI payment a moment before cancelling has bought the tickets.

### Two ways to authenticate, and when each applies

| | Server-driven (default) | Authenticate-first (variant) |
|---|---|---|
| Flow | `POST /v1/orders` → worker starts payment → `ACTION_REQUIRED` → customer acts → webhook resumes | The client authenticates with the PSP SDK **before** `POST /v1/orders` and sends the resulting single-use token. The worker's authorise call then returns `AUTHORISED` directly |
| Applies to | Every method. Required for UPI (Intent, QR and any remaining Collect) and net banking, where authentication and debit are a single step at the bank, and for card two-factor authentication through the PSP's hosted challenge | Only methods where the device or PSP SDK can authenticate the payer without a server-created payment: device wallets with on-device authentication, and standalone 3-D Secure where the PSP supports "authenticate now, authorise later" |
| Where the customer's time is spent | Inside the 10-minute payment window | Inside the 5-minute hold TTL, before checkout |
| Server checks | — | The authenticated amount and currency must equal the hold's amount; otherwise the attempt is rejected |
| Benefit | One flow for everything | No `ACTION_REQUIRED` round trip; faster confirmation |

**Decision:** build the server-driven flow as the only required path, because it covers every method in the hardest case, and so every simpler market too. Authenticate-first is an optimisation enabled per method where the PSP supports it; both end in the same worker code after "start payment".

### Payment attempts: retry and switching method

| Rule | Detail |
|---|---|
| Identity | `attempt_id = order_id:n`. Every PSP payment carries `order_id`, `hold_id` and the unit IDs as metadata, so the PSP ledger alone is enough to rebuild a lost order. `attempt_id` is also sent as our merchant reference, which is what status queries use. PSP idempotency keys are per attempt and per operation: `order_id:n:auth`, `:charge`, `:capture`, `:cancel` (close an unpaid payment), `:void` (release an authorisation), `:refund:<refund_id>`. A second attempt is a new key, so the PSP treats it as a new payment and does not replay the first decline |
| Starting a retry | `POST /v1/orders/{order_id}/payments` with a new payment method and a new `Idempotency-Key` → `202`. The API checks in Redis that the hold is `IN_PAYMENT` and not `cancelling`, at least 2 min remain and fewer than 3 attempts were used, then appends `PaymentAttemptRequested` to `checkout.commands`. The Redis check is a cheap pre-filter, not the authority: if the hold is missing (Redis failover) the API falls back to the order-status read model, and the worker always re-checks the order, deadline and attempt count in PostgreSQL before creating the attempt |
| Limit | 3 attempts before confirmation, all inside the same 10-minute payment window. A retry does **not** extend the window; only an operational extension does (doc 2, section 2.4) |
| One at a time | A new attempt is created only when the previous one is closed with no money taken: the PSP confirmed it unpaid (`DECLINED`, `EXPIRED`, `CANCELLED`), or it was an authorisation we voided for the instrument limit (`VOIDED`), or, in payment recovery, its capture failed (`CAPTURE_FAILED`). Enforced by `one_active_attempt` |
| Switching during a challenge | "Pay another way" asks the PSP to close the open attempt. The new attempt starts when the PSP confirms it is closed and unpaid (attempt `CANCELLED`). For cards, UPI Intent and UPI QR we expect this to take seconds, because nothing is left pending on the customer's side; this is an assumption to confirm with a PSP contract test. Where the PSP cannot close a payment (a pending UPI Collect request, or a provider without a close operation), the customer waits for its expiry (≤ 5 min) |
| A payment the customer approved just as we closed it | Arrives as a late success and follows the first-success-wins rule below |
| Order identity | Unchanged: one hold, one order, however many attempts |

### Paying again in payment recovery

The same endpoint, `POST /v1/orders/{order_id}/payments`, serves an order in `PAYMENT_RECOVERY` (capture failed for good). There is no hold by then, so the checks differ:

| Check | Checkout phase (order `PENDING`) | Recovery phase (order `PAYMENT_RECOVERY`) |
|---|---|---|
| What the API reads | The Redis hold (`IN_PAYMENT`); the read model if the hold is missing | The read model only: order state, `recovery_deadline`, recovery attempts used, whether an attempt is active |
| Deadline that applies | `payment_deadline` | `recovery_deadline` = entry into recovery + 60 min, shortened if needed to end before doors open |
| Cut-off for a new attempt | At least 2 min left | At least 2 min left |
| Attempt limit | 3 with `phase = CHECKOUT` | 3 with `phase = RECOVERY` |
| Attempt numbering | 1 to 3 | Continues from the last number used, so 6 at most. Keys are `order_id:n:…` as before |
| Other conditions | No active attempt; no cancel requested | No active attempt |
| Units meanwhile | `RESERVED` | `SOLD`; they stay with the order throughout |
| Card flow | Authorise; capture deferred or immediate by the 48 h rule | Authorise and **capture immediately**, whatever the 48 h rule says |
| Success | Attempt `AUTHORISED` or `PAID` → order `CONFIRMED` | Attempt `PAID` → order `CONFIRMED`, ticket restored. An authorisation alone does not restore it; if its capture fails, the attempt is `CAPTURE_FAILED` and counts as used |
| Window ends with nothing kept | Order `FAILED`, units released | Order `CANCELLED` through the cancellation transaction (7.2), units released |
| No definite answer | Resolution limit from `payment_deadline` | Resolution limit from `recovery_deadline` |

In both phases the API check is a pre-filter and the worker re-checks state, deadline and attempt count in PostgreSQL before creating the attempt. The command is the same `PaymentAttemptRequested`, keyed by the order's `hold_id`, which the order keeps after the hold is gone. Action deadlines are the same per method, never later than 30 s before the deadline that applies.

### More than one provider

| Rule | Detail |
|---|---|
| An attempt belongs to one provider | `payment_attempts.provider` is set when the attempt is created and never changes. A retry is a new attempt and may use another provider |
| Calls about an attempt | The payment adapter routes every status query, close, void, capture and refund to `attempt.provider`, not to whichever provider is selected for new payments. After `psp.failover`, captures and refunds of earlier attempts still go to the original provider and wait if it is down, inside their 12 h limits |
| Webhooks | One path and one signing secret per provider. The webhook service stamps the provider on the event; the worker finds the attempt by our merchant reference (`attempt_id`) or by `(provider, psp_payment_id)` and de-duplicates on `(provider, psp_event_id)` |
| Sweeper and reconciler | Work per provider. The reconciler pulls each provider's ledger with its own credentials and matches only within that provider |
| Budget and breakers | One token bucket and one set of breakers per provider. The 1,600 calls/s figure is the primary provider's budget |
| With a single provider (v1) | The column is there from the start with one value. Adding it later would mean back-filling every attempt during a migration |

### How "charged at most once per order" still holds

| Layer | Mechanism |
|---|---|
| 1 | Only one active attempt per order at a time (`one_active_attempt`) |
| 2 | A new attempt requires the PSP's confirmation that the previous one did not take money. `UNKNOWN` blocks a retry |
| 3 | Only one kept payment per order (`one_kept_payment`). The first success wins |
| 4 | A success that arrives for a closed attempt is accepted if the order is still `PENDING` with no other kept payment (the customer gets the tickets). Otherwise it is an **extra payment** and is voided or refunded automatically within 5 minutes of detection |
| 5 | The reconciler compares the PSP ledger with `payment_attempts` and reverses anything unmatched |

What is given up: a customer cannot run two methods in parallel to "see which goes through", and switching away from a payment the PSP cannot close can cost up to 5 minutes of the payment window.

### Single-step methods (UPI, net banking, some wallets)

These have no separate authorise and capture. The money leaves the customer's account when they approve.

UPI is in this group **by default, not by necessity**: a block-then-debit form of UPI exists today (one-time mandate, now UPI Reserve Pay). It is not used here; the reasoning is in [ADR-0007](adr/0007-authorize-capture-idempotency.md).

| | Two-step (cards) | Single-step (UPI as used here, net banking, wallets) |
|---|---|---|
| PSP calls | `auth`, later `capture` | `charge` only |
| When money leaves the customer | At capture, after the order is confirmed. Until then there is only a hold on the card | When the customer approves, **before** the order is confirmed |
| If the order cannot be confirmed | Authorisation is voided; nothing was taken | A refund is issued |
| Idempotency keys | `order_id:n:auth`, `order_id:n:capture`, `order_id:n:void` | `order_id:n:charge`, `order_id:n:refund:<refund_id>` |

Because the units are `RESERVED` for the order before the customer is asked to pay, a successful single-step payment **can always be confirmed** within a region: no other buyer can take those units. (The one exception is a regional failover that loses the reservation; doc 3, section 3.8 describes how the PSP ledger is used to restore it before anything is resold.) A refund is therefore needed only in these cases:

| Case | Why it can happen |
|---|---|
| Late success | The PSP reported the attempt expired or failed, or gave no answer by the resolution limit; the order was closed and the units released, and the bank later reports success |
| Extra payment | A second attempt also succeeded (for example a late success on attempt 1 after attempt 2 was kept) |
| PSP or bank duplicate | Fault on their side |
| Cancellation after confirmation | [7.2](#72-cancellation-refunds-and-chargebacks) |

To keep "late success" rare, units stay `RESERVED` until the PSP gives a definite "not paid" or the resolution limit passes (above); no shorter timer on our side releases them.

**What the customer is actually promised** for single-step methods: you will never pay and lose the tickets to someone else. If we take a payment we cannot honour, the refund is started automatically within 5 minutes. When the money reaches the account depends on the bank (hours to several working days); we cannot make that instant, and the customer messages say so.

### PSP call budget

| Item | Value |
|---|---|
| PSP contract | 2,000 API calls/s (assumption A1) |
| Our ceiling | 1,600 calls/s (80%), enforced by the payment adapter's token bucket |
| Calls per order during a drop | ≈ 1.35: one start call per attempt × 1.25 attempts per order + ≈ 0.1 status queries |
| Payment starts sustained | **≈ 1,200 per second**. This needs about 600 provider calls in flight at the assumed mean latency of 500 ms (A13), so the checkout workers process up to 40 messages per partition concurrently (payment results are applied by a separate payment-result worker group); a one-at-a-time consumer on 64 partitions would reach only about 130 (doc 2, section 2.5) |
| Capture | Not in the drop-time budget: deferred and low priority (below) |
| A drop held less than 48 h before the event (every order captured immediately, below) | Add ≈ 0.3 capture calls per order (card share): ≈ 1.65 calls per order, **≈ 950 payment starts per second** |

Priority within the bucket, highest first: start payment → status query, void, cancel → refund → capture.

In practice the PSP rate is not what paces a sale: the first attempts of 25K orders need about 21 s of the budget (25,000 ÷ 1,200), while customers take 30–90 s each to complete a challenge. That holds only with the concurrent consumer: processed one message per partition at a time, the same 25K starts would take over three minutes (25,000 ÷ 130 ≈ 190 s), well past the 30 s lag limit at which admission pauses. The budget matters when the PSP degrades; so does its latency, because above a mean of about 2.1 s the workers, not the budget, become the limit.

### Capture is deferred, and tickets do not wait for it

| Rule | Detail |
|---|---|
| When (order confirmed 48 h or more before the event starts) | A separate capture worker pool takes `AUTHORISED` attempts on `CONFIRMED` orders. During a drop it gets tokens only when no higher-priority call is waiting, so most captures run after sell-out |
| Targets | All captures within 60 min of confirmation; warn at 2 h; page at 6 h; hard limit 12 h. Assumes authorisations stay capturable for at least 24 h (assumption A10) |
| Orders close to the event | **Any order confirmed less than 48 h before the event starts is captured immediately**, whatever date the sale opened. The rule is evaluated per order at confirmation, so returned units sold the day before an event are covered even if the sale opened weeks earlier. Capture then runs straight after confirmation, at a priority just below starting payments. Operations can force immediate capture for a whole event; they cannot force deferral inside the 48 h |
| Tickets | **Issued at `CONFIRMED`, for every payment method**: scannable and in the wallet at once. A card buyer does not wait for capture. Transfer and resale stay locked until the payment is `PAID` |
| If capture later fails | The ticket is **suspended** (not scannable) for the recovery window and revoked if the order is cancelled |

Why this is safe: a deferred order was confirmed at least 48 hours before the event. Its capture has a 12-hour hard limit and a failed capture has a 60-minute recovery window, so its payment is settled, or its ticket suspended, at least 35 hours before anyone can use it. An order inside the 48 hours is backed by a captured payment within seconds.

Effect on the PSP budget: for a drop held well ahead of the event, the 1,200 starts/s figure applies and the few returned units sold in the last 48 hours add a negligible number of immediate captures. Only a drop that itself runs inside the 48 hours pays the full cost (≈ 950 starts/s).

### Capture failure

| Outcome of capture | Handling |
|---|---|
| Transient error or timeout | Retry with the same key (`order_id:n:capture`), exponential backoff with jitter, until the 12 h limit |
| Declined, or authorisation expired or reversed by the issuer | Attempt `CAPTURE_FAILED`; any remaining authorisation is voided; order `CONFIRMED → PAYMENT_RECOVERY`. Units stay `SOLD` to this order |
| `PAYMENT_RECOVERY` | The ticket is suspended. The customer is notified and has 60 minutes to pay again (a new attempt, up to 3, with the checks in "Paying again in payment recovery"); the window is shortened if needed so that it ends before doors open. Paid → `CONFIRMED`, ticket restored. Not paid → `CANCELLED`, ticket revoked, units returned to the pool |

Chosen over cancelling immediately because the customer was told the tickets were theirs and the failure is not their doing. The cost is a handful of units held for up to an hour; capture failures on a fresh authorisation are rare.

## 7.2 Cancellation, refunds and chargebacks

Decision record: [ADR-0009](adr/0009-cancellation-refunds-chargebacks.md).

This section is about orders that are already `CONFIRMED`. A customer cancelling while the order is still in payment is covered in [7.1](#71-payments-customer-action-attempts-and-methods).

### Who can cancel a confirmed order

Fraud, operations and support cancellations are made through the operations API, with the roles, second-approver rules and audit trail in [doc 8](08-authentication.md).

| Trigger | Notes |
|---|---|
| Fraud and bot review | Automatic rules or an analyst, after the sale |
| Operations | Event cancelled, seat removed from sale, incident clean-up |
| Customer | Only if the event's policy allows it; the mechanism is the same |
| Payment recovery timeout | Capture failed and the customer did not pay again by `recovery_deadline`, or the new payment was still unresolved at the resolution limit |
| Chargeback lost | See below |

### The cancellation transaction

One PostgreSQL transaction:

1. Order `CONFIRMED` (or `PAYMENT_RECOVERY`, `DISPUTED`) → `CANCELLED`, with `close_reason`.
2. Units `SOLD → AVAILABLE`; `order_items.released_at` and `instrument_usage.released_at` set; tickets revoked.
3. Refund or void row created if money is held.
4. Outbox rows: `OrderCancelled`, `UnitsReleased`.

Then, asynchronously and idempotently:

| Follow-up | Detail |
|---|---|
| Money | Card not yet captured → `void` (`order_id:n:void`). Captured or single-step → `refund` (`order_id:n:refund:<refund_id>`). Refund state is tracked in `refunds`; failures retry with the same key for up to 12 h, then go to a manual queue with an alert |
| Units | The inventory releaser returns the units to the Redis pool. If the sale is open, the `sold_out` flag clears and admission resumes for the returned quantity. If the sale has closed, the units stay `AVAILABLE` in PostgreSQL and out of Redis until operations reopen the sale |
| Customer | Notified with the refund reference and an honest estimate of bank timing |

Only full-order cancellation is in scope. Cancelling some units of an order is left for later.

### Chargebacks

| Step | Handling |
|---|---|
| PSP webhook: dispute opened | Order `CONFIRMED → DISPUTED`. Tickets are frozen: still valid for entry, not transferable or resellable |
| Evidence | Assembled from the order's event history and submitted by the payments team; outside this design |
| Dispute won | `DISPUTED → CONFIRMED` |
| Dispute lost | `DISPUTED → CANCELLED`; attempt `CHARGED_BACK`; units returned; **no refund call**, because the bank has already taken the money back |

### Resolving the earlier contradiction

Sold units leave the pool at confirmation and do not come back through any hold or timer. They come back **only** through the cancellation transaction above. That is the path bot protection uses when it cancels suspicious orders.

