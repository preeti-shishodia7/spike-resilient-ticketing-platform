# ADR-0008: Customer action as a first-class state, and payment attempts under the order

- **Status:** Proposed
- **Topic:** bank challenges (card two-factor authentication, UPI approval), retry and switching payment method

## Context

The platform is global; the payment flow is designed for the hardest case it must handle, with India as the worked example. There, a card payment requires two-factor authentication, usually an OTP through 3-D Secure, and UPI requires an approval in the customer's app. UPI is offered through Intent (mobile) and QR (desktop); Collect is being withdrawn for merchants and is treated as a shrinking exception. "Start payment" therefore normally answers *customer action required*, and the result arrives 30–90 seconds later, or never.

The first design assumed authorise returns immediately. It also made `PENDING → FAILED` terminal and used `order_id` as the PSP idempotency key, so a customer whose card was declined could not try another card: the PSP would replay the first decline, and a new order was impossible because `order_id` is derived from the hold.

Two questions follow: where does the system wait for the customer, and what is the unit of retry?

A later review added three more: how long an order waits for a provider that gives no answer, whether a customer can cancel while paying, and how "pay again" works after a capture failure, when there is no hold left to check.

## Options

### Waiting for the customer

| Option | Pros | Cons |
|---|---|---|
| A. Worker blocks until the PSP returns a final result | Simple code | One worker per waiting customer; thousands of idle workers; a crash loses the wait |
| B. Park the attempt in a state (`ACTION_REQUIRED`), release the worker, resume on the PSP webhook | No resource held per waiting customer; survives crashes and deploys | Needs a deadline sweeper and a webhook path that is never shed |
| C. Authenticate on the client before checkout for every method | No parked state | Not possible for UPI and net banking, where authentication and debit are one step |

### Unit of retry

| Option | Pros | Cons |
|---|---|---|
| D. One payment per order; a decline ends the order | Simplest; "one charge per order" follows from one key | Customer loses the tickets over a typo or a bank outage; units go back through the whole queue |
| E. New order per retry | No new concept | Needs a second hold on the same units; breaks `order_id = f(hold_id)` |
| F. Payment attempts under one order, each with its own idempotency keys | Retry and method switch while the hold lives; one order, one set of units | "One charge per order" must be enforced explicitly; more states |
| G. Allow parallel attempts and refund the extras | Fastest for the customer | Routinely takes money twice; refunds on UPI take days |

### An attempt with no definite answer

| Option | Pros | Cons |
|---|---|---|
| H. Wait until the provider answers, however long | Never releases units while money may move | A pending UPI payment can hold units for hours, past the end of the sale |
| I. Release at the payment deadline | Units return fastest | Slow but successful payments are routinely refunded, on the main method |
| J. Wait a bounded extra time, then close the order and reverse any later success | Units return while the sale is still live; late refunds stay few | A time bound on "never released while money may move"; one more closed state |

### Customer cancel during payment

| Option | Pros | Cons |
|---|---|---|
| K. No cancel; the customer waits out the window | Nothing to build | Units locked for up to 10 minutes for someone who has left |
| L. Release the units as soon as the customer asks | Instant | A payment approved a moment earlier is then kept for units that are gone |
| M. Ask the provider to close the attempt; release only on its confirmation that nothing was paid | Keeps the release rule | Not instant with a slow bank |

## Decision

**B, with C as an optional variant, and F. For the later questions: J and M.**

1. **`ACTION_REQUIRED`** is a state of a payment attempt. The worker stores the PSP's `next_action` and a deadline, commits and moves on. The client receives it through the existing order-status poll or SSE stream. The PSP webhook, published to `payment.events`, resumes the order; it is applied by the payment-result workers, a consumer group separate from the checkout workers so a slow PSP cannot delay confirmations (doc 2, section 2.5).
2. **Deadlines:** card challenge 5 min, UPI Intent / QR 5 min, net banking and wallets 6 min, never later than `payment_deadline − 30 s`. These are our choices, sized so that two attempts fit in the payment window. A remaining UPI Collect request uses the provider's collect expiry, capped at 5 min. A sweeper queries the PSP at the deadline; a definite "not paid" expires the attempt; "paid" is treated as success; no answer leaves it `UNKNOWN`.
3. **Payment window:** `payment_deadline` = checkout + 10 minutes. Retries and other customer actions never extend it. An incident on our side does: when the PSP breaker is open, Redis is being rebuilt or a region is failing over, the deadlines of all open orders are extended by the length of the incident.
4. **Authenticate-first variant:** where a method lets the client authenticate without a server-created payment (device wallets, standalone 3-D Secure), the client sends an authenticated token with `POST /v1/orders` and the worker's call returns `AUTHORISED` directly. The server-driven flow remains the only required path.
5. **Attempts:** `attempt_id = order_id:n`, up to 3 before confirmation. PSP keys are per attempt (`order_id:n:auth`, `:charge`, `:capture`, `:cancel`, `:void`, `:refund:<refund_id>`). A retry is `POST /v1/orders/{order_id}/payments`. Each attempt records its `provider` and never moves to another; a retry may use a different one.
6. **One charge per order** is kept by four rules:
   - one *active* attempt per order (partial unique index);
   - a new attempt only after the PSP confirms the previous one took no money; `UNKNOWN` blocks retry;
   - one *kept* payment per order (partial unique index); the first success wins;
   - any later success is voided or refunded automatically, and the reconciler checks the PSP ledger for extras.
7. **Resolution limit (J):** an order with no definite answer at `payment_deadline + 15 min` is closed: attempt `UNKNOWN → ABANDONED`, order `FAILED` (`PAYMENT_UNRESOLVED`), units released. The provider is still queried until it answers, and a late success is voided or refunded. Fifteen minutes is a judgement and a per-event setting: long enough that a slow success is not routinely refunded, short enough that the units return while people are still queueing (the sale's tail is estimated at about 45 minutes). The limit moves with any incident extension of the deadline.
8. **Customer cancel (M):** `POST /v1/orders/{order_id}/cancellations`. No further attempt is accepted. With no active attempt the order fails and the units are released at once. With an active attempt the provider is asked to close it: confirmed unpaid → attempt `CANCELLED`, order `FAILED`, units released; a card already authorised → voided and released (nothing was taken); a single-step payment already paid → the order is confirmed and the cancel refused; no answer → the units wait, up to the resolution limit. The last two outcomes are judgements: honour the cancel wherever no money has been taken.
9. **Paying again in payment recovery** uses the same endpoint with different checks, because there is no hold: the API reads the order-status read model; the deadline is `recovery_deadline` (entry into recovery + 60 minutes, ending before doors open); up to 3 attempts with `phase = RECOVERY`, numbered on from the last one used (6 at most); the 2-minute cut-off applies; a card payment is captured immediately and the order returns to `CONFIRMED` only on `PAID`. The worker re-checks everything in PostgreSQL.

## Consequences

**Positive**

- No server resource is tied to a customer who is typing an OTP; 25K simultaneous challenges cost 25K rows.
- A declined card, a failed OTP or a bank outage no longer costs the customer their tickets.
- The same mechanism serves payment recovery after a capture failure ([ADR-0010](0010-deferred-capture-and-psp-budget.md)).
- Deploys and worker crashes during a challenge are invisible to the customer.

**Negative**

- Holds live for minutes. Units are out of the pool for up to 15 minutes without being sold (up to 30 when a payment stays unresolved), so a sell-out has a tail of returned units and admission must follow free stock ([doc 2, section 2.3](../02-architecture.md#23-traffic-shaping-at-the-edge)).
- Order-status polling carries the bank challenge and can no longer be shed or cached at the CDN.
- A customer cannot start a second method while the first is unresolved. With cards, UPI Intent and UPI QR we expect the PSP to close an open payment in seconds (to be confirmed by contract test). Where it cannot — a pending UPI Collect request, or a provider with no close operation — switching can cost up to 5 minutes of the window.
- Correctness now depends on the webhook path and the sweeper; both need their own monitoring.
- More states to test: every transition is a crash-injection case.
- After the resolution limit a customer can pay and receive a refund instead of tickets, days later on UPI. This is the price of not stranding units behind a payment that may never resolve.
- A cancel is a request, not an instant release, and a single-step payment approved just before it stands.
- The retry endpoint now has two sets of checks, selected by order state; both must be tested.

## Revisit when

Measured data shows many customers timing out while waiting to switch method (then allow earlier switching for methods with reliable cancellation), or the authenticate-first variant covers most of the payment mix (then make it the default).
