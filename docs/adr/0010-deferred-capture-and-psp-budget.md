# ADR-0010: Deferred, low-priority capture and one PSP call budget

- **Status:** Proposed
- **Topic:** PSP rate limit, when to capture, what happens when capture fails

## Context

The PSP contract is 2,000 API calls per second and the payment adapter is capped at 80% of it. Earlier documents described the pipeline as handling "2K orders/s", which ignored both the 80% cap and the fact that a card order makes at least two calls (authorise and capture), plus status queries, voids and retried attempts.

Capture also had no failure path: the only transition out of a confirmed order was a successful capture.

## Options

| Option | Pros | Cons |
|---|---|---|
| A. Capture immediately after confirmation | Money settles soonest; shortest exposure to capture failure | Doubles card calls during the drop, exactly when the budget is scarce |
| B. Capture after the drop, in a batch | Whole drop-time budget goes to starting payments | Money later; a batch failure is found late |
| C. Capture continuously at the lowest priority in a shared budget | Uses spare budget as it appears; most captures land after sell-out without a batch job; bounded by targets | Needs a priority token bucket and backlog monitoring |

| Capture fails for good | Pros | Cons |
|---|---|---|
| D. Cancel the order at once | Simple; units return quickly | Punishes a customer who was told the tickets were theirs |
| E. Keep the order, give the customer a window to pay again | Fair to the customer | Units held unpaid for the window; one more order state |

## Decision

**C and E.**

1. **One budget:** 1,600 calls/s (80% of 2,000), enforced by a priority token bucket in the payment adapter. Priority, highest first: start payment → status query, void, cancel → refund → capture.
2. **Planning number:** about 1.35 calls per order during a drop (1.25 attempts per order, plus status queries), so **about 1,200 payment starts per second**. This replaces "2K orders/s" everywhere.
3. **Capture** is done by a separate worker pool on `AUTHORISED` attempts of `CONFIRMED` orders, whenever tokens are left over. Target: within 60 minutes of confirmation. Warn at 2 hours, page at 6, hard limit 12 hours, against an assumed authorisation validity of at least 24 hours (one provider documents a default manual-capture window of 3 days; doc 1, sources). The 12-hour limit is also the longest we rely on the capture idempotency key.
4. **Tickets do not wait for capture.** Scannable tickets are issued at `CONFIRMED` for every payment method; transfer and resale stay locked until the payment is `PAID`. Making card buyers wait up to an hour (or 12) for a usable ticket was rejected as a product outcome, and it would be unworkable for a sale close to the event.
5. **Orders close to the event:** any order confirmed less than 48 hours before the event starts is captured immediately, at a priority just below starting payments. The rule is per order, evaluated at confirmation, and does not depend on when the sale opened: a sale that opened ten days ahead still captures immediately for returned units sold the day before. Operations can force immediate capture for a whole event but cannot force deferral inside the 48 hours. A drop that itself runs inside the 48 hours plans for about 1.65 calls per order, **about 950 payment starts per second**; for other drops the late orders are too few to change the 1,200 figure.
6. **Capture failure:** transient errors retry with the same key and backoff up to the hard limit. A decline, or an authorisation that has expired or been reversed, moves the attempt to `CAPTURE_FAILED` and the order to `PAYMENT_RECOVERY`: the ticket is suspended and the customer has 60 minutes (shortened if needed to end before doors open) to pay again through a new attempt, checked against `recovery_deadline` and captured immediately ([ADR-0008](0008-customer-action-and-payment-attempts.md)). Otherwise the order is `CANCELLED` and the units return ([ADR-0009](0009-cancellation-refunds-chargebacks.md)).

## Consequences

**Positive**

- All documents use one PSP figure, and it is the conservative one.
- Starting payments is never slowed by capturing earlier ones.
- A capture failure has a defined end for the order, the money and the units.

**Negative**

- Revenue from card orders settles up to an hour later in normal operation.
- More orders are exposed to capture failure than with immediate capture, though failures on an authorisation less than an hour old are rare.
- Card customers see an authorisation hold, not a completed charge, for up to an hour.
- A deferred order has a ticket issued against an uncaptured authorisation, normally for up to an hour and at worst for 12. This is acceptable only because such an order was confirmed at least 48 hours before the event, so capture or suspension is settled at least 35 hours before doors open; the 48-hour rule must not be relaxed without revisiting this.
- A drop held inside the 48 hours loses about 20% of its payment start rate to immediate capture.
- A confirmed order can still be cancelled an hour or more later if capture fails and the customer does not pay again.
- The 12-hour limit depends on assumption A10; if the PSP's authorisation validity is shorter, the limits must shrink with it.
- This applies to cards only. Single-step methods are paid at approval and have no capture.

## Revisit when

The PSP raises the rate limit enough that immediate capture fits inside the drop-time budget with headroom, or measured capture failure rates on deferred captures are materially higher than on immediate ones.
