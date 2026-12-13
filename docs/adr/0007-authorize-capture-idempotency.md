# ADR-0007: Reserve durably → take payment → confirm → capture, with idempotency keys

- **Status:** Proposed (revised after the payment-flow review; replaces the earlier "authorise → commit → capture" wording)
- **Topic:** exactly-once effects for payments and order creation

## Context

A payment (at the PSP) and an order (in our database) cannot be committed in one transaction. In the last drop a single-step charge followed by an order write produced customers who were charged without an order, and retries after timeouts risked charging twice.

The first version of this ADR decided ownership of the units *after* authorisation and voided the loser. A review found that this does not hold in the hardest case the platform must handle (India, used as the worked example; the platform itself is global):

- UPI as ordinarily used, net banking and some wallets are **single-step**. There is no authorisation to void; the money has left the customer's account. "Void the loser" becomes "refund the loser", on the main payment method.
- Even for cards, the loser sees a hold on their statement for a unit they were never going to get.

## Options

| Option | Pros | Cons |
|---|---|---|
| A. Charge, then write the order | One PSP call | A failure after the charge leaves money taken with no order; needs refunds |
| B. Mark units sold, then charge | Order always exists | Unpaid "orders" own inventory as sold; failures need un-selling |
| C. Authorise → commit order and units → capture | Money only held until the order is durable | Ownership decided after the payment: the loser needs a void, or a **refund** for single-step methods |
| D. Reserve units durably → take payment → confirm → capture | Ownership decided before any money is requested; a successful payment can always be confirmed; one flow for all methods | One more unit state (`RESERVED`); reserved units must be released on every failure path |
| E. Option D, plus block-then-debit for UPI: a one-time mandate (available since 2018, extended as Single Block Multiple Debits and renamed UPI Reserve Pay in October 2025) blocks the amount, and the debit follows confirmation | UPI would follow the card flow; the remaining refund cases become releases of a block | A different customer journey from an ordinary UPI payment; depends on support in the customer's app and bank and in our PSP; its success rate for one-off purchases is unknown to us |
| F. Distributed transaction with the PSP | — | Not available |

## Decision

**Option D, as an idempotent saga driven by the order and payment-attempt state machines.**

**Why not E now.** Block-then-debit for UPI exists today; it is not a future possibility. We do not choose it yet for three reasons, each a **judgement to be validated, not an established fact**: (1) we expect fewer customers to complete an unfamiliar mandate step than an ordinary UPI payment during a timed sale; (2) we do not know how widely apps, banks and our PSP support it for this kind of purchase; (3) we have no success-rate data for it. With units reserved before payment, the cases E would remove are already rare (late success, extra payment). E changes only the UPI payment step, so it can be added later behind the same attempt state machine.

1. One PostgreSQL transaction: insert the order (`PENDING`), conditionally move its units `AVAILABLE → RESERVED`, insert attempt 1. If a unit is not available the order is `FAILED` and **the PSP is never called**.
2. Start the payment with a per-attempt idempotency key: `order_id:n:auth` (cards) or `order_id:n:charge` (single-step). The usual answer is "customer action required" ([ADR-0008](0008-customer-action-and-payment-attempts.md)).
3. On success, one transaction: attempt → `AUTHORISED` or `PAID`, units `RESERVED → SOLD`, order → `CONFIRMED`, outbox row.
4. Cards only: `capture` with key `order_id:n:capture`, deferred and at low priority ([ADR-0010](0010-deferred-capture-and-psp-budget.md)).
5. On a definite failure with no retry left: order → `FAILED`, units `RESERVED → AVAILABLE`, outbox `UnitsReleased`, all in one transaction.
6. A PSP timeout is recorded as attempt `UNKNOWN` and resolved by status query, webhook or same-key retry. Units stay `RESERVED` until the outcome is definite, or until the resolution limit (15 minutes past the payment deadline; [ADR-0008](0008-customer-action-and-payment-attempts.md)), after which the order is closed and a later success is voided or refunded.
7. A reconciler compares the PSP ledger with our records continuously and re-drives or reverses anything unmatched.

Supporting rules:

- `order_id` is derived deterministically from `hold_id`; `attempt_id = order_id:n`. Every retry at every layer converges on the same keys.
- Every state transition is a conditional update under the order row lock, making replays no-ops.
- Database constraints (one live order per unit; one active attempt and one kept payment per order) hold even if application logic is wrong.

### What the customer is guaranteed, by method

| | Cards (two-step) | UPI, net banking, wallets (single-step) |
|---|---|---|
| Money leaves the customer | At capture, after confirmation | At approval, before confirmation |
| Paid but lost the units to another buyer | Cannot happen within a region: units are reserved first. After a regional failover (replica up to 5 s behind) it is prevented by reconciling with the PSP ledger before any unit is resold; if the sale is resumed before that completes, the outcome is a void | Same, and the fallback outcome is a refund |
| Paid and no order | Not possible; only a voidable authorisation can exist before confirmation | Only on a late success after the order was closed (including at the resolution limit), or an extra payment. A refund is started automatically within 5 minutes; arrival depends on the bank |

## Consequences

**Positive**

- The "refund the loser" case disappears for all methods; the loser is never asked to pay.
- A payment that succeeds can always be confirmed, so "payment succeeded but the order write failed" is solved by a plain retry.
- The units of customers mid-payment survive a Redis failover, because they are reserved in PostgreSQL. (A retry during the rebuild is served from the read model; see doc 2, section 2.4.)
- Retries at any point are safe, so timeouts stop being dangerous.
- The PSP ledger acts as an independent record for recovery after data loss.

**Negative**

- PostgreSQL now takes a write at the start of each payment, not only at the end. The rate is bounded by the PSP budget (≈ 1,200 starts/s) and the write shares the transaction that inserts the order.
- Units can sit `RESERVED` for up to the 10-minute payment window, and up to 15 minutes longer while an attempt is `UNKNOWN`. A leak here strands inventory, so reserved-unit age is monitored and reconciled.
- The reserve, confirm and release transactions each span the order, its units and its attempts. That requires them to live in one database ([ADR-0011](0011-shared-order-database.md)).
- For single-step methods a refund is still possible in the late-success and extra-payment cases, and refund timing is outside our control.
- Authorisation holds appear on card statements until captured or voided.
- The reservation is as durable as PostgreSQL. A regional failover can lose the last seconds of reservations, so every PSP payment carries the order and unit IDs as metadata and the failover procedure rebuilds from the PSP ledger before resuming the sale ([doc 3, section 3.8](../03-scalability-fault-tolerance.md#38-multi-az-and-multi-region)).
- Depends on the PSP honouring idempotency keys for their documented lifetime (assumed 24 hours, treated as a ceiling: no flow relies on a key beyond 12 hours) and offering a status query by our order reference or the provider's payment ID; verified by contract tests.

## Revisit when

A pilot of UPI block-then-debit (Option E) shows completion and success rates close to ordinary UPI payments with our PSP, or UPI refunds from late successes become a visible customer problem. Either would justify moving UPI to the two-step flow.
