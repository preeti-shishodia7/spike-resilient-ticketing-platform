# ADR-0009: Cancellation, refunds and chargebacks; sold units can return to the pool

- **Status:** Proposed
- **Topic:** what happens to an order, its money and its units after confirmation

## Context

The first design ended at a captured payment. `inventory_unit` allowed only `AVAILABLE` and `SOLD`, and the documents contradicted each other: bot protection said suspicious orders are cancelled and their units returned to the pool, while the reservation section said sold units never return.

Confirmed orders do get undone: fraud review, cancelled events, customer cancellations where policy allows, capture failures, and chargebacks. Each one involves three things that must not get out of step: the order, the money and the units.

## Options

### Where do the units of a cancelled order go?

| Option | Pros | Cons |
|---|---|---|
| A. Nowhere; cancelled units are written off | Simplest; "sold never returns" stays true | Wastes scarce inventory; bots can destroy stock by buying and being cancelled |
| B. Back to the live pool automatically | Stock is resold; uniform with failed payments | Units can reappear after "sold out"; needs a safe return path |
| C. To a separate resale or waitlist flow | Clear separation | A second sales channel to build |

### How are the order, money and units kept consistent?

| Option | Pros | Cons |
|---|---|---|
| D. Refund first, then cancel the order and release units | Never releases units for a refund that fails | A PSP outage blocks cancellations; units stuck |
| E. Cancel the order and release units in one transaction; refund asynchronously with its own state | Order and units are always consistent; refunds retry independently | A window where the order is cancelled and the refund is still pending |

## Decision

**B and E.**

1. **Unit states** become `AVAILABLE`, `RESERVED`, `SOLD`. `order_items.released_at` marks a unit that has left an order; the unique index covers only live items, so a returned unit can be sold again.
2. **Order states** added: `CANCELLED` (terminal), `DISPUTED`, `PAYMENT_RECOVERY`. Attempt states added: `VOIDED`, `REFUNDED`, `CHARGED_BACK`.
3. **One transaction** cancels the order, sets its units `AVAILABLE`, revokes tickets, creates the refund or void row and writes `OrderCancelled` and `UnitsReleased` to the outbox.
4. **Money:** an uncaptured card authorisation is voided; a captured or single-step payment is refunded with key `order_id:n:refund:<refund_id>`. Refunds have their own state, retry with backoff and the same key for up to 12 hours, then go to a manual queue with an alert. Twelve hours, not longer, because the PSP's idempotency key cannot be relied on beyond its lifetime (doc 1, A11); a manual retry first looks the refund up by reference.
5. **Units:** returns go PostgreSQL first, then Redis, through the same inventory releaser used for failed payments. If the sale is open the `sold_out` flag clears and admission resumes for the returned quantity. If the sale has closed, the units stay out of Redis until operations reopen it.
6. **Chargebacks:** dispute opened → `DISPUTED`, tickets frozen for transfer. Won → `CONFIRMED`. Lost → `CANCELLED`, attempt `CHARGED_BACK`, units returned, no refund call.
7. **Scope:** whole-order cancellation only.

The rule that replaces "sold units never return": **sold units return only through the cancellation transaction, never through a hold, a timer or a retry.**

## Consequences

**Positive**

- The contradiction is removed; bot and fraud cancellations put stock back on sale.
- Orders and units cannot disagree, whatever the PSP is doing.
- Every reversal is recorded and reconcilable against the PSP ledger.

**Negative**

- "Sold out" is no longer final while the sale is open; the edge flag can clear. The client must handle "tickets released" after "sold out".
- Between cancellation and refund completion the customer has neither tickets nor money. For UPI and net banking that can be days. The customer is told at cancellation, with a reference.
- A returned unit can be bought by a new customer while the previous owner's refund is still in flight; this is intended, but support needs to see both orders.
- Automatic fraud cancellation can be wrong. Returned units are then sold to someone else and cannot be given back, so automatic rules need a high bar and anything borderline goes to an analyst.
- Partial cancellation is not supported.

## Revisit when

Customer-initiated cancellation or resale becomes a product feature (then Option C, a waitlist or resale flow, is the better home for returned units), or partial cancellation is required.
