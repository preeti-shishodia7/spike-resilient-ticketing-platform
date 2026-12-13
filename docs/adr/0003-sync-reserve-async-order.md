# ADR-0003: Synchronous reservation, asynchronous confirmation

- **Status:** Proposed
- **Trade-off:** synchronous confirmation vs. asynchronous processing with eventual confirmation

## Context

A purchase involves two very different operations:

- **Claiming inventory**: must be fast and atomic; can be done in memory in under a millisecond.
- **Taking payment**: depends on a third party with rate limits, multi-second latency and occasional timeouts.

In the previous design both ran inside one synchronous request. When the PSP slowed down, requests held connections open through every tier, and ambiguous timeouts produced charges without orders.

## Options

| Option | Pros | Cons |
|---|---|---|
| A. Fully synchronous (reserve + pay + confirm in one request) | Simplest for the client; one answer | Latency and availability equal to the PSP's; front-door throughput capped by PSP rate; timeouts are ambiguous to the user |
| B. Fully asynchronous (even the reservation is queued) | Maximum buffering | User does not know if they got tickets; long, anxious wait; hard to show a seat map |
| C. Synchronous reserve, asynchronous payment and confirmation | Fast, definite answer to "did I get them?"; PSP decoupled | State machine, polling/SSE, reconciliation needed |

## Decision

**Option C.**

- `POST /v1/events/{event_id}/holds` is synchronous and touches only Redis. It returns a hold with an expiry.
- `POST /v1/orders` validates the hold (no admission token is needed; the hold is the proof of admission), moves it to `IN_PAYMENT` with a 10-minute payment window, appends a command to Kafka and returns `202 Accepted` with an `order_id` and a signed receipt. The amount comes from the hold, never from the client.
- Order workers reserve the units durably, then start the payment, at a rate the PSP can sustain.
- The client follows the order through `GET /v1/orders/{order_id}` (polling with server-controlled interval, or SSE), served from a read model. Until the order row exists the answer is `ACCEPTED`, backed by the receipt.
- **The same channel delivers the bank challenge.** When the PSP needs the customer (card OTP, UPI approval), the status carries `ACTION_REQUIRED` and the `next_action`; the PSP webhook resumes the order ([ADR-0008](0008-customer-action-and-payment-attempts.md)). The asynchronous design is what makes a 30–90 second human step affordable: nothing on the server waits for it.

## Consequences

**Positive**

- The reservation SLO (p99 < 500 ms) no longer depends on the PSP or PostgreSQL.
- PSP incidents become queueing, not errors; nothing upstream is blocked.
- Every payment step is retryable in the background with idempotency keys.
- Natural point to rate-limit to the PSP contract.

**Negative**

- The user sees intermediate states: "complete your payment" while they act, then "confirming" for a few seconds (longer when the PSP is degraded). The UI and messaging must make clear that the tickets are held and that paying again is unnecessary.
- Order-status polling is now part of the payment path. It cannot be shed or cached at the CDN for orders in payment.
- More moving parts: state machine, outbox, read model, reconciler.
- Hold lifetime must cover queue wait plus the customer's time on the bank challenge and any retry: 5 minutes to start checkout and a 10-minute payment window. Holds therefore live for minutes, and admission is tied to free stock as well as to queue age.

## Revisit when

- System-side confirmation time (from the PSP's result to `CONFIRMED`, excluding the customer's own time) exceeds what users accept (target p99 < 5 s in normal operation), which would indicate the PSP limit, not the design, needs to change.
- The PSP call budget comfortably exceeds the checkout burst (a negotiated higher limit, or a second PSP): then start the payment synchronously in `POST /v1/orders`, as most platforms do, and keep the asynchronous path only for confirmation.
