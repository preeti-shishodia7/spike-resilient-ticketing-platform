# ADR-0001: Waiting room ordering — random draw, then approximate FIFO

- **Status:** Proposed
- **Trade-off:** fairness vs. throughput and simplicity

## Context

Up to 10M users compete for 50K units. Most arrive within seconds of the sale opening. We must decide who is admitted first, and that decision has to be made at about 300K joins per second without creating a new bottleneck.

"First come, first served" sounds fair, but at this scale arrival order is decided by network latency and automation, not by intent. It also gives every client a reason to send requests at the exact opening millisecond, which is the thundering herd that broke the last drop.

## Options

| Option | Pros | Cons |
|---|---|---|
| A. Strict global FIFO | Easy to explain | Needs a global sequencer at 300K/s (a hot, stateful, single point); favours bots; maximises the herd |
| B. Pure lottery for the whole sale | Simple; no herd | Late arrivals rank the same as on-time users; feels arbitrary |
| C. Random draw for everyone present at T-0, arrival order after | No herd; no advantage to speed before T-0; intuitive after T-0 | Ordering after T-0 is approximate across PoPs |
| D. No queue | Nothing to build | Unbounded load on the origin |

## Decision

**Option C.**

- A pre-queue opens at T-30 min. At T-0 every user in it receives a random position. Joining needs sign-in ([ADR-0012](0012-authentication-and-sessions.md)), and joining anywhere in the window gives the same chance; someone who finishes signing in after T-0 joins at the back. The draw is over accounts, so many devices on one account are one position.
- Users arriving after T-0 are appended in arrival order, using per-PoP sequence blocks merged by timestamp. Ordering is accurate to a few seconds, not strict.
- Position is carried in a signed token held by the client. The server-side state is one `now_serving` number per event, published through the CDN.
- **One admission buys one checkout.** The admission token is spent when checkout starts. A customer whose payment then fails through their own attempts, times out, or who cancels, rejoins the queue at the back. A customer failed by us or by a provider that never answered receives a single-use re-entry token that skips the queue but not the stock. Detail in [doc 2, section 2.3](../02-architecture.md#23-traffic-shaping-at-the-edge).

## Consequences

**Positive**

- The incentive to flood the site at T-0 disappears; pre-queue arrivals are spread over 30 minutes.
- The queue is stateless at the origin and scales with the CDN.
- Bots gain nothing from speed; controls can focus on account and device limits.

**Negative**

- No exact, auditable global position; positions and ETAs are estimates.
- A user who arrives one second after T-0 is behind everyone in the draw. This must be communicated clearly ("join before the sale opens").
- Signed tokens must be bound to user, event and device, and admission must be single-use, or tokens could be shared or sold.
- A customer declined by their bank loses their place and queues again. We cannot reliably tell a bank fault from a customer error, so the rule does not try; the alternative (reserve again directly) would let whoever retries fastest take returned units ahead of the queue.
- Re-entry tokens are a second way in. They are limited to failures that were not the customer's (ours, or a provider that never answered), counted against the admission limit and monitored, because an unbounded priority lane would undo the fairness of the draw.

## Revisit when

Regulation or a partner contract requires provable strict ordering, or abuse of the draw (mass account creation) is not containable with account-level controls.
