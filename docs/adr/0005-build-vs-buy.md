# ADR-0005: Build vs. buy for the queue, waiting room and bot protection

- **Status:** Proposed
- **Trade-off:** build vs. buy

## Context

The redesign needs a message log, a virtual waiting room and bot protection, among other infrastructure. The team is limited and the next big drop has a date. We need the largest risk reduction per engineering week, without handing the business's core guarantees to a third party.

## Decision criteria

1. Is it a differentiator or does it encode a business invariant? → build.
2. Is it a commodity, or an arms race that needs scale we do not have? → buy.
3. How quickly is it needed?
4. How hard is it to leave the vendor later?

## Decision

| Capability | Decision | Reasoning |
|---|---|---|
| CDN / WAF / DDoS protection | **Buy** | Global PoP footprint; commodity |
| Bot protection | **Buy** | Adversarial, constantly changing; vendors see attacks across many customers |
| Waiting room | **Buy now (v0/v1); re-evaluate in v2** | Available in days and removes the biggest risk first. Build later only if per-user cost at 10M scale, or the need for tighter coupling with inventory, justifies a team owning it |
| Customer sign-in (accounts, passwords, failed-attempt caps) | **Build** (moved from buy) | No vendor sign-in cap, per-user fee or SMS on the sign-in spike. Turnstile, the human check at signup and sign-in, is bought ([ADR-0012](0012-authentication-and-sessions.md)) |
| Auth service (our own access and refresh tokens, revocation) | **Build** (thin layer) | It decides what sits on the request path. Our own tokens keep sign-in off everything after it and let tokens carry the device key ([ADR-0012](0012-authentication-and-sessions.md)) |
| Operations API (roles, approvals, audit) | **Build** (thin layer) on bought corporate single sign-on | The roles and the two-person rules are ours; operator identity is not |
| Message log (Kafka) | **Buy managed** | The value is in our topic, key and consumer design, not in running brokers |
| Redis, PostgreSQL, DynamoDB (key-value) | **Buy managed** | Same |
| Purchase service (which contains the reservation service), order pipeline, state machine | **Build** | These are the no-double-sell and no-double-charge guarantees |
| Admission controller | **Build** (thin layer) | Encodes our capacity model; links queue, inventory and PSP health |
| Reconciliation and invariant checking | **Build** | Specific to our data and PSP |
| Observability platform | **Buy**; build SLOs, dashboards, alerts | |
| Load generation | Use open source (k6) | |

## Consequences

**Positive**

- v0 can ship in weeks.
- Engineering time goes to the code that caused the last incident.
- Operational load of stateful infrastructure is carried by providers.

**Negative**

- Recurring vendor cost, which for the waiting room scales with users. At 10M users per drop this, with bot protection and edge delivery, is expected to be the largest cost that grows with the audience (doc 5, section 5.7; a judgement, no prices).
- Less control over queue behaviour and edge failure modes; a vendor outage during a drop is our outage.
- Vendor limits and quotas must be negotiated and tested before each large drop. This includes Turnstile's capacity at the sign-in cap.
- A Turnstile outage blocks new sign-ins (fail closed). It does not affect customers already signed in, because refresh needs no Turnstile check.

## Lock-in mitigations

- Admission tokens use our own signed format, verified at our gateway; the waiting-room vendor is replaceable without origin changes.
- Kafka, Redis and PostgreSQL are used through standard protocols, with no provider-specific features on the hot path.
- A secondary CDN is configured for the largest drops.
- Sign-in is ours, so no vendor holds customer credentials; Turnstile can be replaced without touching accounts or tokens.
- Vendor behaviour is part of the load and chaos tests.

## Revisit when

Annual waiting-room spend (per-user price × users per drop × drops per year, or the minimum commitment) exceeds the cost of a small team to build and run one; the vendor will not price by drop or cap the per-user term; or a vendor limitation blocks a required behaviour (the draw by account, device-key binding). Bot protection stays bought in every case. The levers to pull first are in doc 5, section 5.7.
