# Spike-Resilient Flash Sale & Ticketing Platform

<!-- Badges: uncomment after publishing and set the public repository path (<user>/<repo>).
[![CI](https://github.com/<user>/<repo>/actions/workflows/ci.yml/badge.svg)](https://github.com/<user>/<repo>/actions/workflows/ci.yml)
[![Go](https://img.shields.io/github/go-mod/go-version/<user>/<repo>)](go.mod)
![coverage gate](https://img.shields.io/badge/coverage%20gate-%E2%89%A5%2080%25-brightgreen)
![golangci-lint](https://img.shields.io/badge/golangci--lint-0%20findings-brightgreen)
-->

A technical strategy and architecture proposal for a checkout platform that stays **correct, fast and available** when traffic jumps from 2,000 to 500,000+ requests per second in 30 seconds.

> **Status:** the submission is the proposal documents, the high-level design diagram and the API specification. Optional supporting code: a reference implementation that runs locally (`cmd/`, `internal/`, `tools/`, `deploy/`; see [Reference implementation](#reference-implementation)).

## Problem summary

During the last drop p99 went from 300 ms to 25 s and the database hit its connection limit (capacity failures); some customers were charged without an order and a seat was sold twice (correctness failures the overload exposed). The redesign must fix both, for up to 10M concurrent users competing for 50K units, with a rate-limited payment provider (PSP) that sometimes times out.

## The proposal in one paragraph

Turn an unbounded spike into a bounded, metered flow, at the edge. A CDN and waiting room absorb over 95% of requests and admit users only as fast as the sale can complete. Reservation is one atomic Redis operation with a TTL hold. Payment and confirmation run asynchronously through Kafka at the PSP's pace. PostgreSQL decides who owns each unit **before** money is requested (reserve → pay → confirm → capture). A bank challenge (OTP, UPI) is a parked state resumed by the PSP webhook; a decline can be retried in the same order; a reconciler checks the PSP ledger against orders and inventory.

![High-level design](docs/diagrams/hld.png)

## How to read this repository

**The funnel:** 500K+ req/s at the edge → ≤ 10K reservations/s → ≤ 1,200 payment starts/s.

**Reading paths** (timed at 230 words per minute):

- **5 minutes:** this README down to the diagram.
- **15 minutes:** add [doc 2, sections 2.1](docs/02-architecture.md#21-the-core-idea) and [2.2](docs/02-architecture.md#22-request-flow) (core idea, request flow) and the [decision table at the top of doc 5](docs/05-tradeoffs.md#5-trade-off-analysis).
- **30 minutes:** add [doc 2, sections 2.4](docs/02-architecture.md#24-inventory-reservation-design) and [2.5](docs/02-architecture.md#25-asynchronous-order-pipeline) (reservation, order pipeline); [doc 5, sections 5.1](docs/05-tradeoffs.md#51-fairness-fifo-waiting-room-vs-throughput-and-simplicity), [5.2](docs/05-tradeoffs.md#52-strong-consistency-of-inventory-vs-availability-and-latency-under-partition), [5.3](docs/05-tradeoffs.md#53-synchronous-confirmation-vs-asynchronous-processing), [5.4](docs/05-tradeoffs.md#54-over-provisioning-for-peak-vs-autoscaling-lag) and [5.5](docs/05-tradeoffs.md#55-build-vs-buy); and [doc 3, section 3.7](docs/03-scalability-fault-tolerance.md#37-partial-failures) cases [(a) paid, no order](docs/03-scalability-fault-tolerance.md#a-payment-succeeded-but-the-order-write-failed), [(c) hold expired mid-payment](docs/03-scalability-fault-tolerance.md#c-reservation-expires-mid-payment) and [(h) consumer crash](docs/03-scalability-fault-tolerance.md#h-queue-consumer-crash).

Docs 1–6 map one-to-one to the brief; docs 7 and 8, ADRs 0006–0013 and the OpenAPI spec are supporting detail beyond it.

| # | Document | Covers |
|---|---|---|
| — | [HLD diagram and walkthrough](docs/diagrams/README.md) | Request flow, stores, queues, failure boundaries |
| 1 | [Problem understanding and goals](docs/01-problem-and-goals.md) | Failure modes, targets, strict vs. degradable guarantees |
| 2 | [Proposed architecture](docs/02-architecture.md) | Edge shaping, reservation, order pipeline, data placement, service boundaries, caching, pre-warming |
| 3 | [Scalability and fault tolerance](docs/03-scalability-fault-tolerance.md) | Scaling signals, shedding, retries, breakers, idempotency, partial failures, multi-region |
| 4 | [Load testing and observability](docs/04-load-testing-observability.md) | Test profiles, chaos, SLOs, alerting, reconciliation, runbook |
| 5 | [Trade-off analysis](docs/05-tradeoffs.md) | The five trade-offs and the decision taken on each |
| 6 | [Execution plan](docs/06-execution-plan.md) | v0 → v1 → v2 rollout, risks, validation gates |
| 7 | [Payments, cancellation and refunds](docs/07-payments.md) | Detail behind doc 2, section 2.9 |
| 8 | [Authentication and access control](docs/08-authentication.md) | Detail behind doc 2, section 2.10 |
| — | [OpenAPI 3.1 specification](docs/api/openapi.yaml) | Client-facing routes; open details marked `x-assumption` |
| — | [Architecture decision records](docs/adr/README.md) | Options, decision, consequences |
| — | [Reference implementation](#reference-implementation) (optional code) | Same flow end to end on colima/k3s with an emulator UI. `make up` |

Repository layout:

```
docs/        01–06 (the brief), 07–08 (detail), api/openapi.yaml, adr/, diagrams/ (hld.drawio, hld.png, hld.pdf, README.md)
cmd/         the four services: purchase-service, auth-service, webhook-service, order-worker
tools/       local tooling: emulator (UI, mock PSP), loadgen, gitserver, reservation-check
internal/    the Go packages (one module, `ticketing`)
deploy/      Dockerfile (one image, every binary), k8s manifests, Argo CD, monitoring
scripts/     behind the Makefile: make up · redeploy · gitops-push · down · destroy · test · lint · check-reservation · loadtest · summary · help
.env.example placeholders only
```

Sequence and state diagrams inside the documents are Mermaid and render directly on GitHub.

## Key decisions

| Decision | Why | Detail |
|---|---|---|
| Shape traffic at the edge with a waiting room | 99.5% of users must be told "no", nearly free | [2.3](docs/02-architecture.md#23-traffic-shaping-at-the-edge) |
| Random draw before the sale opens, approximate FIFO after | No thundering herd, no edge for fast scripts | [ADR-0001](docs/adr/0001-waiting-room-fairness.md) |
| Atomic TTL holds in Redis; every unit is a token | No hot row, no check-then-act race | [2.4](docs/02-architecture.md#24-inventory-reservation-design) |
| Redis is the gate, PostgreSQL is the record | A failover can lose a hold, never double-sell | [ADR-0002](docs/adr/0002-inventory-consistency.md) |
| Synchronous reserve, asynchronous payment and confirmation | Reserve latency no longer depends on the PSP | [ADR-0003](docs/adr/0003-sync-reserve-async-order.md) |
| Kafka keyed by `hold_id` / `order_id`, never by event | A hot event spreads over all partitions | [ADR-0006](docs/adr/0006-kafka-order-log.md) |
| Reserve durably → take payment → confirm → capture, with idempotency keys | Ownership before money; works for UPI, where nothing can be voided | [ADR-0007](docs/adr/0007-authorize-capture-idempotency.md) |
| Customer action as a parked state; payment attempts under one order | An OTP must not hold a worker; a decline must not cost the tickets | [ADR-0008](docs/adr/0008-customer-action-and-payment-attempts.md) |
| Cancellation releases units in one transaction; refunds run separately | Cancelled stock goes back on sale | [ADR-0009](docs/adr/0009-cancellation-refunds-chargebacks.md) |
| One PSP call budget; capture deferred, low priority | Drop-time PSP capacity goes to starting payments | [ADR-0010](docs/adr/0010-deferred-capture-and-psp-budget.md) |
| Services deployed independently; stores owned by domains; one order database for orders, units and payment attempts | Confirmation stays one transaction, not a saga | [ADR-0011](docs/adr/0011-shared-order-database.md) |
| Own sign-in (Argon2id, Turnstile); 15-minute access tokens verified locally, bound to a device key; purchase grace | No session lookup on the purchase path; a copied token is useless | [ADR-0012](docs/adr/0012-authentication-and-sessions.md) |
| A rate limit for every route, keyed account > device > IP; reserve and checkout limits inside the Redis scripts | Holds without throttling shared addresses or adding a dependency to reserve | [2.3](docs/02-architecture.md#23-traffic-shaping-at-the-edge) |
| One purchase service with three request pools; order workers in two groups, concurrent inside a partition | One service to own; 1,200 payment starts/s on 64 partitions, which a serial consumer misses about tenfold | [2.5–2.6](docs/02-architecture.md#25-asynchronous-order-pipeline) |
| Capacity between drops sized by the drop schedule; background jobs as roles in one deployment per domain | No idle capacity; costs a longer queue for an unscheduled spike | [ADR-0013](docs/adr/0013-cost-and-idle-capacity.md), [cost view](docs/05-tradeoffs.md#57-cost-view) |
| Pre-warm for scheduled drops; the waiting room covers the rest | Autoscaling takes minutes, the spike 30 seconds | [ADR-0004](docs/adr/0004-prewarm-vs-autoscale.md) |
| Buy the edge and managed infrastructure; build the reservation and order core | Engineering time goes to the guarantees that failed | [ADR-0005](docs/adr/0005-build-vs-buy.md) |

## Guarantees

| Strict (never violated) | Degradable (relaxed under load) |
|---|---|
| A unit is sold at most once | Freshness of availability counts |
| No money is requested until the units are reserved for that order | Exact queue ordering and ETA |
| A customer keeps at most one payment per order; any extra is reversed automatically | Time to confirmation (seconds to minutes) |
| A payment we keep always has a confirmed order | Time to capture (up to an hour; tickets are issued at confirmation and do not wait) and refund arrival (bank-dependent) |
| A confirmed order is never lost | Search, recommendations, notifications, analytics |

Cards: nothing is captured before confirmation. Single-step methods move money on approval, so the promise is worded differently: [section 1.5](docs/01-problem-and-goals.md#15-strict-guarantees-vs-degradable-behaviour).

## What I would cut for v0

- The new reservation and order core: v0 guards the current system (waiting room, PgBouncer cap, unique constraint, reserve before payment); Redis holds and Kafka come in v1 ([doc 6](docs/06-execution-plan.md#v0--stop-the-bleeding-before-the-next-drop)).
- A built waiting room: buy one; build only if cost or coupling demands it in v2 ([doc 5, section 5.5](docs/05-tradeoffs.md#55-build-vs-buy)).
- Payment attempts, deferred capture and the PSP priority budget: v0 has idempotency keys, webhook results and reconciliation only.
- Own sign-in with device-bound tokens: v0 requires sign-in before the queue on the existing login service, in its own pool.
- Automated pre-warm and drop-mode alerting: v0 uses a manual pre-scale checklist and one drop dashboard.

## Assumptions

From the brief:

- Baseline 2,000 req/s; peak 500,000+ req/s within 30 s, lasting 5–15 min.
- Up to 10M concurrent users in the waiting room; 50K units for one hot item.
- Read:write about 50:1 at peak.
- Spikes are partly scheduled, partly unpredictable (viral or bot-driven).
- Third-party PSP with rate limits and occasional timeouts.
- Multi-region users; SLO 99.95% availability and p99 < 500 ms on the reservation path.

Added (all tunable; see [section 1.2](docs/01-problem-and-goals.md#12-the-numbers-that-drive-the-design)):

- PSP limit 2,000 API calls/s, of which we use 1,600 (about 1,200 payment starts/s); p99 2 s, 30 s hard timeout; mean 500 ms (ours, unsourced), which sets the workers' in-flight window.
- Up to 4 units per order, mean 2 (about 25K orders for the hot item).
- Hold TTL 5 min to start checkout, then a 10-min payment window; about 20% of holds abandoned.
- Payment rules differ by market, so the payment design is built for the hardest case and uses India as the worked example: card payments require two-factor authentication, usually an OTP; UPI (through Intent and QR) is the main method and single-step, as are net banking and some wallets. A human step in every payment, and methods that cannot be voided, are therefore the main path; a market that asks for less skips the customer-action step. Mix about 60% UPI, 30% cards, 10% other. Evidence: [doc 1](docs/01-problem-and-goals.md#sources-for-the-assumptions).
- Card authorisations capturable for ≥ 24 h; the PSP offers idempotency keys (relied on ≤ 12 h), signed webhooks and a status query.
- Order-database transaction 10 ms mean with a synchronous standby; chargebacks up to 120 days after an event (both ours, unsourced; replaced by a load test and the provider contract).
- One home region per event for inventory writes; every unit has an ID, general admission included.
- Users sign in before queueing (user ID, password, Turnstile); full sign-ins capped at 2,000/s by our choice, about 70% needing only a token refresh (planning estimates).
- Cloud-neutral; AWS names appear only as examples.

## Tech stack

Proposal first, then "local:" (the reference implementation). Versions: `go.mod`, direct dependencies.

| Layer | Choice | Why | Where |
|---|---|---|---|
| Language and runtime | Go 1.26; one module, one image | Cheap concurrency, fast-starting pods | [v1 plan](docs/06-execution-plan.md#v1--new-reservation-and-order-core) |
| HTTP services | Standard library `net/http` | Few routes per service | [Routes](docs/02-architecture.md#what-each-route-requires) |
| Service-to-service | Mostly Kafka; sync only gateway → purchase service, workers → payment adapter; mutual TLS. Local: plain HTTP | No call chain on the purchase path | [Domains](docs/02-architecture.md#services-and-domains) |
| Edge | Bought CDN, WAF, bot protection, waiting room; vendor not decided in this proposal. Local: none | 95%+ answered before the origin | [ADR-0005](docs/adr/0005-build-vs-buy.md) |
| API gateway and regional load balancer | Gateway product not decided in this proposal (role defined); managed multi-AZ L7 load balancer, pre-warmed. Local: Kubernetes Services | Admission, limits, shedding first | [2.3](docs/02-architecture.md#23-traffic-shaping-at-the-edge) |
| In-memory store | Managed Redis Cluster, Lua; go-redis v9.24. Local: one pod | Atomic holds, no hot row | [2.4](docs/02-architecture.md#24-inventory-reservation-design) |
| System of record | Managed PostgreSQL, PgBouncer, partitioned by event; pgx v5.13. Local: one pod | Ownership before payment | [ADR-0011](docs/adr/0011-shared-order-database.md) |
| Event log | Managed Kafka; franz-go v1.22. Local: one KRaft broker | Replayable, PSP-paced | [ADR-0006](docs/adr/0006-kafka-order-log.md) |
| Key-value store | DynamoDB on-demand or equivalent; aws-sdk-go-v2. Local: DynamoDB Local | Sessions, queue, order status off PostgreSQL | [2.6](docs/02-architecture.md#26-which-data-lives-where) |
| Analytics | ClickHouse or a warehouse (not decided in this proposal), fed from Kafka. Local: none | Never queries production | [2.6](docs/02-architecture.md#26-which-data-lives-where) |
| Authentication | Own auth service: Argon2id (x/crypto), Cloudflare Turnstile, 15-min ES256 tokens; keys in KMS. Local: Turnstile stand-in | No lookup on the purchase path | [ADR-0012](docs/adr/0012-authentication-and-sessions.md) |
| Payments | PSP not decided in this proposal (needs idempotency keys, signed webhooks, status query). Local: mock PSP | No double charge | [Doc 7](docs/07-payments.md) |
| Platform | Orchestration and GitOps: not decided in this proposal; scaling on in-flight and lag plus scheduled pre-warm; secrets in a secret store or KMS. Local: k3s, HPA via prometheus-adapter, Argo CD, Secrets generated into `.run/` | CPU reacts too late | [3.1](docs/03-scalability-fault-tolerance.md#31-horizontal-scaling-of-stateless-services) |
| Observability | OpenTelemetry with tail sampling, SLO burn-rate alerts; platform bought, vendor not decided in this proposal. Local: Prometheus, Grafana, Tempo; client_golang v1.25, OTel v1.38 | One trace, reserve to commit | [4.2](docs/04-load-testing-observability.md#42-signals-that-matter) |
| Testing and quality | k6, chaos, game days. Local: `go test -race`, 80% gate, golangci-lint, miniredis, embedded-postgres, kfake | Correct under concurrency | [4.1](docs/04-load-testing-observability.md#41-load-testing-plan) |
| Local development | colima + k3s; `make up`, `make redeploy`; Docker Compose for `make check-reservation` | Whole flow on a laptop | [Below](#reference-implementation) |

Routing is the standard library's `http.ServeMux` with method-and-path patterns; middleware is a few functions in `internal/platform/httpx`. No web framework.

## Reference implementation

A reference implementation that runs locally, not production code. `make up` starts the stack on colima/k3s; `make info` prints URLs and the generated local credentials (git-ignored `.run/`); `make redeploy` ships a Go change. `make test`: race detector, 80% coverage gate per `internal/` package (not `internal/emulator`, `cmd/`, `tools/`); `make lint`: golangci-lint.

**Where to look:** [`internal/inventory/scripts.go`](internal/inventory/scripts.go) (atomic Lua scripts), [`internal/orders/worker.go`](internal/orders/worker.go) (retries, dead letters, PSP timeout, shutdown), `TestNoOversellUnderConcurrency` in [`store_test.go`](internal/inventory/store_test.go).

- Some unit tests start a real PostgreSQL binary (downloaded on first run).
- Kafka redelivery and rebalance are tested against an in-memory broker (kfake) only.
- Zero oversell on real Redis (`make check-reservation`, 2026-12-13): 50,000 buyers for 5,000 units, 35,546 req/s, p99 13.8 ms, 0 oversold, all checks passed (Apple M1 Pro host, 8 cores, 16 GB; Docker in a 4-CPU, 8 GiB colima VM).
- Local load result (`make loadtest RPS=750`, then `make summary`, 2026-12-13): peak 749 req/s, reserve p99 4 ms, 0 timeouts, 0 oversold units, on one laptop VM (6 CPUs, 9 GiB) that also runs the load generator and every store, which is what limits it. At 1,500 req/s reserve p99 stayed at 17 ms but 2,186 requests (0.9%) timed out behind the local DynamoDB status write; at 3,000 req/s the service shed 12,924 requests and reserve p99 rose to 830 ms. Oversold units were 0 in all three runs.

Design targets such as 10K reservations/s and p99 < 500 ms are in [doc 1](docs/01-problem-and-goals.md); they are not measured here.

### Differences from the proposal

- **Topology:** one node, one replica per store, no multi-AZ; Redis not persisted.
- **Autoscaling:** HPA on reserve in-flight requests plus CPU; no edge request-rate signal.
- **Edge:** no CDN or WAF; a Turnstile stand-in; the waiting room is a rate formula and its admission token is not enforced.
- **Auth:** no device proof (DPoP) and no revocation push; the per-IP failure cap is per pod, in memory.
- **Order table:** one unpartitioned `orders` table; the proposal partitions every order table by `event_id` ([doc 2, section 2.6](docs/02-architecture.md#order-database-essentials)).
- **Payments:** a mock PSP; `payments`, `status-checks` and `cancellations` routes not built; units are counters, not rows; retries in place, no `*.retry` topic.
- **Observability:** tail sampling in each process, not a collector; no log store (logs carry `trace_id`); alerts go to a null receiver.
- **Operations routes:** `/v1/admin/*` use a shared `X-Admin-Token` added by the emulator proxy (the proposal: operator SSO); `GET /v1/events/{event_id}/availability` is not in the OpenAPI spec.
- **Security:** Argo CD without TLS, Redis and Kafka without auth, reachable only via `127.0.0.1` port-forwards. `tools/gitserver` exists only so Argo CD has a repository to watch locally; in production Argo CD watches the real repository.

## Secrets policy

This repository contains no secrets and must not receive any: no API keys, tokens, passwords, certificates or `.env` files, in the working tree or in history. Configuration is documented with placeholders in [`.env.example`](.env.example); `.gitignore` excludes `.env` and key material.
