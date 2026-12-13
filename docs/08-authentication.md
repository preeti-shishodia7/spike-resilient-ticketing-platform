# 8. Authentication and Access Control

Summary: [doc 2, section 2.10](02-architecture.md#210-authentication-and-access-control-summary); decision: [ADR-0012](adr/0012-authentication-and-sessions.md).

**Rules.** A request that changes state or returns personal data needs an access token and device proof, else `401` at the edge or gateway; only public cached content (catalog, availability, shared queue status), signup and sign-in are anonymous. **Nothing on the reserve or checkout path calls an identity service:** every credential is verified locally: authentication adds CPU, not a dependency.

## 8.1 Customers

| Aspect | Design |
|---|---|
| Sign-in | **Our auth service**: user ID, password, **Cloudflare Turnstile** token. `POST /v1/users` creates the account; `POST /v1/sessions` returns tokens. No SMS, email, one-time code or passkey |
| Passwords | **Argon2id** hashes only; unknown user and wrong password get the same error |
| Turnstile | Checked with `siteverify` **before** the password; single use, short-lived. Failure or timeout fails closed ("sign-in is busy", retry on `Retry-After`); refresh skips it, so during a Turnstile outage signed-in customers see nothing |
| Tokens | **15-minute ES256 JWT** (`sub`, `sid`, device-key thumbprint) and a 30-day refresh token rotated on every use. Not API keys: a lookup per request would put the auth service on the reserve path |
| Verification | At edge and gateway with cached public keys; services behind trust only the identity the gateway forwards over mutual TLS |
| Revocation | Revoked sessions and banned accounts pushed to gateways, in memory (full copy every 30 s): seconds to revoke, no store on the reserve path |
| Signing keys | KMS; two valid at once (no rotation gap); no rotation in a drop |

| Figure (assumptions) | Value |
|---|---|
| Password | ≥ 10 characters |
| Argon2id cost | 50 ms CPU, 64 MiB per hash: ~100 cores, ~6.4 GiB at the 2,000/s cap (refresh does not hash) |
| Failed attempts | 5 per account per 15 min, then a 15-min lock; per IP scaled by address class |
| Signup | IP 10/h × address class, device 3/h, within the 2,000/s cap (doc 2, section 2.3) |
| Turnstile timeout | 2 s (doc 3, section 3.5) |

**Device binding.** The client creates a non-extractable key pair (WebCrypto; hardware-backed on mobile). Access, queue and admission tokens carry its thumbprint; purchase requests carry a short proof signed by it (the DPoP idea, RFC 9449; valid 60 s). `POST /v1/events/{event_id}/holds` rule: *admission token account = access token account, both carrying the device key that signed the request.* A copied or resold token fails; a replay returns the same idempotent result. Handing over account and device is not stopped, only limited (purchase limits; transfer lock until `PAID`).

## 8.2 Sign-in before the spike

Sign-in is a spike of its own: **own route group, service, pools, store and limits**; only the edge is shared with purchases.

- Sign-in is required to join the queue (A6), so per-account limits apply from step one; reminders from T-24 h; ~70% of returning customers only refresh (A12).
- Auth service pre-scaled at T-60 min for 20,000 refreshes/s; sign-ins and signups capped at 2,000/s, our choice, not a vendor limit (A12).
- Positions are drawn at T-0: joining any time from T-30 min costs nothing. **Sign-in stays open during the sale:** a late sign-in uses the same capped pool (2,000/s) and joins behind those already queued (doc 5, section 5.6).
- **Password recovery is out of scope** (no contact channel collected); later: a reset-only email, off the sale path.

## 8.3 Sessions during a purchase

- If background refresh fails mid-purchase, a **purchase grace** lets checkout, hold release and order status accept a token up to 45 min past expiry if signature, device proof and revocation pass. `POST /v1/events/{event_id}/holds` always needs an unexpired token.
- **Orders belong to the account, not the session:** workers, webhooks and confirmation never check one; the bank-page return needs no credential (results come by webhook).
- Trade-off: a stolen token works up to an hour, not 15 min, on purchase routes; still device-bound, revocable and limited to the holder's own hold and order.

## 8.4 Services

- Short-lived X.509 workload identity per deployable; **mutual TLS everywhere** with callee allow-lists; the gateway accepts only edge traffic.
- Least privilege: Kafka topic ACLs (producers per doc 2, section 2.6), Redis ACL users limited to key prefixes and scripts, short-lived database roles per order-core role, one PSP secret per caller. The purchase service: Redis user for inventory keys, Kafka principal for `checkout.commands` only, read-only read-model credential; no database or PSP credential (doc 5, section 5.6).
- Secrets (PSP keys, webhook secrets, signing keys, Turnstile secret) live in a secret store or KMS, never in the repository.

## 8.5 Operators

- Corporate SSO with phishing-resistant MFA, apart from customer identity. Only through the **operations API**; no direct database, Redis or Kafka credentials. Break-glass: two people, time-limited, recorded.
- Roles: viewer, support, drop operator, payments lead, fraud analyst, incident commander, platform admin.
- **Second-person rule:** stop or slow (`sale.pause`, `admission.rate`, …) needs one person; moving money, bulk inventory release, weakening a control, region or PSP failover, or resuming after a correctness pause needs two.
- Every action goes to `ops.audit` (Kafka + write-once storage): who, role, action, reason, approver. Audit store down: stop/slow still work and are replayed; all else fails closed.

## 8.6 Data protection

- **No card data reaches us:** cards go to the provider's hosted fields or SDK; `POST /v1/orders` carries only the provider's token. We hold that token and the last four digits: out of most PCI DSS scope.
- **Encryption:** TLS on every hop (mutual between services); PostgreSQL, key-value store, Kafka and backups encrypted at rest with KMS keys.
- **Telemetry** (logs, traces, Kafka payloads) carries account, order and attempt IDs only.
- **User store:** account ID, user ID, Argon2id hash, created-at, beside sessions in the auth service's key-value store. No email or phone.
- **Retention:** sessions expire by TTL; orders and payments are kept until the chargeback window passes (A15: 120 days, placeholder), then the event's partitions are archived (doc 3, section 3.2).
- **Residency:** an event's order data lives only in its home and standby regions; a market requiring in-country storage gets both inside it.
