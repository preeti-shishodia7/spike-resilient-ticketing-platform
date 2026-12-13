# ADR-0012: Authentication and session handling

- **Status:** Proposed
- **Topic:** customer identity, session lifetime during a purchase, token binding, service and operator access

## Context

The design assumed that users are authenticated before they join the queue and that every route requires a login, without saying what the credential is. Three properties of the system constrain the answer:

- Up to 10M people must be signed in before a drop. That is a traffic spike of its own, just before the one the platform is built for.
- The reserve path has two dependencies, the gateway and Redis, and must not gain a third.
- A purchase runs 15 to 30 minutes and leaves the site for a bank page. The customer must not lose it, and above all must not lose a paid order, because a session ended.

Queue, admission and re-entry tokens are already signed and verified locally with no lookup. They were described as "bound to user, event and device" without saying what binds them to a device.

## Options

### How a request proves who the customer is

| Option | Pros | Cons |
|---|---|---|
| A. Opaque session ID, looked up in a session store on every request | Instant revocation; simple | A store on every route, including reserve; 10M sessions polled every few seconds; a store outage signs everyone out |
| B. Signed access token, verified locally, short-lived, with a refresh token | No lookup; the same pattern as the other tokens; an outage of the issuer does not affect verification | Revocation is not instant; refresh is a new traffic pattern |
| C. Long-lived signed token, no refresh | Simplest | A stolen token is good for days; no practical revocation |

### Who issues it

| Option | Pros | Cons |
|---|---|---|
| D. Our own sign-in (user ID, password, Turnstile); our auth service issues our own tokens | No vendor limit, per-user fee or SMS on the sign-in spike; tokens carry what we need (device key, session) | We own password storage, credential stuffing and recovery |
| E. Bought identity provider issues the tokens the platform uses | Least to build | The vendor's token format, lifetimes and refresh endpoint are on our path during a sale; no room for our own claims |
| F. Bought provider for sign-in only; our auth service issues our own tokens | The vendor is off the path after sign-in | A vendor sign-in cap and per-user fee at 10M users; one-time codes need SMS delivery |

### What "bound to device" means

| Option | Pros | Cons |
|---|---|---|
| G. Device fingerprint from headers and browser traits | Nothing to install | Guessable and copyable; changes by itself; a bot signal, not a credential |
| H. A key pair created on the device; tokens carry its thumbprint; requests carry a signed proof | A copied token is useless without the private key; verified locally | Client work; a lost key (cleared browser data) means signing in again |

### An access token that expires mid-purchase

| Option | Pros | Cons |
|---|---|---|
| I. Refresh is always required | One rule | An auth-service outage ends purchases in progress |
| J. A longer token life for everyone (60 minutes) | One rule | The exposure of every stolen token grows fourfold, on every route |
| K. Purchase routes accept a recently expired token | The exposure grows only where it is needed | A second rule at the gateway |
| L. A separate order-scoped token issued at checkout | Narrowest scope | Another token type; does not cover the hold before checkout |

## Decision

**B, D, H and K.**

1. **Sign-in: built.** `POST /v1/users` and `POST /v1/sessions` take a user ID, a password and a Cloudflare Turnstile token. The auth service verifies the Turnstile token server-side (`siteverify`) before checking the password, stores only Argon2id hashes, gives one error for unknown user and wrong password, and caps failed attempts per account and IP. No SMS, email, one-time code or passkey. **Turnstile: bought.** Password recovery is out of scope for this proposal (doc 8, section 8.2).
2. **Access token:** a JWT, not an API key: an API key needs a lookup on every request, which would put the auth service on the reserve path; a JWT is checked by signature alone. Signed (ES256), 15 minutes, carrying the account, the session and the device-key thumbprint. Verified locally at the edge and the gateway with cached public keys. **Refresh token:** opaque, 30 days sliding, rotated on every use; reuse ends the session.
3. **Revocation:** a short token life plus a revocation list pushed to gateways and the edge and held in memory. Refresh is refused for a revoked session. No lookup on any request.
4. **Device key:** a non-extractable key pair on the device. The access token and the queue, admission and re-entry tokens carry its thumbprint, and each sign-in, queue and purchase request carries a proof signed with it (the proof-of-possession idea of DPoP, RFC 9449). For reserve, the admission token's account and device key must equal the access token's, and the proof must be signed by that key.
5. **Sign-in before the spike:** its own gateway route group, service, store and limits; capped at 2,000 sign-ins/s, our own choice that sizes the hashing CPU; most returning customers only refresh. Joining needs sign-in; positions are drawn at T-0, so joining anywhere in the pre-queue window costs nothing. Turnstile is never called after sign-in.
6. **Purchase grace:** checkout, hold cancel and the order routes accept an access token up to 45 minutes past expiry if signature, device proof and revocation list pass. Reserve needs an unexpired token.
7. **Orders belong to accounts, not sessions.** Workers, webhooks and confirmation never read a session. `GET /v1/orders` returns a customer to an order from any device.
8. **Services:** a workload identity per deployable, mutual TLS with allow-lists, and per-deployable Kafka ACLs, Redis ACL users and database roles (per role inside the two job deployments, [ADR-0013](0013-cost-and-idle-capacity.md)), matching the data ownership in [ADR-0011](0011-shared-order-database.md).
9. **Operators:** corporate single sign-on with multi-factor authentication; one way in, the operations API; roles; a second approver for anything that moves money, releases stock in bulk, weakens a control or resumes after a correctness pause; an append-only audit trail. Switches that stop or slow need one person and work even if the audit store is down.

Detail in [doc 8](../08-authentication.md); rate limits in [section 2.3](../02-architecture.md#23-traffic-shaping-at-the-edge).

## Consequences

**Positive**

- No session lookup anywhere on the purchase path; the reserve path keeps two dependencies.
- A Turnstile outage during a sale affects only people who are not yet signed in (sign-in fails closed). An auth-service outage does not end purchases in progress.
- A queue or admission token copied or sold to another account or device does not work.
- A paid order cannot be lost to an expired session, a closed browser or a change of device.
- The sign-in surge is isolated from reserve and checkout.
- Every operator action is attributable, and the dangerous ones need two people.

**Negative**

- **Revocation is not instant.** Seconds when the push works; up to the token's remaining life when it does not. On purchase routes that is up to an hour because of the grace.
- **The purchase grace widens the window for a stolen token** on those routes. It is still bound to the device key and limited to the holder's own hold and order.
- **An auth service to build and run**, with a store and signing keys. Key handling becomes a critical operation: no rotation inside the change freeze, two valid keys at all times.
- **Client work:** key generation, request proofs and background refresh in the web and mobile clients. A customer who clears browser data mid-queue must sign in again (same position, new key).
- **The device key is not proof of a person.** A seller can hand over the whole account and device, or complete the purchase for a buyer. Purchase limits, the transfer lock and post-sale review are the controls for that, not cryptography.
- **In a browser the key is only as safe as the page.** An injected script could use it while the page is open, though not export it.
- **We own password security.** Accounts are free to create, so the per-account purchase limit is weaker: Turnstile and signup rate limits, accounts that must exist before the pre-queue opens, and the per-instrument limit carry it. Credential stuffing is met by Turnstile, the failed-attempt caps and edge bot scoring. Password hashing costs ~100 cores at the sign-in cap (doc 8).
- **Sign-in depends on Turnstile.** If it is down, new customers cannot sign in or join; someone who finishes signing in after T-0 joins at the back.
- **Two-person rules slow an incident** and need a second approver on call for every large drop.

## Revisit when

- Measured use of the purchase grace is negligible (then shorten it) or the revocation lag proves too long in a real fraud case (then add a lookup for specific high-risk actions, off the reserve path).
- Account abuse (farmed free accounts) defeats the per-account limit despite the instrument limit; then add a verified channel at signup.
- Regulation requires stronger customer authentication for ticket purchase than a password.
