# Reservation check

A one-minute check of the Redis inventory gate from [docs/02 §2.4](../../docs/02-architecture.md#24-inventory-reservation-design). It runs the same Lua scripts and hold logic as the purchase service: it imports `internal/inventory` and has no copy of its own.

```bash
make check-reservation   # from the repository root; needs only Docker
```

- **`main.go`**: a thin HTTP wrapper around `internal/inventory`:
  - `POST /v1/events/{event_id}/holds` (needs an `Idempotency-Key` header) checks the per-user limit and the stock, takes the units and creates a hold with an expiry.
  - `POST /confirm/{hold}` moves the held units to sold; `POST /release/{hold}` returns them to stock.
  - A reaper returns the units of expired holds. It is safe in every replica, because a hold is released at most once.
  - `GET /stats` and `POST /reset?stock=N` are for checking and resetting.
- **`loadtest/`**: 50,000 buyers race for 5,000 units at a concurrency of 200. 10% repeat their request with the same idempotency key, 80% pay and the other holds expire. It prints throughput and p50/p95/p99, then checks:
  - nothing is oversold;
  - `available + held + sold = total`;
  - holds granted never exceed the stock;
  - sold equals confirmed holds;
  - expired holds are back in stock;
  - repeated requests got the same hold back.

  It exits non-zero if any check fails.

Sample run (laptop, colima, 6 CPU):

```
throughput     14391 req/s over 3.474s
latency        p50 8.0ms   p95 30.1ms   p99 49.3ms
holds granted  5000   sold out 45000   errors 0
idempotency    500 retries returned the same hold, 0 did not
final          total 5000 = available 1016 + held 0 + sold 3984
✅ no oversell · ✅ every unit accounted for · ✅ expired holds returned · ✅ idempotent retries
```
