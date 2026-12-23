# 0066 — A claimed order that never reached the venue is replayed as accepted

**Status**: open (2026-12-23) · **Severity**: low (needs three store failures in a row)
**Origin**: gap 0065 item 20 (wave 3b review). Root plan 0027 step 4.
**Area**: `tantra-runtime-server` (`order_persistence.rs` `claim_key`, `replay`), `tantra-runtime-persistence` (`order_ledger.rs`)

## What's stubbed or hardcoded

A placement claims its idempotency key in `order_ledger` before it is submitted. If the claim's INSERT commits but the driver reports an error, `claim_key` re-reads the row (placed if it is ours) and, when the re-read fails too, releases it with `release_claim` (since `2d49379`). When the release also fails, the answer is 503 and the row stays. A retry with the same key then hits `Duplicate`, and `replay` answers 200 with the stored order and records it in memory as if it was submitted, although it never reached the venue. On the paper venue the next restart cancels it; on a live venue it would look like a resting order that does not exist. The server test `orders_restart_tests` (`CommitsThenDark`) pins today's behaviour.

## Why

The ledger row has no state for "claimed, not yet submitted", so a replay cannot tell an order that was sent from one that was not.

## How to close it

Store a claim state on the row (e.g. `claimed` until the first save after submit). A replay of a `claimed` row older than a short lease (longer than any submit takes) submits it under the same key, or answers 409 `claim_unconfirmed` so the client retries later. Either way, a row still within the lease must not be submitted twice: another replica may be submitting it now. Pair this with the live venue's own client-order-id lookup (gap 0053) before resubmitting.
