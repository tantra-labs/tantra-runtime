# 0061 — Portfolio risk and impact do not use the signed concentration API

**Status**: open (2026-12-21) · **Severity**: medium
**Area**: `tantra-runtime-server` (`portfolio.rs`)

## What's stubbed or hardcoded

`GET /portfolios/{id}/risk` feeds absolute market values into the long-only snapshot, and `POST /portfolios/{id}/impact` answers `422 short_impact_unsupported` when a trade touches a short. `tantra-ledger` provides the signed versions since gap 0025: `compute_signed_concentration_snapshot`, `apply_trades_signed`, `compute_signed_impact_delta`.

## How to close it

Call the signed functions, remove the 422 and the absolute-value feed, and keep long-only answers identical.

**Verification**: `portfolio_risk` tests with a short book (weights over gross exposure add up to 1), an impact that opens, reduces and flips a short, and unchanged results for long-only books.
