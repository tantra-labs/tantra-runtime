# Gap 0078 — `/reports/tax` and `/reports/fees` use approximations and only the default portfolio

- **Status**: Open (2026-12-30)
- **Plan**: root [`0036`](../../../docs/plans/0036-portfolio-fees-and-fy-capital-gains.md)
- **Target Scope**: `tantra-runtime-server`

## Problem

`GET /reports/tax` and `GET /reports/fees` read only the caller's default portfolio.
They split fees with fixed ratios instead of the recorded `fee_breakdown`, and pair buys
with sells loosely rather than FIFO with dates. Plan 0036 added the correct per-portfolio
path (`GET /portfolios/{id}/capital-gains` over `tantra_ledger::capital_gains`, and
recorded per-trade `fee_breakdown`), so the two reports now disagree with it.

## Required Changes

1. Rebuild `/reports/tax` on `tantra_ledger::capital_gains` (FIFO, calendar-month long-term
   rule, Indian FY) and take a portfolio id.
2. Rebuild `/reports/fees` from recorded `fee_breakdown`s, per portfolio and per FY.
3. Or retire both in favour of the per-portfolio routes, after checking the UI and agent
   callers.

## Verification

The same trades give identical FY totals from `/reports/tax` and
`/portfolios/{id}/capital-gains`.
