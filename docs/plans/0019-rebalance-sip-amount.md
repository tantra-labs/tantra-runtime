# 0019 — Rebalance SIP as a cash amount (`sip_amount`)

**Status**: Ready for Implementation

## 0. Executive Summary & Objective

`POST /api/v2/portfolios/{id}/rebalance` only accepts a SIP as `lots` (fresh budget =
`lots * sum(prices)`). The UI converts a rupee SIP into lots against the full universe, but with
`ignore_unaffordable` the route prunes expensive names first and then the allocator recomputes the
budget as `lots * sum(active prices)`, so every pruned name silently removes its share of the SIP.
Observed: a ₹2,00,000 SIP on a 30-name Nifty 200 Alpha 30 basket became a ₹90,109 budget
(₹68k invested, ₹21.6k idle cash), and the shrunk per-stock target left more names with 0 shares.

Objective: accept the SIP as an exact cash amount that is never rescaled by pruning.

## 1. Context & Gaps Covered

- Route: `crates/tantra-runtime-server/src/portfolio.rs` `post_portfolio_rebalance`.
- DTO: `crates/tantra-runtime-api/src/rebalance.rs` `PortfolioRebalanceRequest` / `PortfolioRebalanceResponse`.
- Allocator (unchanged): `tantra-ledger` `prune_unaffordable_first_tranche`, `rebalance_equal_weight_lot_pool`.
- Backtests keep the lot model on purpose (Python parity); only the live rebalance route changes.

## 2. Component Specifications & Phases

1. `PortfolioRebalanceRequest.sip_amount: Decimal` (`#[serde(default)]`, 0 = none). Validation:
   `0 <= sip_amount <= 1e12` else 422 `invalid_sip_amount`; `sip_amount > 0 && lots > 0` → 422
   `sip_amount_with_lots`.
2. Route: pool cash = portfolio cash + `sip_amount` before pruning and allocation (lots stays 0).
   Response `sip_budget` = `sip_amount` (or `lots * sum(prices)` on the lot path).
3. Regenerate `schema/openapi.v2.json`; sync `tantra-docs`; regenerate `tantra-ui-web` `api-schema.d.ts`.
4. `tantra-ui-web`: send `sip_amount` instead of converting to lots; drop `computeLotsFromSipAmount`.
5. Tests: SIP budget preserved under pruning; conservation; negatives for both validation errors.
