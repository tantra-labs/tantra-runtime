# 0050 — `/portfolios/{id}/risk` has no time-series risk metrics

**Status**: open (2026-12-01)

## What's stubbed or hardcoded

`GET /portfolios/{id}/risk` reports concentration only (HHI, effective N, weights,
sector and underlying weights). The web Risk tab also shows annualized return, Sharpe,
realized volatility, max drawdown, 95% VaR / CVaR, beta, tracking error, excess return,
best/worst day, per-holding risk attribution and pairwise correlations. Those are
computed in `tantra-ui-web` (`src/lib/portfolio-risk.ts`, `/api/portfolio-risk`) from
daily closes, through the `tantra-wasm` quant bridge.

## Why

Plan 0014 Phase A unified valuation, storage and concentration; return-series risk
was out of scope. `tantra-ui-web` gap 0090 keeps the WASM-backed metrics until this
endpoint exists, rather than dropping them from the tab.

## How to close it

Add a range-parameterized time-series risk response (`?range=3M|6M|1Y|2Y|3Y|5Y&benchmark=`)
computed over the lakehouse daily closes with the `tantra-agent-analytics` /
`tantra-core::quant` engines, then retire `portfolio-risk.ts`, `portfolio-risk-math.ts`
and `/api/portfolio-risk` in `tantra-ui-web`.
