# Gap 0056: Parameterized Portfolio Strategy Backtest, Rich Series Response, Live Portfolio Rebalance Endpoint, and 30+ Stock Basket Limit

- **Severity**: high
- **Status**: partial (2026-12-20): `total_fees` and a daily `equity_curve` (IST session close, capped at 2000 points) are on `BacktestMetrics`; `MAX_BASKET_ORDERS` is 100; `GET /api/v2/universes[/{id}]` is served; `POST /api/v2/portfolios/{id}/rebalance` dry-run preview is served (`tantra-ledger` `rebalance_equal_weight_lot_pool`, live marks, no trades). Remaining: items 1, 2, the series fields of item 3, and optional paper execution / portfolio-seeded backtest of item 4.
- **Target Scope**: `tantra-runtime-api`, `tantra-runtime-api-rest` (`runs.rs`, `portfolio.rs`, `orders_basket.rs`, `registry.rs`), `tantra-runtime-engine` (`strategy`) (`sip_rebalancer.rs`), `tantra-runtime-engine` (`backtest`)
- **Related**: `tantra-runtime` gap `0044`, `tantra-core` gap `0014`, `tantra-ledger` gap `0027`, `tantra-strategies` gap `0021`, `tantra-ui-web` gap `0093`

## Problem

Bringing portfolio-level strategy backtesting and live rebalancing (such as `10_alpha30_lot_sip_backtest.py --lots 2 --sip-period 1m --duration 2y --ignore-unaffordable` and extensible multi-asset strategies like `alpha30_factor`, `qvm_diversified_lumpsum`, `monthly_sip_swing_core_satellite`, `risk_parity`) onto native `tantra-runtime` REST endpoints is blocked by five concrete server gaps:

1. **Unparameterized `POST /api/v2/backtests` Strategy Dispatch**:
   - `BacktestRequest` (`crates/tantra-runtime-api/src/requests.rs`) and `StrategyRegistry` (`crates/tantra-runtime-engine/src/runtime/registry.rs`) instantiate only 4 zero-parameter Rust strategies (`buy_and_hold`, `rsi_reversal`, `sip_rebalancer`, `sma_crossover`). Strategy parameters (`lots`, `sip_period`, `no_of_sip`, `ignore_unaffordable`, `sweep_residual`, `rebalance_after_sip`, momentum lookbacks, etc.) cannot be passed or validated via a strategy parameter schema on `GET /api/v2/strategies`.
2. **Buy-Only `SipRebalancer` Without Sells or Unaffordable Pruning**:
   - `SipRebalancer` (`crates/tantra-runtime-engine/src/strategy/sip_rebalancer.rs`) only buys with 99% cash, never sells overweight positions, waits until *every* universe symbol has a bar (blocking early sessions when one constituent listed later), and lacks `lots`, `ignore_unaffordable`, and `rebalance_after_sip`.
3. **Thin `BacktestResponse` (`GET /api/v2/backtests/{id}`)**:
   - Still omits per-point `cash`/`invested` on the equity curve, `rebalances` (per-session injected SIP, sells, buys, fees, post-trade cash), `final_holdings`, `ignored_unaffordable` and `never_held` (`equity_curve` date/equity and `total_fees` landed).
4. **No Portfolio-Seeded Backtest or Rebalance Execution**:
   - The dry-run `POST /api/v2/portfolios/{id}/rebalance` exists; there is still no optional paper execution of the plan (must go through `POST /orders` and the shared risk gate) and no historical backtest seeded from a portfolio's universe/holdings.

## How to Close

1. Expose typed parameter schemas on `GET /api/v2/strategies` (`StrategyParameterSpec`) and accept `params: BTreeMap<String, serde_json::Value>` + optional `portfolio_id` and named universe ids (`nifty200_alpha_30`, `nifty_50` — see gap `0044`) on `POST /api/v2/backtests`.
2. Wire `tantra-ledger` `simulate_equal_weight_lot_sip` / `rebalance_equal_weight_lot_pool` (gap `0027`, landed) into a new `EqualWeightLotSipRebalancer` strategy in `tantra-runtime-engine` (`strategy`) and bridge Python `catalog_steps/portfolio/*` strategies (`alpha30_factor`, `qvm_diversified_lumpsum`, `monthly_sip_swing_core_satellite`).
3. Extend `BacktestMetrics` further with `rebalances`, `final_holdings`, `ignored_unaffordable`, `never_held` and per-point `cash`/`invested` (regenerate `schema/openapi.v2.json` + `tantra-ui-web/src/lib/api-schema.d.ts`).
4. Add optional paper execution of the rebalance plan (orders through `POST /orders`) and a portfolio-seeded backtest.
