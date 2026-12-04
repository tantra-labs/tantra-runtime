# Gap 0056: Parameterized Portfolio Strategy Backtest, Rich Series Response, Live Portfolio Rebalance Endpoint, and 30+ Stock Basket Limit

- **Severity**: high
- **Status**: open
- **Target Scope**: `tantra-runtime-api`, `tantra-runtime-api-rest` (`runs.rs`, `portfolio.rs`, `orders_basket.rs`, `registry.rs`), `tantra-runtime-strategy` (`sip_rebalancer.rs`), `tantra-runtime-backtest`
- **Related**: `tantra-runtime` gap `0044`, `tantra-core` gap `0014`, `tantra-ledger` gap `0027`, `tantra-strategies` gap `0021`, `tantra-ui-web` gap `0093`

## Problem

Bringing portfolio-level strategy backtesting and live rebalancing (such as `10_alpha30_lot_sip_backtest.py --lots 2 --sip-period 1m --duration 2y --ignore-unaffordable` and extensible multi-asset strategies like `alpha30_factor`, `qvm_diversified_lumpsum`, `monthly_sip_swing_core_satellite`, `risk_parity`) onto native `tantra-runtime` REST endpoints is blocked by six concrete server gaps:

1. **Unparameterized `POST /api/v2/backtests` Strategy Dispatch**:
   - `BacktestRequest` (`crates/tantra-runtime-api/src/requests.rs`) and `StrategyRegistry` (`crates/tantra-runtime-api-rest/src/registry.rs`) instantiate only 4 zero-parameter Rust strategies (`buy_and_hold`, `rsi_reversal`, `sip_rebalancer`, `sma_crossover`). Strategy parameters (`lots`, `sip_period`, `no_of_sip`, `ignore_unaffordable`, `sweep_residual`, `rebalance_after_sip`, momentum lookbacks, etc.) cannot be passed or validated via a strategy parameter schema on `GET /api/v2/strategies`.
2. **Buy-Only `SipRebalancer` Without Sells or Unaffordable Pruning**:
   - `SipRebalancer` (`crates/tantra-runtime-strategy/src/sip_rebalancer.rs`) only buys with 99% cash, never sells overweight positions, waits until *every* universe symbol has a bar (blocking early sessions when one constituent listed later), and lacks `lots`, `ignore_unaffordable`, and `rebalance_after_sip`.
3. **Aggregate-Only `BacktestResponse` (`GET /api/v2/backtests/{id}`)**:
   - Returns scalar `BacktestMetrics` only; omits `equity_curve` (`date`, `equity`, `cash`, `invested`), `rebalances` (per-session injected SIP, sells, buys, fees, post-trade cash), `final_holdings`, `ignored_unaffordable`, `never_held`, and `total_fees`.
4. **No Portfolio-Seeded Backtest or `POST /api/v2/portfolios/{id}/rebalance` Route**:
   - No endpoint computes a deterministic whole-share rebalance diff (`sells`, `buys`, `fees`, `cash_after`, `ignored_unaffordable`) from a stored `PortfolioDocument`'s current holdings + cash + optional SIP top-up, nor seeds a historical backtest from a portfolio's universe/holdings.
5. **`MAX_BASKET_ORDERS = 20` Truncates 30- and 50-Stock Index Rebalances**:
   - `POST /api/v2/orders/basket` caps `orders.len() <= 20`, which cannot stage a full 25–30 leg Alpha-30 or 50-leg Nifty-50 rebalance in a single atomic basket.
6. **No `GET /api/v2/universes` / Index Constituent Endpoint**:
   - UI portfolio creation and strategy backtesting need live point-in-time index member lists (`nifty50`, `nifty200_alpha_30`, `banknifty`, `nifty_next_50`, `nifty_midcap_150`, etc., ingested via `tantra-data` plan `0007`) served via `GET /api/v2/universes` and `GET /api/v2/universes/{id}` so portfolios can be seeded from any index without mirroring static symbol lists.

## How to Close

1. Expose typed parameter schemas on `GET /api/v2/strategies` (`StrategyParameterSpec`) and accept `params: BTreeMap<String, serde_json::Value>` + optional `portfolio_id` and named universe ids (`nifty200_alpha_30`, `nifty_50` — see gap `0044`) on `POST /api/v2/backtests`.
2. Wire `tantra-ledger` gap `0027` (`lot_rebalance`) into a new `EqualWeightLotSipRebalancer` strategy in `tantra-runtime-strategy` and bridge Python `catalog_steps/portfolio/*` strategies (`alpha30_factor`, `qvm_diversified_lumpsum`, `monthly_sip_swing_core_satellite`).
3. Extend `BacktestResponse` (and regenerate `schema/openapi.v2.json` + `tantra-ui-web/src/lib/api-schema.d.ts`) with `equity_curve`, `rebalances`, `final_holdings`, `ignored_unaffordable`, `never_held`, and `total_fees`.
4. Add `POST /api/v2/portfolios/{id}/rebalance` (dry-run preview + optional paper execution), add `GET /api/v2/universes` + `GET /api/v2/universes/{id}`, and raise `MAX_BASKET_ORDERS` from `20` to `100` (with chunked rate-limited broker dispatch).
