# 0017 — Daily loss and day rollover reach the risk gate

**Status**: Ready for Implementation (2026-12-21)
**Closes**: gap [0059](../gaps/0059-daily-loss-and-day-rollover-never-reach-the-risk-gate.md), `tantra-risk` gap 0009
**Scope**: `tantra-risk` first, then `tantra-runtime` (`engine`, `server`)

## 0. Executive Summary & Objective

A configured `max_daily_loss` must stop trading when it is reached, start fresh on the next IST day, and survive a restart. Today it does none of these: nobody reports losses to the gate and nobody starts a new day.

## 1. Context & Gaps Covered

- No caller of `RiskEngine::record_pnl`, `record_realized_loss` or `roll_session` outside `tantra-risk` tests.
- **Found while planning**: a snapshot does not store why trading was halted. After a restart a limit halt looks like an operator halt and is never lifted by a new day.
- **Found while planning**: a fill's time comes from the broker. If it could move the day forward, one fill with a wrong date would erase today's losses.

### Decisions

1. **The gate rolls itself.** `check_order*`, `check_order_fast`, `check_decision` and `record_pnl` take the host's `now` and first call `roll_to(now)`: a later IST day clears the day's counters and lifts limit halts; the same or an earlier day does nothing. One date comparison, no allocation.
2. `record_fill` and `record_cancellation` do not move the day: their times may come from a broker.
3. The first call on a new engine only notes the day. It does not clear counters.
4. `record_pnl` takes `now`. This breaks the signature on purpose; there is no production caller to migrate.
5. **Found while planning**: `resume_global` returns to `Active`. If an operator set reduce-only before the limit halt, the new day would silently drop it. A limit halt therefore remembers reduce-only and a new day returns to it; the snapshot stores that too. `set_reduce_only` also clears the halt cause.
6. Limit halts lifted by a new day are reported to the audit observer as `system:day_rollover`. Operator halts stay.
7. Snapshots store the halt causes. The fields default to empty, so old snapshots still load; a halt without a cause counts as an operator halt.
8. `RiskSnapshot::scope_at(now)` decides what to restore, by the snapshot's `session_day` (or `taken_at` when it has none). From an earlier day, only operator halts are restored. This replaces `restore_scope` in the server.
9. **Reporting**: `PortfolioActor` reports the realized profit or loss of each fill it applies, without fees. A late fill counts on the day it is applied: too strict is the safe side.
10. **Crash safety**: when the actor rebuilds from its event log it adds up today's losses per algo and hands them to `restore_daily_loss`, which only ever raises the gate's values. A loss after the last snapshot is therefore not lost.
11. **Paper accounts opened through REST do not report.** The gate is shared, so one caller's paper losses would stop every other caller.

12. **Closing orders stay possible after the daily-loss limit** (operator's decision, 2026-12-21). Under a halt caused by the daily-loss limit, global or per algo, an order that comes through `check_order_reducing` passes the halt and the loss check. Every other rule still applies to it. An operator halt still blocks everything except cancels, and so does a halt for the order-to-trade ratio.
13. Only a caller that has compared the order with its own position book may use `check_order_reducing`: opposite side, and no more than what is held after the closing orders already working. The REST order route does this today. Strategies, live execution and the gated executor call `check_order`, so their exits stay blocked until phase D.

## 2. Component Specifications & Phases

- [x] A. `tantra-risk` (`eddfc31`): `roll_to`, `record_pnl(.., now)`, `restore_daily_loss`, halt causes in the snapshot, `scope_at`. Tests in `session_rollover_tests.rs` and `snapshot_restore_tests.rs`. Close gap 0009.
- [x] B. `tantra-runtime-engine` (`7e44fe7`): `PortfolioActor::with_risk_gate(risk, clock)`, used at both places in `actors/live.rs`; today's losses on rebuild.
  - One shared reporter for all accounts (the gate, the clock, and today's losses per account and algo), not one per actor: two accounts may run the same algo, and "the larger of the gate and one account's log" would then count too little. After each applied fill: `record_pnl(algo, pnl, now)` and add the loss to that account. After each rebuild: set the account's losses from its log, add up all accounts, call `restore_daily_loss` with the sums.
  - In `LiveExecution::start` every account is rebuilt before the first fill is fed (steps 5 and 6), so the sums are complete. `keeper_task` must give a restarted actor the same reporter.
  - `portfolio_events` does not store when a fill was applied, only the fill's own time. On rebuild a fill counts for today when its IST day is today or later. A late fill dated yesterday is covered by the 5-second snapshot only; closing that needs a time column (a migration).
  - Report after `commit_fill` succeeds. If it fails after the append, the actor is stale and the rebuild reports the loss.
  - The gate counts in INR: a result in another currency is logged as an error, never added as if it were INR.
- [x] C. `tantra-runtime-server` (`baa4aef`): `scope_at` instead of `restore_scope`; the snapshot loop calls `roll_to`, so the status page is right after midnight without an order. **Found while planning**: `orders.rs` `check_risk` passes the quote's time as the gate's `now` (1970 without a quote). A quote dated tomorrow would then clear today's losses, so the route must pass the host's clock. Check every other caller for the same mistake.
  - **Found while planning**: `orders.rs` `state_refusal` refuses every order while halted, before the gate is asked, so decision 12 would not reach the REST route. Under a `DailyLoss` halt it must let a reducing order through to the gate.
  - **Found while planning**: `state.rs` `set_trading_state_with_reason` ignores a halt when trading is already halted. An operator who halts during a limit halt must turn it into an operator halt, or the new day lifts it.
  - **Found while planning**: `OrderLedger::position` counts what working orders may still fill. A sell against an unfilled resting buy therefore looks like a closing order although nothing is held. Decision 13 needs the filled position, less the closing orders already working, and check and record must not interleave with another order of the same account.
- [x] A2. `tantra-risk` (`eddfc31`): decision 12. `HaltCause::DailyLoss` tells the loss halt apart from the order-to-trade halt.
- [ ] D. Position-checked exits for the other callers of `check_order`. A partly filled or repeated exit must not turn the position around.
  - **Found while planning**: in live execution the `RiskActor` is the only gate. `ExecutionActor::with_exec_stack` (which adds `tantra-exec`'s `RiskGatedExecutor`) has no caller. `AccountRouter::place_order` refuses every order while the gate is halted, whatever the cause.
  - Exits are checked against the broker, not the portfolio actor: the broker's positions and order book move together, while the portfolio only sees a fill after the feeder applies it, so it could still show shares a filled exit has already sold. Zerodha, Angel One, Upstox and paper implement `fetch_positions`; an adapter without it fails closed (the exit is refused and logged).
  - `AccountRouter::closable(order)`: the account named by `client_id`; the broker's net position in that instrument and the account's product, on the side the order closes; less the unfilled rest of that account's working orders on the order's side. Never below zero.
  - `RiskActor` (optional exit check, set by live execution through `SupervisorConfig`): when `check_order` refuses with `DailyLossExceeded`, `GlobalHalted` or `AlgoHalted`, it asks the exit check with a short timeout, subtracts its own exits forwarded and not yet acknowledged, and if the order fits it calls `check_order_reducing`; the gate decides. Otherwise the first refusal stands. Only that refusal path reaches the broker; the normal path is unchanged.
  - `AccountRouter::place_order`: under a `DailyLoss` halt an order passes only when it fits `closable`; other halts still refuse everything. `ExecutionActor` places orders one at a time, so an earlier exit is already in the broker's order book.
  - `RiskGatedExecutor` (`tantra-exec`, not used in production today): the same refusal path with its inner broker's positions and order book, holding one async lock from the check to the placement.
  - `strategy/runner.rs` and `strategy/dispatch.rs`: unchanged. Nothing reports losses to their gates (the runner builds its own; the dispatcher has no production caller), so the daily-loss limit cannot trip there.

**Verification**: a losing round trip halts the next order at the limit; the next IST day trades again; an operator halt and an operator reduce-only survive the day change; a restart keeps the loss even when the snapshot is older; a rebuild does not count twice; a fill dated in the future does not clear today's loss; after the limit trips a closing order passes and an opening one does not, and under an operator halt neither does. fmt, clippy, targeted tests, `make prod` in both repos.
