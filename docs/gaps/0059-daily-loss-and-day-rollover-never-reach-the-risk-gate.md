# 0059 — The daily-loss limit never trips and the daily risk counters never reset

**Status**: open (2026-12-21) · **Severity**: critical for live trading
**Plan**: [0017](../plans/0017-daily-loss-and-day-rollover.md)
**Area**: `tantra-runtime-engine` (`actors/portfolio.rs`, `actors/live.rs`), `tantra-runtime-server` (`risk_persistence.rs`); provider `tantra-risk` gap 0009

## What's stubbed or hardcoded

1. `RiskEngine::daily_loss` changes only through `record_pnl` / `record_realized_loss`. Nothing in `tantra-runtime`, `tantra-exec` or `tantra-ffi` calls either one. `PortfolioActor` computes the realized profit or loss of every fill but does not pass it on. A configured `max_daily_loss` or `max_daily_loss_per_algo` is therefore checked against zero forever.
2. `RiskEngine::roll_session` has no caller outside `tantra-risk` tests. In a process that runs past midnight IST, turnover, profit and loss, order history and order-to-trade counters carry over into the next day, and a halt caused by a limit breach is never lifted.
3. `risk_persistence.rs` `restore_scope` compares calendar dates itself as a stand-in for the missing rollover.

## Why

The rollover and the per-algo loss API landed in `tantra-risk` with "consumers must migrate"; no gap in a consumer repo recorded it.

## How to close it

1. `tantra-risk` (gap 0009): the gate rolls itself. Every call that carries a time rolls first when its IST day is later than `session_day`. A host cannot forget it, and an earlier time never rolls back.
2. `PortfolioActor` reports the realized profit or loss of each new fill to the shared gate, with the fill's algo id and time. Fills replayed at start-up are not reported again: the restored snapshot already holds them.
3. A loss booked after the last saved snapshot must survive a crash: save the snapshot after a fill with a loss, or rebuild today's loss from today's logged fills and take the larger value.
4. Paper accounts opened through REST stay out: the gate is shared, so one caller's paper losses would stop everyone.
5. Remove the stand-in in `restore_scope` once the snapshot's `session_day` decides.

**Verification**: a losing round trip through the actors halts trading at the limit; the next IST day trades again; an operator halt survives the day change; restart after a loss keeps it; replay does not count twice. `make prod`.
