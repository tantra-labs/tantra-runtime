# 0062 — Daily-loss limit: what plan 0017 left

**Status**: open (2026-12-22) · **Severity**: medium (live trading)
**Origin**: plan 0017 (closed; gap 0059), its reviews
**Area**: `tantra-runtime-engine` (`actors/portfolio.rs`, `actors/risk.rs`, `actors/account_router.rs`), `tantra-runtime-persistence` (`portfolio_events`), `tantra-runtime-server` (`orders.rs`)

The daily-loss limit now trips, starts fresh each IST day, survives a restart, and lets closing orders through after it trips. These edges remain.

## Open items

1. **A late fill dated yesterday, applied today, then a crash.** Its loss is counted live, but a rebuild from the log skips it because `portfolio_events` stores only the fill's own time. Only the 5-second gate snapshot keeps it. Closing it needs an applied-time column (a migration).
2. **An exit whose outcome is unknown blocks later exits.** The risk actor keeps holding its quantity back (fail closed) until the process restarts, because nothing tells it when the broker's order book shows the order. Clear it when reconciliation finds the order or proves it absent.
3. **Positions lagging behind the order book.** The exit check reads the broker's order book, then its positions, and assumes the broker updates positions no later than the book. A broker whose positions lag could let a second exit sell shares a partly filled exit already sold. Check each connected broker (`tantra-runtime` 0053), or subtract the account's own fills until positions catch up.
4. **Each refused order during the halt reads the broker twice** (order book and positions, 2 s limit each) inside the risk actor's loop. A strategy that keeps sending entries during a halt spends broker read limits and delays the mailbox. Skip the check when the account holds nothing in the instrument, or rate-limit it.
5. **The gate logs a refusal for an exit it then approves** (`check_order` first, `check_order_reducing` second): refusal counters and the audit observer see one refusal per approved exit. Probe without recording, or record only the final verdict.
6. **REST route, refused remainder** (`OrderLedger::closable`): a partly filled order whose remainder the venue refused counts only its filled part. If the venue fills the remainder anyway while a close is being checked, the close can sell too much. No live venue is wired to this route today.

**Verification**: a test for each item, `make prod`.
