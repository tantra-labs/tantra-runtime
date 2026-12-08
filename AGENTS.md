# tantra-runtime

**L3 House (Rust, Tokio).** Actor pipeline, Strategy Tester/Enhancer, Axum REST/WS API (`tantra-runtime-api-rest`), persistence.

## Invariants
* Actors over bounded mpsc (Market/Strategy/Risk/Execution); backtest runs `MarketEvent -> SignalEvent -> OrderEvent -> FillEvent` with live parity and a stepped simulation clock.
* Enhancer: pre-filter, event sim, GA/Bayesian/walk-forward sweeps.
* Read `.agents/HANDOFF.md` before starting.

## Required skills & rules
* Skills: `simplify` and `code-review` (reviewing subagent, after non-trivial implementation), plus `run` (launch/verify the app).
* Rules (`.agents/rules/`, read when touching matching files): build-discipline (`--profile prod`, `make prod` before finishing), testing-and-verification (tests only in `tests/`), architecture-and-coupling, interface-first-and-modularity, coding-and-ddd, scalability-and-concurrency, security-and-secrets.
* Always `gap-tracking` / `handoff-hygiene` when touching `docs/{gaps,plans}` or `HANDOFF.md`; `subagent-discipline` when delegating.
* Verify: `make -C tantra-runtime check`, `make -C tantra-runtime prod`.
* Never run `make test` for the whole workspace (overloads the machine): one api-rest test binary at a time via `cargo test -p <crate> --test <bin> --profile prod`, never beside other builds.
