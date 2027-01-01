# 0083 — Missing supervised Python `ResearchWorker` (`/api/v2/extensions`), dip-deployment rebalance/alert pipeline, broker vault routes, and `/portfolios/{id}/import`

**Status**: open (2027-01-01)  
**Plan**: root [`0038`](../../../docs/plans/0038-research-workbench-dynamic-ui-and-broker-bridge.md)

## What's stubbed or hardcoded

1. **Compiled-in-only strategy registry & no Python extension host**: `AppState::with_journals_dir` (`state.rs:1215`) binds strictly to `StrategyRegistry::builtin()` (6 compiled Rust structs). User Python scripts cannot register screeners, custom portfolio allocators, dip-deployment policies, or chart studies into `/api/v2`, nor is there a real execution backend for the web UI's `PythonEditorPanel`.
2. **Calendar-blind rebalance & backtests**: `EqualWeightLotSipRebalancer` (`equal_weight_lot_sip.rs:225-260`) and `POST /portfolios/{id}/rebalance` have no `CapitalDeploymentPolicy` (`DipTriggerSpec` drawdown tiers, RSI/DMA/VIX triggers, dry-powder reserve, Calendar-vs-Dip backtest attribution, or daily down-market `DipDeploymentProposal` alerts).
3. **No `/api/v2/brokers` credential vault or schema endpoints**: `tantra-runtime-server` has no endpoints to list `BrokerCredentialSchema` descriptors, write/test/delete encrypted credentials in `CredentialVault` (`exec 0023`), or dynamically instantiate `OpenAlgo` and risk-gated Python `CommunityBrokerPlugin` connectors without restarting `tantra serve`.
4. **No `/api/v2/portfolios/{id}/import/{preview,commit}` endpoints**: `tantra-runtime-server` treats existing broker holdings only as a startup mismatch check (`serve_config.rs:189-193`) and provides no API to import or sync holdings + dated FIFO tax lots from connected brokers, CDSL/NSDL CAS statements, or broker CSV/XLSX exports.

## Why

Runtime endpoints were built incrementally around paper trading and single-broker env-var readiness (`runtime 0053`) rather than an extensible research-to-execution workbench.

## How to close it

1. Implement a supervised, timeout- and memory-bounded `ResearchWorker` pool speaking Arrow IPC (`ffi 0020`) to discover/hot-reload `@tantra.extension` scripts and serve `GET /api/v2/extensions`, `POST /api/v2/extensions/{id}/run`, and operator-gated `POST /api/v2/workbench/eval` (routing all emitted `OrderBasketProposal`s through `tantra-ledger` fees + `SharedRiskEngine` + `ApprovalQueue` + `AuditSink`).
2. Wire `CapitalDeploymentPolicy` × `WeightingModel` (`ledger 0034`) into `/api/v2/backtests` (with Calendar-SIP baseline attribution), `POST /portfolios/{id}/rebalance`, and daily market-dip alert evaluation emitting staged `ActionProposalBlock`s.
3. Add write-only `Caller`-scoped `/api/v2/brokers`, `PUT|DELETE /api/v2/brokers/{broker}/credentials`, and `POST /api/v2/brokers/{broker}/test` backed by `CredentialVault` (`exec 0023`) + dynamic connector activation.
4. Add `POST /api/v2/portfolios/{id}/import/preview` and `POST /api/v2/portfolios/{id}/import/commit` supporting `broker_api`, `cas_statement`, and `broker_csv` (`data 0044`, `ledger 0034`), regenerate `openapi.v2.json` and all 5 clients, and verify with negative auth/secret-redaction/risk tests.
