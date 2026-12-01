# 0015 — Portfolio document metadata, cash ledger and manual order blotter

**Status**: In Progress — Phases A and B done (2026-12-01); Phase C (the `tantra-ui-web` consumer) open

## 0. Executive Summary & Objective

`tantra-ui-web` keeps its portfolios in a `localStorage` / opaque `/profile` blob
(`src/lib/portfolios-store.ts`), so MCP/ACP agents cannot see what the user holds
(`tantra-ui-web` gap 0090, root plan 0024 Phase 4). The runtime's
`/api/v2/portfolios` store is meant to be the single source of truth, but its
`PortfolioDocument` (accounts → positions, plus fills) has no home for what the web
UI records:

- a display name, the owning web workspace, a description, a portfolio type, a
  benchmark, the starting capital, a risk profile, the fractional-units flag and
  per-instrument target weights;
- deposits, withdrawals and dividends (gap 0043 item 1: no cash ledger);
- the manual order blotter (working / filled / cancelled orders).

This plan adds those three things to `PortfolioDocument`, persists them on both
backends, and exposes `name` / `workspace_id` in `GET /portfolios` so the web UI can
list a workspace's portfolios without fetching every document. The runtime stays a
store: valuation still runs over `accounts[].cash` and `accounts[].positions`, which
the client keeps consistent with its ledger.

## 1. Context & Gaps Covered

- Gap [0043](../gaps/0043-portfolio-store-and-chat-scoping-follow-ups.md) item 1
  (no `portfolio_cash_ledger` table): closed by this plan, now that the web UI is a producer.
- Consumer: `tantra-ui-web` gap 0090 (portfolio SSOT migration), root plan 0024 Phase 4.
- Not covered: time-series risk (Sharpe, volatility, VaR/CVaR, beta, correlations) on
  `/portfolios/{id}/risk`, filed as gap [0050](../gaps/0050-portfolio-time-series-risk-metrics.md).

## 2. Component Specifications & Phases

### Phase A — `tantra-runtime-persistence`

New types in `src/portfolios.rs`, every new `PortfolioDocument` field
`#[serde(default)]` so stored documents and the file backend read unchanged:

| Field | Type | Notes |
|---|---|---|
| `meta` | `PortfolioDocumentMeta` | `name: String`, `workspace_id`, `description`, `kind`, `benchmark`, `risk_profile_id: Option<String>`, `starting_capital: Option<Decimal>`, `fractional_units: bool`, `target_weights: Vec<TargetWeight { instrument: InstrumentId, weight_pct: Decimal }>` |
| `cash_ledger` | `Vec<CashLedgerEntry>` | `id: String`, `date: NaiveDate`, `kind: CashEntryKind` (`deposit` / `withdrawal` / `dividend`), `instrument: Option<InstrumentId>` (dividends), `amount: Decimal` (> 0), `note: Option<String>` |
| `orders` | `Vec<ManualOrderRecord>` | `id: String`, `instrument: InstrumentId`, `side: OrderSide`, `order_type: OrderType`, `quantity: Quantity`, `status: OrderStatus`, `created_on: NaiveDate`, `filled_on: Option<NaiveDate>`, `filled_price: Option<Price>` — `tantra_core` order enums, not local copies |

`check_counts` gains limits (`MAX_CASH_ENTRIES = 100_000`, `MAX_ORDERS = 10_000`,
target weights ≤ `MAX_POSITIONS_PER_ACCOUNT`, `name` ≤ 128 chars, ids ≤ 64 bytes,
cash amounts > 0). `PortfolioMeta` (the list summary) gains `name` and `workspace_id`.

SQL: migration `postgres/010` / `sqlite/009` `portfolio_document_extras` adds
`portfolios.meta TEXT NOT NULL DEFAULT '{}'` (JSON) and two JSON-per-row child tables,
`portfolio_cash_ledger` and `portfolio_orders` (`caller_id, portfolio_id, ordinal,
<json>`, cascade on delete), mirroring `portfolio_trades`. The file backend needs no
change beyond `PortfolioMeta`'s new fields.

### Phase B — `tantra-runtime-api` / `tantra-runtime-api-rest`

- `PortfolioMetaDto` gains `name: String` and `workspace_id: Option<String>`;
  `list_portfolios` maps them; regenerate `schema/openapi.v2.json`.
- Tests: document round-trip with all three extras on SQLite and the file store;
  limit rejections; a pre-existing document (no extras) still reads; the list carries
  `name` / `workspace_id`.

### Phase C — consumer (`tantra-ui-web` gap 0090)

`portfolios-store.ts` maps its `PortfolioMeta` onto the document: holdings →
one `"main"` account's delivery positions, `BUY`/`SELL` → `trades` (`FillReport`),
`DEPOSIT`/`WITHDRAWAL`/`DIVIDEND` → `cash_ledger`, orders → `orders`, the rest →
`meta`; account `cash` is the client-computed balance. One-time idempotent import of
existing `localStorage` portfolios.
