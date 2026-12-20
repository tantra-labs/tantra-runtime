# 0038 — Screener scan has no top-N or pagination

**Status**: open

## What is left

Paging landed (commit cited in the README): `ScreenerQuery.limit` (1..=`MAX_SCREENER_ROWS`, default 500) and `cursor` (exclusive `SYMBOL.EXCHANGE` lower bound over the id-ordered universe); `ScreenerResponse` carries `truncated` and `next_cursor`. More than 500 matches is now a first page, not a 422. The 1000-id universe cap and the bar budget (`MAX_SCREENER_BARS`) are unchanged.

1. **Server-side universe selection**: clients still ship up to 1000 ids in a query string. Resolve a named universe (index/classification, e.g. `index:NIFTY50`) through the classifications reader (see gap [0044](0044-cashflow-backtest-follow-ups.md) item 2 and [0056](0056-parameterized-portfolio-backtest-and-rebalance-api.md)).
2. **No sort key**: rows stay in instrument-id order; a metric-ranked top-N is not offered.
3. **Consumer `tantra-ui-web`** (`src/lib/tantra-screener-client.ts`, `MAX_SCREENER_UNIVERSE = 500`): raise the cap, page via `next_cursor`, drop its citation of this gap.
