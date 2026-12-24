# 0067 — On-demand bars download runs yfinance in a subprocess

**Status**: open (2026-12-24)
- **Owner:** `tantra-runtime` (`tantra-runtime-server`: `market.rs`, `state.rs`); provider `tantra-data` plan 0013
- **Consumer:** `tantra-ui-web` (`StrategyBuilderPanel.tsx`, `strategy-loop-client.ts`)

## What's stubbed or hardcoded
- `POST /api/v2/bars/download` spawns a Python subprocess running an inline yfinance script (args via argv), with a 120 s timeout, a 64 MiB stdout cap and 2 concurrent runs process-wide (429 beyond that).
- Yahoo returns float64 prices; they are rounded to 2 dp (paisa) after decimal parsing. Malformed rows are dropped and counted in the response message.
- Yahoo's rolling window limits intraday history (about 60 days for 5m/15m); requests are clamped.
- Downloaded bars live in an in-memory overlay (`DownloadedBars`), bounded to 64 series and 100,000 bars per series (oldest series evicted), merged over the lakehouse reader by `OverlayBarReader`; they are also written to the lakehouse when one is configured.
- The Yahoo ticker mapping (`yahoo_ticker_for_instrument`) is hardcoded.

## Why
`tantra-data` has no intraday provider yet, and the UI needs 5m/15m bars for strategy-loop studies now.

## How to close it
- Land the `tantra-data` plan 0013 phase 3 provider; replace the subprocess with a port (`MarketDataIngestPort`).
- Delete the overlay once the lakehouse reader sees newly written data without a restart.

## Endpoint contract (kept)
- **Endpoint:** `POST /api/v2/bars/download` (authenticated, `RESEARCH` scope, 4 KiB body cap).
- **Request:** `{"instrument_id": "RELIANCE.NSE", "timeframe": "15m", "start_date": "2025-12-24", "end_date": "2026-12-24"}`
- **Response:** `{"api_version": "v2", "data": {"status": "downloaded", "bars_ingested": 1840, "message": "..."}}`
- Errors: 422 invalid input, 404 no bars upstream, 429 too many downloads, 503 downloader failed, timed out or oversized.
