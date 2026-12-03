# 0054 — Risk reference-data loader: verification owed

**Status**: open
**Filed**: 2026-12-03 — follow-up to closed gap 0039 (root gap 0013) · **Kind**: verification · **Severity**: medium

## What's stubbed or hardcoded

Gap 0039 landed (`7b3fe61`) without these checks:

- (a) No real run of the NSE price-band ingest followed by `tantra serve`.
- (b) `risk_reference_tests` case (d) only checks that a *configured* freeze limit survives; the "smaller loaded freeze wins" rule is not exercised (no instruments-catalog fixture).
- (c) F&O contracts with "No Band" get a 10% dynamic stand-in (`tantra-data` `DYNAMIC_BAND_PCT`), which is not NSE's real dynamic price range.
- (d) `ingest-price-bands` must run daily before market open; no scheduler exists (operational gap).

## Why

Fail-closed reference data is only protective if the data is really loaded and fresh; stale bands (> 4 days) refuse orders.

## How to close it

1. Manual (human), against live NSE:
   ```
   tantra-data ingest-price-bands --root <lakehouse> --prev-session <YYYY-MM-DD>
   tantra serve            # no --risk-config
   curl -s localhost:8000/health | jq .risk
   ```
   Expect `price_bands_loaded > 0` and strictness `fail_closed`.
2. Add an instruments-catalog fixture to `risk_reference_tests` so a smaller loaded freeze limit beating a larger configured one is asserted.
3. Find the real NSE source for F&O dynamic ranges; replace `DYNAMIC_BAND_PCT` in `tantra-data` (file the gap there if it needs a new feed).
4. Schedule `ingest-price-bands` daily pre-open (jobs registry / cron, gap 0032 IST cron) and alert when bands age past `max_reference_age`.
