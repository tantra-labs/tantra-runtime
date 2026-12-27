# 0054 — Risk reference-data loader: verification owed

**Status**: open
**Filed**: 2026-12-03 — follow-up to closed gap 0039 (root gap 0013) · **Kind**: verification · **Severity**: medium

## What's stubbed or hardcoded

Gap 0039 landed (`7b3fe61`) without these checks:

- (a) No real run of the NSE price-band ingest followed by `tantra serve`.
- ~~(b) `risk_reference_tests` case (d) only checks that a *configured* freeze limit survives; the "smaller loaded freeze wins" rule is not exercised (no instruments-catalog fixture).~~ — **Done (2026-12-27)**: `risk_reference_tests::a_loaded_freeze_limit_never_raises_a_smaller_configured_one` now writes an `instruments/2026-01-05.parquet` fixture and asserts both that a larger loaded freeze (500) does not raise a smaller configured one (10) and that a smaller loaded freeze (500) tightens a larger configured one (1000).
- (c) F&O contracts with "No Band" get a 10% dynamic stand-in (`tantra-data` `DYNAMIC_BAND_PCT`), which is not NSE's real dynamic price range.
- (d) `ingest-price-bands` must run daily before market open; no scheduler exists (operational gap).

## Why

Fail-closed reference data is only protective if the data is really loaded and fresh; stale bands (> 4 days) refuse orders.

## How to close it

Manual checklist for the human (nothing here is run by agents: it needs live NSE access and a
real lakehouse):

- [ ] (a) Against live NSE:
  ```
  tantra-data ingest-price-bands --root <lakehouse> --prev-session <YYYY-MM-DD>
  tantra serve            # no --risk-config
  curl -s localhost:8000/health | jq .risk
  ```
  Expect `price_bands_loaded > 0` and strictness `fail_closed`.
- [ ] (a2) Spot-check three symbols' loaded band against the NSE circuit-limit page (equity 5/10/20%,
  one "No Band" F&O contract) and record the source + date here.
- [ ] (c) Find NSE's real dynamic price range source for F&O contracts; replace `DYNAMIC_BAND_PCT`
  in `tantra-data` (file the gap there if it needs a new feed).
- [ ] (d) Schedule `ingest-price-bands` daily pre-open (jobs registry / cron, gap 0032 IST cron) and
  alert when bands age past `max_reference_age`.
- [x] (b) Instruments-catalog fixture in `risk_reference_tests` asserting that a smaller loaded freeze limit beats a larger configured one (done 2026-12-27).
