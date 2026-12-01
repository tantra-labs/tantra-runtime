# 0051 — No route to re-run the server check on a stored dossier

**Status**: open
**Area**: `tantra-runtime-api-rest` (`dossiers.rs`, `routes.rs`)
**Consumer**: `tantra-ui-web` gap 0088 (`ProvenanceReceiptDrawer` "Re-run verification")

## What's missing

`GET /research/dossiers/{id}` returns the `server_check` computed when the dossier was stored.
There is no `POST /research/dossiers/{id}/verify` to re-check its receipt (backtest run ids,
lakehouse commit, data refs) against current state, so the web drawer shows the stored verdict
and a disabled re-run button.

## Why

Plan 0014 Phase B only checks at publish time.

## How to close it

Add `POST /research/dossiers/{id}/verify` (caller-scoped, `WRITE` scope) that re-runs the same
receipt checks as `post_dossier`, stores the new `server_check`, emits `research_dossier_updated`,
and returns `ResearchDossierResponse`. Then enable the web button.
