# 0070 — `OverlaySceneDto` & OpenAPI v2 parity for Pine-equivalent visual primitives (`bar_colors`, `bg_spans`, `fills`, plot styles, shapes, `tables`)

**Status**: open
**Filed**: 2026-12-24 · **Kind**: missing-feature / wire-parity · **Severity**: medium
**Needs**: `tantra-ui` gap `0017` (wire schema alignment)

## What's stubbed or hardcoded

- `OverlaySceneDto` in `tantra-runtime-api/src/strategy_loop.rs` mirrors the original 6-layer `tantra_ui_core::charts::scene::OverlayScene` (`signals`, `connectors`, `bands`, `levels`, `stops`, `indicators`, `hints`, `hedges`), so any `OverlayScene` produced by `tantra-library-mcp` (`/api/v2/studies/indicators/compute`, `/api/v2/studies/signal-study`) or `/api/v2/studies/strategy-loop/{evaluate,sweep}` cannot declare or validate per-bar candle color overrides (`bar_colors`), background tint spans (`bg_spans`), series-to-series fills (`fills`), indicator plot styles/colors/multi-pane IDs, custom marker shapes/labels, or HUD status tables.
- `tantra-runtime-server/schema/openapi.v2.json` does not describe these additive fields, so generated TypeScript (`tantra-ui-web/src/lib/api-schema.d.ts`) and Python clients cannot type-check them.

## Why

`schema/openapi.v2.json` is the single REST contract for all clients, and `OverlaySceneDto` is documented as field-for-field wire-identical to `tantra_ui_core::charts::scene::OverlayScene`. Keeping the additive fields strictly aligned, bounded, and validated at the REST boundary ensures Python strategies/library entries flow seamlessly to Web, TUI, and CLI without untyped passthrough blobs or payload-size DoS risk.

## How to close it

1. Mirror the additive `#[serde(default)]` optional fields from `tantra-ui` gap `0017` onto `OverlaySceneDto` and its child DTOs in `crates/tantra-runtime-api/src/strategy_loop.rs` (`BarColorOverrideDto`, `BackgroundSpanDto`, `SeriesFillDto`, optional `ChartSeries` style/color/`pane_id`, marker shape/location/text/color, `HudTableDto`), preserving `Decimal` string wire encoding (`serde-with-str`) and full backward compatibility with existing v2 payloads.
2. Add bounded payload caps (max bar color overrides, background spans, fills, table cells) and strict color-token / `#RRGGBB[AA]` validation at the API boundary (fail-closed `422` on malformed input; zero arbitrary CSS passthrough).
3. Update `crates/tantra-runtime-api/tests/strategy_loop_tests.rs` and `openapi_conformance` tests with round-trip, backward-compat, and negative validation cases.
4. Regenerate `crates/tantra-runtime-server/schema/openapi.v2.json` and downstream clients in the required order (plan `0027` rule 7: `openapi.v2.json` → `tantra-ui-web/src/lib/api-schema.d.ts` → Python client models → docs reference).

**Verification**: `cargo fmt --check`, `cargo clippy --workspace --all-targets --profile prod -- -D warnings`, targeted tests (`tantra-runtime-api` `strategy_loop_tests`, `tantra-runtime-server` `openapi_conformance`, `library_routes`, `strategy_loop`), `make prod`.

## Related

- Sibling: `tantra-ui` gap `0017`, `tantra-ui-web` gap `0095`, `tantra-strategies` plan `0008`.
