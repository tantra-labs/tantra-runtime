# 0023 — Three parallel route inventories (`ENDPOINTS`, `RouteTable`, hand-built OpenAPI) and stale capability manifest

**Status**: partially closed (2026-12-09)
**Filed**: 2026-11-23 — workspace design review (root plan 0021) · **Kind**: duplication · **Severity**: medium
**Plan**: [0012](../plans/0012-api-design-review-2026-11.md)

## What's stubbed or hardcoded

Done: `capability_manifest()` reports real crate names (`tantra-runtime-api` and `env!("CARGO_PKG_NAME")`).

Remaining:

- `crates/tantra-runtime-api/src/wire.rs` `pub static ENDPOINTS` is still a hand-kept list; `RouteTable` (api-rest) cannot feed it because `tantra-runtime-api` sits below api-rest, so the list must move or be generated (crate split batch).
- `openapi.rs` still registers paths by hand; schemas are not attached to `RouteTable` entries.
- `NOT_IMPLEMENTED_ENDPOINTS` is an always-empty const kept because the capability manifest wire field and `tests/capabilities.rs` read it.
- Client layers (`tantra-runtime-client` `ROUTES`, Python `_models.py`, TS `api-schema.d.ts`) are not generated from `schema/openapi.v2.json`; no cross-client `schema-drift` check.

## Why

Adding a route needs edits in three places, and any drift propagates to three clients. Error-envelope and idempotency-header handling exists three times.

## How to close it

1. Make `RouteTable` entries carry request/response schema registrations (`.get(path, handler, scope).returns::<T>()`); generate OpenAPI paths and `ENDPOINTS` from `RouteTable::entries()`; delete the static list and the empty const.
2. Fix manifest contents from `env!("CARGO_PKG_NAME")`.
3. Generate client operation stubs (ids, paths, request/response types) from `schema/openapi.v2.json` for the Rust and Python clients, as TS already does; keep only envelope/transport hand-written.
4. Add a CI `schema-drift` check across the three clients.

**Verification**: golden `schema/openapi.v2.json` stays byte-identical after the generation switch; `tests/openapi_conformance.rs`, `tests/capabilities.rs`, `tests/route_registry.rs` stay green; drift check fails on a deliberately unregistered route. Gates: `cargo fmt --check`, `cargo clippy --all-targets -- -D warnings`, `make check`, targeted tests above with `--profile prod`.

## Related

- Root gap 0022 (one canonical OpenAPI document and generated clients); partial overlap with root plan 0019 P3.1 (splitting `openapi.rs`) and design 0006 (consolidation, R3 clients landed; call-layer generation not covered).
- Provider repos for client codegen: `tantra-ffi` (Python), `tantra-ui-web` (TS).
