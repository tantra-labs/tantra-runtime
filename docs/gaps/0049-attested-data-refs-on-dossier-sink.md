# 0049 — Agent-checked data refs are downgraded when a dossier is stored

**Status**: open (blocked on `tantra-agent` gap 0027)
**Area**: `tantra-runtime-api-rest` (`dossiers.rs` `check_receipt` / `store_dossier`, `dossier_sink.rs`); `tantra-agent-core` `DossierSinkPort` (medium)
**Split from**: gap `0045` item 2 (2026-11-30)

## What's missing

`publish_research_dossier` (tantra-agent-mcp) resolves a receipt's `data_ref_ids` against the MCP
server's ref store, then calls `DossierSinkPort::publish_dossier`. `RuntimeDossierSink` →
`store_dossier` → `check_receipt` (`dossiers.rs`) lists every data ref as
`data_ref:{id} (agent-process store, not visible to the runtime)` in `unverifiable`. So a
`verified` receipt is stored as `partial_unavailable`. `DossierSinkPort` has no way to carry
the refs the agent checked.

## Why it is blocked

1. Nothing in production creates refs yet, so this path is reached only in tests.
2. The agent's ref store is shared across sessions and callers and never expires. Attesting
   refs from it would let one caller vouch for another caller's ref.

Both are `tantra-agent` gap 0027. Attestation is safe only once refs are session-scoped.

## How to close it (after tantra-agent gap 0027)

1. Add `attested_data_refs: &[String]` to `DossierSinkPort::publish_dossier`. Update
   `RuntimeDossierSink` and the test sinks (`FakeSink`, `RecordingSink`).
2. Add an `attested` parameter to `store_dossier` and `check_receipt`, which are both `pub(crate)`.
   - Move an id from `unverifiable` to `checked` only if the receipt cites it in
     `data_ref_ids` and the publisher attested it.
   - `post_dossier` (REST) always passes an empty set. A REST body is client-supplied, so it can
     never self-attest.
   - Never read attestation from `ResearchDossier` / `VerificationReceipt` JSON.
3. Tests:
   - an MCP publish with attested refs (and no runs) stores `verified`;
   - attested ids not cited by the receipt are ignored;
   - `POST /research/dossiers` stays `partial_unavailable`;
   - receipts that cite runs stay partial until the receipt check compares the run owner (`RunManifest.owner`, closed gap 0018) to the dossier owner.
