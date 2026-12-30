# Plans Index — `tantra-runtime`

Per workspace rule `.agents/rules/gap-tracking.md`:
- Gaps are individual features (`docs/gaps/XXXX-*.md`).
- Plans are collections of gaps (`docs/plans/XXXX-*.md`).
- When implemented, plan documents are cleaned up from `docs/plans/` and recorded in this index.
- Numbering is per-repo, sequential, never reused.

## Active Plans

| # | Title | Target Scope | Status |
|---|---|---|---|
| [0020](0020-canonical-v2-rest-stream-and-typed-openapi-surface.md) | Canonical `/api/v2` REST, Mode-Aware `/stream`, Postback Webhooks, and 100% Typed OpenAPI 3.1 Surface (`C1`–`C12`) | `tantra-runtime-{api,engine,persistence,server}` | Proposed (2026-12-30; root plan `0037`) |

## Implemented Plans

Implemented, retired and superseded plans are not listed here. Their records (closing commits, follow-ups) live in git history: `git log -p -- docs/plans/README.md`. Numbers used so far, never reused: 0001, 0002, 0003, 0004, 0005, 0006, 0007, 0009, 0010, 0011, 0012, 0013, 0014, 0015, 0016, 0017, 0018, 0019.
