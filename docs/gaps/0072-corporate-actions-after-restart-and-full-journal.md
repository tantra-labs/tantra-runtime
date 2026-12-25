# 0072 — Future-dated corporate actions wait for a rollover after a restart; a full journal holds back allotments

**Status**: open (2026-12-25, found reviewing the allotment change of gap 0058, `359aac2`) · **Severity**: medium
**Area**: `crates/tantra-runtime-engine/src/actors/portfolio.rs`

## What's stubbed or hardcoded

- `apply_actions_to_lots` applies an action only once its `ex_date <= as_of`, and runs on a `RolloverJournal` or a new corporate-action list. `rebuild()` replays the `CorporateActions` event with `as_of` = the event's `applied_at` and the start-up path does not re-apply, so an action posted before its ex-date and reached during a restart stays unapplied until the next rollover (00:05 IST). Splits, bonuses, demergers and allotments all wait; a sell of allotted shares in that window is refused.
- `apply_actions_to_lots` returns `JournalFull` before any action when the journal is full, so an allotment, which posts no journal entry, is held back too.

## Why

Holdings must reflect every corporate action whose ex-date has passed, from the first moment the actor serves requests.

## How to close it

1. After a successful `rebuild()` (and at start-up), call `apply_actions_to_lots_now()` with the actor's current IST day, keeping replay of archived ids as is.
2. Check the journal capacity only before posting a dividend entry, not for actions that post nothing.
3. Tests: an action posted before its ex-date is applied after a restart on the ex-date without a rollover; an allotment applies with a full journal.
