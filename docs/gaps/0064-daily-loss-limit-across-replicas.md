# 0064 — Daily-loss and order-to-trade limits are per replica

**Status**: open (2026-12-22) · **Severity**: medium (only with more than one replica)
**Origin**: plan 0018 §2.1 decision 9 and §5 (gap 0021; root plan 0027 step 4)
**Area**: `tantra-runtime-server` (`risk_persistence.rs`, `state.rs`), `tantra-runtime-persistence`, provider `tantra-risk`

Plan 0018 phase E makes an operator trading-state change (halt, reduce-only, resume) reach every replica through the `trading_state_events` table. The limit halts do not travel that way. Each replica keeps its own gate counters, so the daily realized loss and the order-to-trade ratio are counted per replica, and a limit halt on one replica is not seen by the others.

All replicas save the shared gate to one `risk_snapshots` row (`DEFAULT_GATE_ID`), so the last writer wins. A replica that restarts restores whichever replica saved last, which can lose another replica's day counters.

## Open items

1. **One loss counter for all replicas.** Sum realized losses across replicas, for example by adding each replica's day losses to a shared row in one transaction, or by keeping a snapshot row per replica and checking the sum. The limit then trips on the total.
2. **Limit halts reach every replica.** When a limit trips on one replica, the others halt within one polling interval. Phase E's event table could carry it with a cause, but the halt must stay a limit halt (lifted by a new IST day), not become an operator halt.
3. **One snapshot row per replica**, or a merge on save, so one replica's save does not overwrite another's counters.

4. **PostgreSQL commit order.** `trading_state_events` ids come from `BIGSERIAL`. An insert that takes id 10 but commits after id 11 is never read by a replica whose cursor already passed 11. The window is milliseconds; check it in the PostgreSQL run (gap 0060). Re-reading a short window of ids and skipping ones already applied would close it.
5. **Deferred remote intent is in memory only.** While a replica holds its own limit halt, another replica's change waits in `pending_remote_state` and applies when the halt lifts (plan 0018 E). A restart in between loses it.

## Not affected

One replica (the only deployment today) is not affected.
