# 0055 — No live order gateway for Python `LiveContext` hosts

**Status**: open
**Filed**: 2026-12-03 — provider side of `tantra-strategies` gap 0009 (root gap 0013) · **Kind**: missing feature · **Severity**: medium

## What's stubbed or hardcoded

`tantra-strategies` `LiveContext` (`c81cdba`) accepts optional gateway protocols for `cancel`, `open_orders`, `positions`, `drain_events`/`poll_events`, but nothing in `tantra-runtime` or `tantra-ffi` implements them. The wheel bridges therefore refuse to start unless `advisory=True`.

## Why

Python strategies cannot manage live orders (cancel, resync after restart, receive late fills) without a gateway backed by the shared OMS / risk-gated executor.

## How to close it

1. Expose cancel / open-orders / positions / order-event drain over the REST API (or an `tantra-ffi` binding) backed by the shared engine and OMS, caller-scoped.
2. Implement the `tantra-strategies` gateway protocols against it (cite `tantra-strategies/docs/gaps/0009-live-context-parity.md`).
3. Once host-driven fills flow, drop `advisory` from the bridges.
