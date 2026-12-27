//! Canonical `/api/v2` resource routes added by design 0006 R2a. They are mounted only under
//! `/api/v2`; the pre-R5 spellings no longer exist (404).

use axum::Router;
use std::sync::Arc;

use crate::route_table::{RouteEntry, RouteTable};
use crate::{
    AppState, RouteScope, derivatives_lab, market, options_chain, orders, screener, universes,
};

pub(crate) fn v2_only_routes() -> Router<Arc<AppState>> {
    v2_only_table().finish().0
}

/// Manifest of the canonical v2-only routes (`:param` spelling).
pub(crate) fn v2_only_manifest() -> Vec<RouteEntry> {
    v2_only_table().finish().1
}

fn v2_only_table() -> RouteTable {
    const READ: RouteScope = RouteScope::Required("read");
    const TRADE: RouteScope = RouteScope::Required("trade");
    const ADMIN: RouteScope = RouteScope::Required("admin");
    RouteTable::new()
        .get("/orders/events", orders::get_order_events, TRADE)
        .get("/orders/:id", orders::get_order_by_id, TRADE)
        .post("/orders/:id/cancel", orders::delete_order, TRADE)
        .get("/approvals", orders::get_approval_queue, ADMIN)
        .post(
            "/approvals/:id/approve",
            orders::post_approve_order_by_id,
            ADMIN,
        )
        .post(
            "/approvals/:id/reject",
            orders::post_reject_order_by_id,
            ADMIN,
        )
        .get("/screener/scans", screener::get_screener_scan, READ)
        .get("/instruments/:id/profile", market::get_symbol_profile, READ)
        .get("/calendar", market::get_market_calendar, READ)
        .get("/block-deals", market::get_block_deals, READ)
        .get("/options/chain", options_chain::get_options_chain, READ)
        // Dry-run preview: reads the stored portfolio and live marks, places no orders and
        // mutates nothing (documented as such in the OpenAPI summary), so READ is the scope.
        .post(
            "/portfolios/:id/rebalance",
            crate::portfolio::post_portfolio_rebalance,
            READ,
        )
        .get(
            "/options/oi-timeseries",
            derivatives_lab::get_options_oi_timeseries,
            READ,
        )
        .get(
            "/futures/buildup-cycle",
            derivatives_lab::get_futures_buildup_cycle,
            READ,
        )
        .get(
            "/futures/heatmap",
            derivatives_lab::get_futures_heatmap,
            READ,
        )
        .with_op_id("getFuturesHeatmap")
        .with_summary("Universe-wide futures buildup heatmap and sector aggregation")
        .with_tag("market")
        .with_response_schema::<tantra_runtime_api::derivatives_lab::FuturesHeatmapResponse>(
            "Universe-wide futures buildup heatmap inside the v2 envelope",
        )
        .get("/universes", universes::get_universes, READ)
        .get("/universes/:id", universes::get_universe_by_id, READ)
        .post("/trade-plan", crate::trade_plan::post_trade_plan, READ)
        .with_op_id("postTradePlan")
        .with_summary("Stateless trade-plan preview over recent daily bars; places no orders")
        .with_tag("research")
        .with_response_schema::<tantra_runtime_api::TradePlanPreviewResponse>(
            "Quantized, risk-sized trade plan and optional detected chart pattern",
        )
}
