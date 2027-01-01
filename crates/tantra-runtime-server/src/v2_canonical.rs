//! Canonical `/api/v2` resource routes added by design 0006 R2a. They are mounted only under
//! `/api/v2`; the pre-R5 spellings no longer exist (404).

use axum::Router;
use std::sync::Arc;

use crate::route_table::{RouteEntry, RouteTable};
use crate::{
    AppState, RouteScope, alerts, derivatives_lab, market, options_chain, orders, screener,
    universes,
};

pub(crate) fn v2_only_routes() -> Router<Arc<AppState>> {
    v2_only_table().finish().0
}

/// Manifest of the canonical v2-only routes (`:param` spelling).
pub(crate) fn v2_only_manifest() -> Vec<RouteEntry> {
    v2_only_table().finish().1
}

fn v2_only_table() -> RouteTable {
    const AUTHED: RouteScope = RouteScope::Authenticated;
    const READ: RouteScope = RouteScope::Required("read");
    const TRADE: RouteScope = RouteScope::Required("trade");
    const ADMIN: RouteScope = RouteScope::Required("admin");
    RouteTable::new()
        .get("/orders/events", orders::get_order_events, TRADE)
        .with_enveloped_response::<tantra_runtime_api::order_flow::OrderEventsPageDto>(
            "Order row changes after the cursor",
        )
        .get("/orders/:id", orders::get_order_by_id, TRADE)
        .with_enveloped_response::<tantra_runtime_api::order_flow::OrderDto>("The ledger row")
        .patch("/orders/:id", orders::patch_order, TRADE)
        .with_request_schema::<tantra_runtime_api::order_flow::OrderModifyRequest>()
        .with_enveloped_response::<tantra_runtime_api::order_flow::OrderDto>(
            "The amended ledger row",
        )
        .post("/orders/cancel-all", orders::post_cancel_all, TRADE)
        .without_request_body()
        .with_enveloped_response::<tantra_runtime_api::order_flow::OrdersCancelAllResponse>(
            "Orders cancelled",
        )
        .post("/orders/:id/cancel", orders::delete_order, TRADE)
        .without_request_body()
        .with_enveloped_response::<tantra_runtime_api::order_flow::OrderCancelResponse>(
            "Cancel acknowledged",
        )
        .get("/approvals", orders::get_approval_queue, ADMIN)
        .with_enveloped_response::<tantra_runtime_api::order_flow::ApprovalQueueResponse>(
            "Pending approval-queue items",
        )
        .post(
            "/approvals/:id/approve",
            orders::post_approve_order_by_id,
            ADMIN,
        )
        .without_request_body()
        .with_enveloped_response::<tantra_runtime_api::order_flow::OrderDto>(
            "The order placed on approval",
        )
        .post(
            "/approvals/:id/reject",
            orders::post_reject_order_by_id,
            ADMIN,
        )
        .without_request_body()
        .with_enveloped_response::<tantra_runtime_api::order_flow::ApprovalRejectResponse>(
            "Order rejected",
        )
        .get("/screener/scans", screener::get_screener_scan, READ)
        .get("/instruments/:id/profile", market::get_symbol_profile, READ)
        .with_enveloped_response::<market::SymbolProfileDto>("Company profile")
        .get("/calendar", market::get_market_calendar, READ)
        .with_enveloped_response::<market::MarketCalendarResponse>("Calendar events")
        .get("/block-deals", market::get_block_deals, READ)
        .with_enveloped_response::<market::BlockDealsResponse>("Matching block and bulk deals")
        .get("/options/chain", options_chain::get_options_chain, READ)
        // Dry-run preview: reads the stored portfolio and live marks, places no orders and
        // mutates nothing (documented as such in the OpenAPI summary), so READ is the scope.
        .post(
            "/portfolios/:id/rebalance",
            crate::portfolio::post_portfolio_rebalance,
            READ,
        )
        // Pure fee pricing of delivery-equity legs; no portfolio access, no I/O.
        .post("/fees/estimate", crate::fees::post_fee_estimate, READ)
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
        .with_enveloped_response::<tantra_runtime_api::derivatives_lab::FuturesHeatmapResponse>(
            "Universe-wide futures buildup heatmap inside the v2 envelope",
        )
        .get("/universes", universes::get_universes, READ)
        .get("/universes/:id", universes::get_universe_by_id, READ)
        .post("/trade-plan", crate::trade_plan::post_trade_plan, READ)
        .with_op_id("postTradePlan")
        .with_summary("Stateless trade-plan preview over recent daily bars; places no orders")
        .with_tag("research")
        .with_enveloped_response::<tantra_runtime_api::TradePlanPreviewResponse>(
            "Quantized, risk-sized trade plan and optional detected chart pattern",
        )
        .post("/alerts/rules", alerts::create_alert_rule, AUTHED)
        .with_op_id("createAlertRule")
        .with_summary("Create a caller-scoped group alpha-alert rule")
        .with_tag("alerts")
        .with_request_schema::<tantra_runtime_api::CreateAlertRuleRequest>()
        .with_enveloped_response_status::<tantra_runtime_api::AlertRuleDto>(
            "201",
            "Created group alpha-alert rule",
        )
        .get("/alerts/rules", alerts::list_alert_rules, AUTHED)
        .with_op_id("listAlertRules")
        .with_summary("List caller-scoped group alpha-alert rules")
        .with_tag("alerts")
        .with_enveloped_response::<tantra_runtime_api::AlertRulesResponse>(
            "Caller-scoped group alpha-alert rules",
        )
        .patch("/alerts/rules/:id", alerts::update_alert_rule, AUTHED)
        .with_op_id("updateAlertRule")
        .with_summary("Partially update a caller-scoped group alpha-alert rule")
        .with_tag("alerts")
        .with_request_schema::<tantra_runtime_api::UpdateAlertRuleRequest>()
        .with_enveloped_response::<tantra_runtime_api::AlertRuleDto>(
            "Updated group alpha-alert rule",
        )
        .delete("/alerts/rules/:id", alerts::delete_alert_rule, AUTHED)
        .with_enveloped_response::<tantra_runtime_api::order_flow::AlertRuleDeletedResponse>(
            "Rule deleted",
        )
        .with_op_id("deleteAlertRule")
        .with_summary("Delete a caller-scoped group alpha-alert rule")
        .with_tag("alerts")
        .post(
            "/alerts/rules/:id/snooze",
            alerts::snooze_alert_rule,
            AUTHED,
        )
        .with_op_id("snoozeAlertRule")
        .with_summary("Snooze a caller-scoped group alpha-alert rule")
        .with_tag("alerts")
        .with_request_schema::<tantra_runtime_api::SnoozeAlertRuleRequest>()
        .with_enveloped_response::<tantra_runtime_api::AlertRuleDto>(
            "Snoozed group alpha-alert rule",
        )
        .get("/alerts/presets", alerts::list_alert_presets, READ)
        .with_op_id("listAlertPresets")
        .with_summary("List built-in alpha-alert preset packs")
        .with_tag("alerts")
        .with_enveloped_response::<tantra_runtime_api::AlertPresetsResponse>(
            "Built-in alpha-alert preset packs",
        )
        .post(
            "/alerts/presets/subscribe",
            alerts::subscribe_alert_pack,
            AUTHED,
        )
        .with_op_id("subscribeAlertPack")
        .with_summary("Subscribe to a built-in alpha-alert preset pack")
        .with_tag("alerts")
        .with_request_schema::<tantra_runtime_api::SubscribeAlertPackRequest>()
        .with_enveloped_response_status::<tantra_runtime_api::AlertRuleDto>(
            "201",
            "Created alert rule from preset pack",
        )
        .get("/alerts/events", alerts::list_alert_events, AUTHED)
        .with_op_id("listAlertEvents")
        .with_summary("List caller-scoped fired group alert events")
        .with_tag("alerts")
        .with_enveloped_response::<tantra_runtime_api::AlertEventsResponse>(
            "Caller-scoped fired group alert events",
        )
        .get("/alerts/digests", alerts::list_alert_digests, AUTHED)
        .with_op_id("listAlertDigests")
        .with_summary("List caller digest preferences and pending digest alert events")
        .with_tag("alerts")
        .with_enveloped_response::<tantra_runtime_api::AlertDigestsResponse>(
            "Digest preferences and pending alert events",
        )
        .post(
            "/alerts/digests/preferences",
            alerts::update_digest_preferences,
            AUTHED,
        )
        .with_op_id("updateDigestPreferences")
        .with_summary("Update caller notification digest preferences")
        .with_tag("alerts")
        .with_request_schema::<tantra_runtime_api::DigestPreferencesDto>()
        .with_enveloped_response::<tantra_runtime_api::DigestPreferencesDto>(
            "Updated digest preferences",
        )
        .post("/alerts/evaluate", alerts::post_evaluate_alerts, AUTHED)
        .without_request_body()
        .with_op_id("evaluateAlerts")
        .with_summary("Evaluate enabled, non-snoozed group alert rules for the caller")
        .with_tag("alerts")
        .with_enveloped_response::<tantra_runtime_api::AlertEventsResponse>(
            "Newly fired group alert events",
        )
}
