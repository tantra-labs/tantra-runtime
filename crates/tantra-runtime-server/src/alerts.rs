//! Group-level alpha-alert rules, built-in preset packs, screen-edge evaluator,
//! and REST handlers (`/api/v2/alerts/*`, `tantra-runtime` plan 0007 Phases B–E).

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::response::Response;
use chrono::{DateTime, Duration, Utc};
use rust_decimal::Decimal;
use schemars::JsonSchema;
use serde::Deserialize;
use serde_json::{Value, json};
use tantra_core::InstrumentId;
use tantra_research::screener::{
    FilterOp, LogicalOp, MetricRef, PredicateValue, ScreenerFilterGroup, ScreenerFilterItem,
    ScreenerFilterPredicate,
};
use tantra_runtime_api::screener::{evaluate_group, validate_group};
use tantra_runtime_api::{
    AlertCondition, AlertDigestsResponse, AlertEventDto, AlertEventKind, AlertEventsResponse,
    AlertFrequency, AlertPresetsResponse, AlertRuleDto, AlertRulesResponse, AlphaAlertPresetDto,
    CreateAlertRuleRequest, DeliveryMode, DeliveryPolicy, DigestPreferencesDto, EdgeTrigger,
    ErrorCode, ErrorDetail, NotificationChannel, ScreenSource, SnoozeAlertRuleRequest,
    SubscribeAlertPackRequest, UniverseTarget, UpdateAlertRuleRequest,
};
use tantra_runtime_engine::runtime::market_feed::ports::StoreBarRequest;
use tantra_runtime_engine::runtime::market_feed::wire::{
    BarAggregation, BarSpecification, PriceType, UnixNanos,
};
use tantra_runtime_persistence::{
    AlertStore, AlertStoreError, StoredAlertEvent, StoredAlertRule, StoredDigestPrefs,
    UpdateAlertRulePatch,
};

use crate::caller::Caller;
use crate::market::{ApiQuery, error, failure, success, unprocessable};
use crate::{ApiJson, AppState};

fn pred(metric: &str, op: FilterOp, value: PredicateValue) -> ScreenerFilterItem {
    ScreenerFilterItem::Predicate(ScreenerFilterPredicate::new(
        MetricRef::new(metric),
        op,
        value,
    ))
}

fn and_group(items: Vec<ScreenerFilterItem>) -> ScreenerFilterGroup {
    ScreenerFilterGroup {
        operator: LogicalOp::And,
        items,
        classification: None,
    }
}

fn inline_screen(group: ScreenerFilterGroup, trigger: EdgeTrigger) -> AlertCondition {
    let filters = serde_json::to_value(group).unwrap_or(Value::Null);
    AlertCondition::ScreenEdge {
        screen: ScreenSource::Inline { filters },
        trigger,
    }
}

/// Built-in Alpha-Alert preset packs (`GET /api/v2/alerts/presets`).
#[must_use]
pub fn builtin_alert_presets() -> Vec<AlphaAlertPresetDto> {
    vec![
        AlphaAlertPresetDto {
            id: "daily_move_5pct".to_owned(),
            category: "price_extremes".to_owned(),
            name: "Daily Move >= 5%".to_owned(),
            description: "Close above prior/open threshold indicating strong intraday momentum."
                .to_owned(),
            default_frequency: AlertFrequency::M15,
            condition: inline_screen(
                and_group(vec![pred(
                    "close",
                    FilterOp::Gt,
                    PredicateValue::MetricRef(MetricRef::new("open")),
                )]),
                EdgeTrigger::Enter,
            ),
        },
        AlphaAlertPresetDto {
            id: "near_52w_high".to_owned(),
            category: "price_extremes".to_owned(),
            name: "Near 52-Week High".to_owned(),
            description: "Price breaking out above 200-day moving average near highs.".to_owned(),
            default_frequency: AlertFrequency::Daily,
            condition: inline_screen(
                and_group(vec![pred(
                    "close",
                    FilterOp::Gt,
                    PredicateValue::MetricRef(MetricRef::new("SMA200")),
                )]),
                EdgeTrigger::Enter,
            ),
        },
        AlphaAlertPresetDto {
            id: "golden_cross_50_200".to_owned(),
            category: "ma_crossover".to_owned(),
            name: "Golden Cross (50/200 SMA)".to_owned(),
            description: "50-day SMA crosses above 200-day SMA.".to_owned(),
            default_frequency: AlertFrequency::Daily,
            condition: inline_screen(
                and_group(vec![pred(
                    "SMA50",
                    FilterOp::CrossesAbove,
                    PredicateValue::MetricRef(MetricRef::new("SMA200")),
                )]),
                EdgeTrigger::Enter,
            ),
        },
        AlphaAlertPresetDto {
            id: "price_above_sma50".to_owned(),
            category: "ma_crossover".to_owned(),
            name: "Price Above SMA 50".to_owned(),
            description: "Close crosses or holds above 50-day simple moving average.".to_owned(),
            default_frequency: AlertFrequency::H1,
            condition: inline_screen(
                and_group(vec![pred(
                    "close",
                    FilterOp::Gt,
                    PredicateValue::MetricRef(MetricRef::new("SMA50")),
                )]),
                EdgeTrigger::Enter,
            ),
        },
        AlphaAlertPresetDto {
            id: "volume_shocker".to_owned(),
            category: "volume_delivery".to_owned(),
            name: "Volume Shocker".to_owned(),
            description: "Unusually high trading volume (> 1,000,000 shares).".to_owned(),
            default_frequency: AlertFrequency::M30,
            condition: inline_screen(
                and_group(vec![pred(
                    "volume",
                    FilterOp::Gt,
                    PredicateValue::Decimal(Decimal::from(1_000_000)),
                )]),
                EdgeTrigger::Enter,
            ),
        },
        AlphaAlertPresetDto {
            id: "above_pivot_r1".to_owned(),
            category: "pivot_breakout".to_owned(),
            name: "Above Pivot R1".to_owned(),
            description: "Close breaks above 20-day moving average pivot level with RSI > 55."
                .to_owned(),
            default_frequency: AlertFrequency::H1,
            condition: inline_screen(
                and_group(vec![
                    pred(
                        "close",
                        FilterOp::Gt,
                        PredicateValue::MetricRef(MetricRef::new("SMA20")),
                    ),
                    pred(
                        "RSI14",
                        FilterOp::Gt,
                        PredicateValue::Decimal(Decimal::from(55)),
                    ),
                ]),
                EdgeTrigger::Enter,
            ),
        },
        AlphaAlertPresetDto {
            id: "qvm_high_durability".to_owned(),
            category: "qvm_transition".to_owned(),
            name: "QVM High Durability Transition".to_owned(),
            description: "Triggers when an instrument transitions into high-durability QVM regime."
                .to_owned(),
            default_frequency: AlertFrequency::Daily,
            condition: AlertCondition::EventMatch {
                event_kinds: vec![AlertEventKind::QvmTransition],
                symbol_filter: None,
            },
        },
        AlphaAlertPresetDto {
            id: "upcoming_corporate_action".to_owned(),
            category: "corporate_action".to_owned(),
            name: "Upcoming Corporate Action".to_owned(),
            description: "Dividend, split, bonus, or rights issue corporate action announced."
                .to_owned(),
            default_frequency: AlertFrequency::Daily,
            condition: AlertCondition::EventMatch {
                event_kinds: vec![AlertEventKind::CorporateAction],
                symbol_filter: None,
            },
        },
        AlphaAlertPresetDto {
            id: "results_declared".to_owned(),
            category: "results".to_owned(),
            name: "Results Declared".to_owned(),
            description: "Quarterly or annual financial results declared for tracked instruments."
                .to_owned(),
            default_frequency: AlertFrequency::M30,
            condition: AlertCondition::EventMatch {
                event_kinds: vec![AlertEventKind::ResultsDeclared],
                symbol_filter: None,
            },
        },
    ]
}

fn require_alert_store(state: &AppState) -> Result<Arc<dyn AlertStore>, ErrorDetail> {
    state.alerts.clone().ok_or_else(|| {
        ErrorDetail::new(
            ErrorCode::ServiceUnavailable,
            "alert store is not configured",
        )
        .with_context(json!({ "reason": "no_alert_store" }))
    })
}

pub(crate) fn frequency_to_str(freq: AlertFrequency) -> &'static str {
    match freq {
        AlertFrequency::M15 => "m15",
        AlertFrequency::M30 => "m30",
        AlertFrequency::H1 => "h1",
        AlertFrequency::Daily => "daily",
    }
}

fn str_to_frequency(s: &str) -> Result<AlertFrequency, ErrorDetail> {
    match s {
        "m15" => Ok(AlertFrequency::M15),
        "m30" => Ok(AlertFrequency::M30),
        "h1" => Ok(AlertFrequency::H1),
        "daily" => Ok(AlertFrequency::Daily),
        other => Err(ErrorDetail::new(
            ErrorCode::InternalError,
            format!("corrupt alert frequency `{other}`"),
        )),
    }
}

pub(crate) fn delivery_mode_to_str(mode: DeliveryMode) -> &'static str {
    match mode {
        DeliveryMode::Live => "live",
        DeliveryMode::HourlyDigest => "hourly_digest",
        DeliveryMode::DailyDigest => "daily_digest",
        DeliveryMode::EodSummary => "eod_summary",
    }
}

fn str_to_delivery_mode(s: &str) -> Result<DeliveryMode, ErrorDetail> {
    match s {
        "live" => Ok(DeliveryMode::Live),
        "hourly_digest" => Ok(DeliveryMode::HourlyDigest),
        "daily_digest" => Ok(DeliveryMode::DailyDigest),
        "eod_summary" => Ok(DeliveryMode::EodSummary),
        other => Err(ErrorDetail::new(
            ErrorCode::InternalError,
            format!("corrupt delivery mode `{other}`"),
        )),
    }
}

fn store_err_to_detail(err: AlertStoreError) -> ErrorDetail {
    match err {
        AlertStoreError::NotFound(msg) => ErrorDetail::new(ErrorCode::NotFound, msg),
        AlertStoreError::InvalidInput(msg) => {
            ErrorDetail::new(ErrorCode::ValidationInvalidRequest, msg)
        }
        AlertStoreError::Database(e) => ErrorDetail::new(ErrorCode::InternalError, e.to_string()),
        AlertStoreError::Serde(e) => ErrorDetail::new(ErrorCode::InternalError, e.to_string()),
    }
}

pub(crate) fn stored_rule_to_dto(stored: StoredAlertRule) -> Result<AlertRuleDto, ErrorDetail> {
    let universes: Vec<UniverseTarget> = serde_json::from_str(&stored.universes_json)
        .map_err(|e| ErrorDetail::new(ErrorCode::InternalError, e.to_string()))?;
    let condition: AlertCondition = serde_json::from_str(&stored.condition_json)
        .map_err(|e| ErrorDetail::new(ErrorCode::InternalError, e.to_string()))?;
    let delivery: DeliveryPolicy = serde_json::from_str(&stored.delivery_json)
        .map_err(|e| ErrorDetail::new(ErrorCode::InternalError, e.to_string()))?;
    let frequency = str_to_frequency(&stored.frequency)?;
    Ok(AlertRuleDto {
        id: stored.id,
        owner: stored.owner,
        workspace_id: stored.workspace_id,
        name: stored.name,
        universes,
        condition,
        frequency,
        delivery,
        enabled: stored.enabled,
        snoozed_until: stored.snoozed_until,
        created_at: stored.created_at,
        updated_at: stored.updated_at,
    })
}

pub(crate) fn stored_event_to_dto(stored: StoredAlertEvent) -> Result<AlertEventDto, ErrorDetail> {
    let instrument = InstrumentId::parse_qualified(&stored.instrument).map_err(|e| {
        ErrorDetail::new(
            ErrorCode::InternalError,
            format!("invalid stored instrument `{}`: {e}", stored.instrument),
        )
    })?;
    Ok(AlertEventDto {
        id: stored.id,
        rule_id: stored.rule_id,
        owner: stored.owner,
        workspace_id: stored.workspace_id,
        instrument,
        matched_universes: stored.matched_universes,
        trigger_kind: stored.trigger_kind,
        summary: stored.summary,
        metrics: stored.metrics,
        observed_at: stored.observed_at,
        delivered_at: stored.delivered_at,
    })
}

fn stored_prefs_to_dto(stored: StoredDigestPrefs) -> Result<DigestPreferencesDto, ErrorDetail> {
    let mode = str_to_delivery_mode(&stored.mode)?;
    let channels: Vec<NotificationChannel> = serde_json::from_str(&stored.channels_json)
        .map_err(|e| ErrorDetail::new(ErrorCode::InternalError, e.to_string()))?;
    Ok(DigestPreferencesDto {
        mode,
        channels,
        quiet_start_ist: stored.quiet_start_ist,
        quiet_end_ist: stored.quiet_end_ist,
    })
}

fn default_digest_prefs() -> DigestPreferencesDto {
    DigestPreferencesDto {
        mode: DeliveryMode::Live,
        channels: vec![NotificationChannel::InAppWs],
        quiet_start_ist: None,
        quiet_end_ist: None,
    }
}

fn normalize_predicate_numbers(value: &mut Value) {
    match value {
        Value::Object(map) => {
            for k in ["value", "value_upper"] {
                if let Some(v) = map.get_mut(k) {
                    normalize_numeric_operand(v);
                }
            }
            for child_list_key in ["items", "predicates"] {
                if let Some(arr) = map.get_mut(child_list_key) {
                    normalize_predicate_numbers(arr);
                }
            }
        }
        Value::Array(items) => {
            for item in items {
                normalize_predicate_numbers(item);
            }
        }
        _ => {}
    }
}

fn normalize_numeric_operand(v: &mut Value) {
    match v {
        Value::Number(n) => {
            *v = Value::String(n.to_string());
        }
        Value::Array(items) => {
            for item in items {
                normalize_numeric_operand(item);
            }
        }
        _ => {}
    }
}

fn resolve_screen_group(screen: &ScreenSource) -> Result<ScreenerFilterGroup, ErrorDetail> {
    match screen {
        ScreenSource::Inline { filters } => {
            let mut raw = filters.clone();
            normalize_predicate_numbers(&mut raw);
            let group: ScreenerFilterGroup = serde_json::from_value(raw).map_err(|e| {
                ErrorDetail::new(
                    ErrorCode::ValidationInvalidRequest,
                    format!("invalid inline screen filters: {e}"),
                )
            })?;
            validate_group(&group).map_err(|e| {
                ErrorDetail::new(ErrorCode::ValidationInvalidRequest, e.to_string())
            })?;
            Ok(group)
        }
        ScreenSource::Preset { preset_id } => {
            let preset = builtin_alert_presets()
                .into_iter()
                .find(|p| p.id == *preset_id)
                .ok_or_else(|| {
                    ErrorDetail::new(
                        ErrorCode::NotFound,
                        format!("unknown alert preset `{preset_id}`"),
                    )
                })?;
            match preset.condition {
                AlertCondition::ScreenEdge {
                    screen: inner_screen,
                    ..
                } => resolve_screen_group(&inner_screen),
                AlertCondition::EventMatch { .. } => Err(ErrorDetail::new(
                    ErrorCode::ValidationInvalidRequest,
                    format!("preset `{preset_id}` is an event-match pack, not a screen"),
                )),
            }
        }
    }
}

fn validate_condition(condition: &AlertCondition) -> Result<(), ErrorDetail> {
    match condition {
        AlertCondition::ScreenEdge { screen, .. } => {
            let _ = resolve_screen_group(screen)?;
            Ok(())
        }
        AlertCondition::EventMatch { event_kinds, .. } => {
            if event_kinds.is_empty() {
                return Err(ErrorDetail::new(
                    ErrorCode::ValidationInvalidRequest,
                    "event_kinds must not be empty",
                ));
            }
            Ok(())
        }
    }
}

fn universe_label(target: &UniverseTarget) -> String {
    match target {
        UniverseTarget::Portfolio { id } => format!("portfolio:{id}"),
        UniverseTarget::Watchlist { id } => format!("watchlist:{id}"),
        UniverseTarget::Index { index_id } => format!("index:{index_id}"),
        UniverseTarget::Sector { sector } => format!("sector:{sector}"),
        UniverseTarget::Explicit { .. } => "explicit".to_owned(),
    }
}

async fn resolve_rule_universes(
    state: &AppState,
    owner: &str,
    universes: &[UniverseTarget],
    now: DateTime<Utc>,
) -> Vec<(InstrumentId, Vec<String>)> {
    let mut map: BTreeMap<String, (InstrumentId, Vec<String>)> = BTreeMap::new();
    // One key per listing whatever the source (watchlist `NSE:X-EQ`, holding `NSE:X`): plan 0033.
    let mut push_inst = |inst: InstrumentId, label: &str| {
        let inst = inst.canonical_listing();
        let key = inst.to_string();
        let entry = map.entry(key).or_insert_with(|| (inst, Vec::new()));
        if !entry.1.iter().any(|l| l == label) {
            entry.1.push(label.to_owned());
        }
    };

    for target in universes {
        let label = universe_label(target);
        match target {
            UniverseTarget::Explicit { instruments } => {
                for inst in instruments {
                    push_inst(inst.clone(), &label);
                }
            }
            UniverseTarget::Index { index_id } => {
                for member in state.universes.members(index_id, None) {
                    push_inst(member.instrument.clone(), &label);
                }
            }
            UniverseTarget::Sector { sector } => {
                for row in state.classifications.as_of(now.date_naive()) {
                    if row
                        .sector
                        .as_ref()
                        .is_some_and(|s| s.to_string().eq_ignore_ascii_case(sector))
                    {
                        push_inst(row.instrument.clone(), &label);
                    }
                }
            }
            UniverseTarget::Portfolio { id } => {
                if let Ok(doc) = crate::portfolio::stored_document_for(state, owner, id).await {
                    for acct in doc.accounts {
                        for pos in acct.positions {
                            push_inst(pos.position.instrument, &label);
                        }
                    }
                }
            }
            UniverseTarget::Watchlist { id } => {
                if let Some(profiles) = state.profiles.clone() {
                    let owner_owned = owner.to_owned();
                    let wl_id = id.clone();
                    if let Ok(Ok(profile)) =
                        tokio::task::spawn_blocking(move || profiles.get(&owner_owned)).await
                    {
                        let found = profile
                            .watchlists
                            .get(&wl_id)
                            .or_else(|| profile.watchlists.values().find(|w| w.name == wl_id));
                        if let Some(wl) = found {
                            for sym in &wl.instrument_ids {
                                if let Ok(inst) = InstrumentId::parse_qualified(sym) {
                                    push_inst(inst, &label);
                                }
                            }
                        }
                    }
                }
            }
        }
    }

    map.into_values().collect()
}

/// Evaluates all enabled, non-snoozed alert rules for `owner` at `now`, updating diff state,
/// recording fired events, and dispatching to live broadcast or digest queue.
pub async fn evaluate_owner_alerts(
    state: &AppState,
    owner: &str,
    now: DateTime<Utc>,
) -> Result<Vec<AlertEventDto>, ErrorDetail> {
    let store = require_alert_store(state)?;
    let rules = store
        .list_rules(owner, None, Some(true))
        .await
        .map_err(store_err_to_detail)?;

    let daily_spec = BarSpecification::new(1, BarAggregation::Day, PriceType::Last);
    let mut fired_events = Vec::new();

    for stored_rule in rules {
        if stored_rule.snoozed_until.is_some_and(|until| until > now) {
            continue;
        }
        let rule = stored_rule_to_dto(stored_rule)?;
        let AlertCondition::ScreenEdge { screen, trigger } = &rule.condition else {
            // EventMatch rules are evaluated by event producers; skip in bar-screen sweep.
            continue;
        };

        let group = resolve_screen_group(screen)?;
        let resolved_instruments = resolve_rule_universes(state, owner, &rule.universes, now).await;

        let mut by_key: BTreeMap<String, (InstrumentId, Vec<String>)> = BTreeMap::new();
        let mut current_matched: BTreeSet<String> = BTreeSet::new();
        let mut latest_closes: BTreeMap<String, Decimal> = BTreeMap::new();

        for (inst, matched_universes) in resolved_instruments {
            let key = inst.to_string();
            by_key.insert(key.clone(), (inst.clone(), matched_universes));

            let req =
                StoreBarRequest::new(inst, daily_spec, None, Some(UnixNanos::from_datetime(now)))
                    .map_err(|e| ErrorDetail::new(ErrorCode::InternalError, e.to_string()))?;
            let bars = state
                .bars
                .read_bars(&req)
                .await
                .map_err(|e| ErrorDetail::new(ErrorCode::InternalError, e.to_string()))?;
            if let Some(last) = bars.last() {
                latest_closes.insert(key.clone(), last.close.as_decimal());
            }
            if evaluate_group(&group, &bars)
                .map_err(|e| ErrorDetail::new(ErrorCode::ValidationInvalidRequest, e.to_string()))?
            {
                current_matched.insert(key);
            }
        }

        let prev_matched: BTreeSet<String> = store
            .load_rule_state(&rule.id)
            .await
            .map_err(store_err_to_detail)?
            .into_iter()
            .collect();

        let mut triggers: Vec<(String, &'static str)> = Vec::new();
        match trigger {
            EdgeTrigger::Enter => {
                for key in current_matched.difference(&prev_matched) {
                    triggers.push((key.clone(), "enter"));
                }
            }
            EdgeTrigger::Exit => {
                for key in prev_matched.difference(&current_matched) {
                    triggers.push((key.clone(), "exit"));
                }
            }
            EdgeTrigger::Both => {
                for key in current_matched.difference(&prev_matched) {
                    triggers.push((key.clone(), "enter"));
                }
                for key in prev_matched.difference(&current_matched) {
                    triggers.push((key.clone(), "exit"));
                }
            }
            EdgeTrigger::Level => {
                for key in &current_matched {
                    triggers.push((key.clone(), "level"));
                }
            }
        }

        let next_state: Vec<String> = current_matched.into_iter().collect();
        store
            .save_rule_state(&rule.id, &next_state, now)
            .await
            .map_err(store_err_to_detail)?;

        if triggers.is_empty() {
            continue;
        }

        let recent_events = if rule.delivery.cooldown_secs > 0 {
            store
                .list_events(owner, Some(&rule.id), None, 100)
                .await
                .map_err(store_err_to_detail)?
        } else {
            Vec::new()
        };

        for (key, kind) in triggers {
            if rule.delivery.cooldown_secs > 0 {
                let cooldown = rule.delivery.cooldown_secs as i64;
                let in_cooldown = recent_events.iter().any(|ev| {
                    ev.instrument == key && (now - ev.observed_at).num_seconds() < cooldown
                });
                if in_cooldown {
                    continue;
                }
            }

            let (inst, matched_universes) = match by_key.get(&key) {
                Some(pair) => pair.clone(),
                None => {
                    let Ok(parsed) = InstrumentId::parse_qualified(&key) else {
                        continue;
                    };
                    (parsed, Vec::new())
                }
            };

            let mut metrics = BTreeMap::new();
            if let Some(close) = latest_closes.get(&key) {
                metrics.insert("close".to_owned(), *close);
            }

            let event_id = format!("aev_{}", uuid::Uuid::new_v4().simple());
            let is_live = rule.delivery.mode == DeliveryMode::Live;
            let delivered_at = is_live.then_some(now);
            let summary = format!("{} ({}) triggered `{}` on {}", rule.name, kind, key, key);

            let stored_ev = StoredAlertEvent {
                id: event_id.clone(),
                rule_id: rule.id.clone(),
                owner: owner.to_owned(),
                workspace_id: rule.workspace_id.clone(),
                instrument: key.clone(),
                matched_universes: matched_universes.clone(),
                trigger_kind: kind.to_owned(),
                summary: summary.clone(),
                metrics: metrics.clone(),
                observed_at: now,
                delivered_at,
            };

            store
                .record_event(&stored_ev)
                .await
                .map_err(store_err_to_detail)?;

            let dto = AlertEventDto {
                id: event_id,
                rule_id: rule.id.clone(),
                owner: owner.to_owned(),
                workspace_id: rule.workspace_id.clone(),
                instrument: inst,
                matched_universes,
                trigger_kind: kind.to_owned(),
                summary,
                metrics,
                observed_at: now,
                delivered_at,
            };

            if is_live {
                let _ = state.alert_events.send(dto.clone());
            } else {
                let digest_id = format!("dig_{}", uuid::Uuid::new_v4().simple());
                store
                    .enqueue_digest(
                        &digest_id,
                        owner,
                        &dto.id,
                        delivery_mode_to_str(rule.delivery.mode),
                        now,
                    )
                    .await
                    .map_err(store_err_to_detail)?;
            }

            fired_events.push(dto);
        }
    }

    Ok(fired_events)
}

/// Query parameters for `GET /api/v2/alerts/rules`.
#[derive(Debug, Default, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ListAlertRulesQuery {
    /// Optional workspace filter.
    #[serde(default)]
    pub workspace_id: Option<String>,
    /// Optional enabled filter.
    #[serde(default)]
    pub enabled: Option<bool>,
}

/// Query parameters for `GET /api/v2/alerts/events`.
#[derive(Debug, Default, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ListAlertEventsQuery {
    /// Optional rule ID filter.
    #[serde(default)]
    pub rule_id: Option<String>,
    /// Optional workspace filter.
    #[serde(default)]
    pub workspace_id: Option<String>,
    /// Maximum number of events to return.
    #[serde(default)]
    pub limit: Option<u32>,
}

fn detail_response(detail: ErrorDetail) -> Response {
    match detail.code {
        ErrorCode::NotFound => failure(StatusCode::NOT_FOUND, detail),
        ErrorCode::ValidationInvalidRequest => unprocessable(detail),
        _ => error(detail),
    }
}

/// `POST /api/v2/alerts/rules` — create a caller-scoped group alert rule.
pub(crate) async fn create_alert_rule(
    State(state): State<Arc<AppState>>,
    Caller(owner): Caller,
    ApiJson(req): ApiJson<CreateAlertRuleRequest>,
) -> Response {
    let store = match require_alert_store(&state) {
        Ok(s) => s,
        Err(d) => return detail_response(d),
    };
    if req.name.trim().is_empty() {
        return unprocessable(ErrorDetail::new(
            ErrorCode::ValidationInvalidRequest,
            "rule name must not be empty",
        ));
    }
    if req.universes.is_empty() {
        return unprocessable(ErrorDetail::new(
            ErrorCode::ValidationInvalidRequest,
            "universes must not be empty",
        ));
    }
    if let Err(detail) = validate_condition(&req.condition) {
        return detail_response(detail);
    }

    let now = state.clock.now();
    let id = format!("ar_{}", uuid::Uuid::new_v4().simple());
    let stored = StoredAlertRule {
        id,
        owner,
        workspace_id: req.workspace_id,
        name: req.name,
        universes_json: match serde_json::to_string(&req.universes) {
            Ok(s) => s,
            Err(e) => return error(ErrorDetail::new(ErrorCode::InternalError, e.to_string())),
        },
        condition_json: match serde_json::to_string(&req.condition) {
            Ok(s) => s,
            Err(e) => return error(ErrorDetail::new(ErrorCode::InternalError, e.to_string())),
        },
        frequency: frequency_to_str(req.frequency).to_owned(),
        delivery_json: match serde_json::to_string(&req.delivery) {
            Ok(s) => s,
            Err(e) => return error(ErrorDetail::new(ErrorCode::InternalError, e.to_string())),
        },
        enabled: req.enabled,
        snoozed_until: None,
        created_at: now,
        updated_at: now,
    };

    let created = match store.create_rule(&stored).await {
        Ok(r) => r,
        Err(e) => return detail_response(store_err_to_detail(e)),
    };
    match stored_rule_to_dto(created) {
        Ok(dto) => {
            let mut resp = success(dto);
            *resp.status_mut() = StatusCode::CREATED;
            resp
        }
        Err(d) => detail_response(d),
    }
}

/// `GET /api/v2/alerts/rules` — list caller-scoped group alert rules.
pub(crate) async fn list_alert_rules(
    State(state): State<Arc<AppState>>,
    Caller(owner): Caller,
    ApiQuery(q): ApiQuery<ListAlertRulesQuery>,
) -> Response {
    let store = match require_alert_store(&state) {
        Ok(s) => s,
        Err(d) => return detail_response(d),
    };
    let rows = match store
        .list_rules(&owner, q.workspace_id.as_deref(), q.enabled)
        .await
    {
        Ok(r) => r,
        Err(e) => return detail_response(store_err_to_detail(e)),
    };
    let mut rules = Vec::with_capacity(rows.len());
    for row in rows {
        match stored_rule_to_dto(row) {
            Ok(dto) => rules.push(dto),
            Err(d) => return detail_response(d),
        }
    }
    success(AlertRulesResponse { rules })
}

/// `PATCH /api/v2/alerts/rules/:id` — partially update a caller-scoped alert rule.
pub(crate) async fn update_alert_rule(
    State(state): State<Arc<AppState>>,
    Caller(owner): Caller,
    Path(id): Path<String>,
    ApiJson(req): ApiJson<UpdateAlertRuleRequest>,
) -> Response {
    let store = match require_alert_store(&state) {
        Ok(s) => s,
        Err(d) => return detail_response(d),
    };
    if let Some(ref cond) = req.condition
        && let Err(detail) = validate_condition(cond)
    {
        return detail_response(detail);
    }

    let universes_json = match req.universes {
        Some(ref u) => match serde_json::to_string(u) {
            Ok(s) => Some(s),
            Err(e) => return error(ErrorDetail::new(ErrorCode::InternalError, e.to_string())),
        },
        None => None,
    };
    let condition_json = match req.condition {
        Some(ref c) => match serde_json::to_string(c) {
            Ok(s) => Some(s),
            Err(e) => return error(ErrorDetail::new(ErrorCode::InternalError, e.to_string())),
        },
        None => None,
    };
    let delivery_json = match req.delivery {
        Some(ref d) => match serde_json::to_string(d) {
            Ok(s) => Some(s),
            Err(e) => return error(ErrorDetail::new(ErrorCode::InternalError, e.to_string())),
        },
        None => None,
    };

    let patch = UpdateAlertRulePatch {
        name: req.name,
        workspace_id: req.workspace_id.map(Some),
        universes_json,
        condition_json,
        frequency: req.frequency.map(|f| frequency_to_str(f).to_owned()),
        delivery_json,
        enabled: req.enabled,
        snoozed_until: req.snoozed_until.map(Some),
        updated_at: state.clock.now(),
    };

    match store.update_rule(&owner, &id, &patch).await {
        Ok(Some(updated)) => match stored_rule_to_dto(updated) {
            Ok(dto) => success(dto),
            Err(d) => detail_response(d),
        },
        Ok(None) => failure(
            StatusCode::NOT_FOUND,
            ErrorDetail::new(ErrorCode::NotFound, format!("alert rule `{id}` not found")),
        ),
        Err(e) => detail_response(store_err_to_detail(e)),
    }
}

/// `DELETE /api/v2/alerts/rules/:id` — delete a caller-scoped alert rule.
pub(crate) async fn delete_alert_rule(
    State(state): State<Arc<AppState>>,
    Caller(owner): Caller,
    Path(id): Path<String>,
) -> Response {
    let store = match require_alert_store(&state) {
        Ok(s) => s,
        Err(d) => return detail_response(d),
    };
    match store.delete_rule(&owner, &id).await {
        Ok(true) => {
            success(tantra_runtime_api::order_flow::AlertRuleDeletedResponse { deleted: true, id })
        }
        Ok(false) => failure(
            StatusCode::NOT_FOUND,
            ErrorDetail::new(ErrorCode::NotFound, format!("alert rule `{id}` not found")),
        ),
        Err(e) => detail_response(store_err_to_detail(e)),
    }
}

/// `POST /api/v2/alerts/rules/:id/snooze` — snooze an alert rule until `until` or for `minutes`.
pub(crate) async fn snooze_alert_rule(
    State(state): State<Arc<AppState>>,
    Caller(owner): Caller,
    Path(id): Path<String>,
    ApiJson(req): ApiJson<SnoozeAlertRuleRequest>,
) -> Response {
    let store = match require_alert_store(&state) {
        Ok(s) => s,
        Err(d) => return detail_response(d),
    };
    let now = state.clock.now();
    let until = match (req.until, req.minutes) {
        (Some(ts), _) => Some(ts),
        (None, Some(mins)) => Some(now + Duration::minutes(i64::from(mins))),
        (None, None) => None,
    };
    match store.snooze_rule(&owner, &id, until, now).await {
        Ok(Some(updated)) => match stored_rule_to_dto(updated) {
            Ok(dto) => success(dto),
            Err(d) => detail_response(d),
        },
        Ok(None) => failure(
            StatusCode::NOT_FOUND,
            ErrorDetail::new(ErrorCode::NotFound, format!("alert rule `{id}` not found")),
        ),
        Err(e) => detail_response(store_err_to_detail(e)),
    }
}

/// `GET /api/v2/alerts/presets` — list built-in alpha-alert preset packs.
pub(crate) async fn list_alert_presets() -> Response {
    success(AlertPresetsResponse {
        presets: builtin_alert_presets(),
    })
}

/// `POST /api/v2/alerts/presets/subscribe` — subscribe to a built-in alpha-alert pack.
pub(crate) async fn subscribe_alert_pack(
    State(state): State<Arc<AppState>>,
    Caller(owner): Caller,
    ApiJson(req): ApiJson<SubscribeAlertPackRequest>,
) -> Response {
    let store = match require_alert_store(&state) {
        Ok(s) => s,
        Err(d) => return detail_response(d),
    };
    if req.universes.is_empty() {
        return unprocessable(ErrorDetail::new(
            ErrorCode::ValidationInvalidRequest,
            "universes must not be empty",
        ));
    }
    let Some(preset) = builtin_alert_presets()
        .into_iter()
        .find(|p| p.id == req.pack_id)
    else {
        return failure(
            StatusCode::NOT_FOUND,
            ErrorDetail::new(
                ErrorCode::NotFound,
                format!("alert preset pack `{}` not found", req.pack_id),
            ),
        );
    };

    let delivery = req.delivery.unwrap_or(DeliveryPolicy {
        mode: DeliveryMode::Live,
        channels: vec![NotificationChannel::InAppWs],
        cooldown_secs: 0,
    });
    let now = state.clock.now();
    let stored = StoredAlertRule {
        id: format!("ar_{}", uuid::Uuid::new_v4().simple()),
        owner,
        workspace_id: req.workspace_id,
        name: preset.name,
        universes_json: match serde_json::to_string(&req.universes) {
            Ok(s) => s,
            Err(e) => return error(ErrorDetail::new(ErrorCode::InternalError, e.to_string())),
        },
        condition_json: match serde_json::to_string(&preset.condition) {
            Ok(s) => s,
            Err(e) => return error(ErrorDetail::new(ErrorCode::InternalError, e.to_string())),
        },
        frequency: frequency_to_str(preset.default_frequency).to_owned(),
        delivery_json: match serde_json::to_string(&delivery) {
            Ok(s) => s,
            Err(e) => return error(ErrorDetail::new(ErrorCode::InternalError, e.to_string())),
        },
        enabled: true,
        snoozed_until: None,
        created_at: now,
        updated_at: now,
    };

    match store.create_rule(&stored).await {
        Ok(created) => match stored_rule_to_dto(created) {
            Ok(dto) => {
                let mut resp = success(dto);
                *resp.status_mut() = StatusCode::CREATED;
                resp
            }
            Err(d) => detail_response(d),
        },
        Err(e) => detail_response(store_err_to_detail(e)),
    }
}

/// `GET /api/v2/alerts/events` — list caller-scoped fired alert events.
pub(crate) async fn list_alert_events(
    State(state): State<Arc<AppState>>,
    Caller(owner): Caller,
    ApiQuery(q): ApiQuery<ListAlertEventsQuery>,
) -> Response {
    let store = match require_alert_store(&state) {
        Ok(s) => s,
        Err(d) => return detail_response(d),
    };
    let rows = match store
        .list_events(
            &owner,
            q.rule_id.as_deref(),
            q.workspace_id.as_deref(),
            q.limit.unwrap_or(0),
        )
        .await
    {
        Ok(r) => r,
        Err(e) => return detail_response(store_err_to_detail(e)),
    };
    let mut events = Vec::with_capacity(rows.len());
    for row in rows {
        match stored_event_to_dto(row) {
            Ok(dto) => events.push(dto),
            Err(d) => return detail_response(d),
        }
    }
    success(AlertEventsResponse { events })
}

/// `GET /api/v2/alerts/digests` — fetch caller's digest preferences and pending digest items.
pub(crate) async fn list_alert_digests(
    State(state): State<Arc<AppState>>,
    Caller(owner): Caller,
) -> Response {
    let store = match require_alert_store(&state) {
        Ok(s) => s,
        Err(d) => return detail_response(d),
    };
    let preferences = match store.get_digest_prefs(&owner).await {
        Ok(Some(stored)) => match stored_prefs_to_dto(stored) {
            Ok(dto) => dto,
            Err(d) => return detail_response(d),
        },
        Ok(None) => default_digest_prefs(),
        Err(e) => return detail_response(store_err_to_detail(e)),
    };
    let pending_rows = match store.list_pending_digests(&owner).await {
        Ok(r) => r,
        Err(e) => return detail_response(store_err_to_detail(e)),
    };
    let mut pending = Vec::with_capacity(pending_rows.len());
    for row in pending_rows {
        match stored_event_to_dto(row.event) {
            Ok(dto) => pending.push(dto),
            Err(d) => return detail_response(d),
        }
    }
    success(AlertDigestsResponse {
        preferences,
        pending,
    })
}

/// `POST /api/v2/alerts/digests/preferences` — update caller's digest notification preferences.
pub(crate) async fn update_digest_preferences(
    State(state): State<Arc<AppState>>,
    Caller(owner): Caller,
    ApiJson(req): ApiJson<DigestPreferencesDto>,
) -> Response {
    let store = match require_alert_store(&state) {
        Ok(s) => s,
        Err(d) => return detail_response(d),
    };
    let stored = StoredDigestPrefs {
        owner: owner.clone(),
        mode: delivery_mode_to_str(req.mode).to_owned(),
        channels_json: match serde_json::to_string(&req.channels) {
            Ok(s) => s,
            Err(e) => return error(ErrorDetail::new(ErrorCode::InternalError, e.to_string())),
        },
        quiet_start_ist: req.quiet_start_ist.clone(),
        quiet_end_ist: req.quiet_end_ist.clone(),
        updated_at: state.clock.now(),
    };
    if let Err(e) = store.save_digest_prefs(&owner, &stored).await {
        return detail_response(store_err_to_detail(e));
    }
    success(req)
}

/// `POST /api/v2/alerts/evaluate` — evaluate all enabled, non-snoozed rules for the caller.
pub(crate) async fn post_evaluate_alerts(
    State(state): State<Arc<AppState>>,
    Caller(owner): Caller,
) -> Response {
    let now = state.clock.now();
    match evaluate_owner_alerts(&state, &owner, now).await {
        Ok(events) => success(AlertEventsResponse { events }),
        Err(d) => detail_response(d),
    }
}
