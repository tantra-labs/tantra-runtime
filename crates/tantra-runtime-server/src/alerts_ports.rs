//! In-process MCP & chat port implementations for `ScreenerPort`, `UniversePort`,
//! `AlertRulePort`, and `WatchlistPort` (`tantra-agent` Plan 0013) over [`AppState`].

use std::collections::BTreeMap;
use std::sync::{Arc, OnceLock, Weak};

use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
use tantra_agent_core::screener_ports::{
    AlertDigestPrefs, AlertEvent, AlertPresetInfo, AlertRule, AlertRuleCondition, AlertRulePort,
    AlertRuleSpec, AlertRuleUpdate, InstrumentClassification, QvmScore, ResearchPortError,
    ScreenCatalogEntry, ScreenerPort, UniversePort, UniverseResolveResult, Watchlist,
    WatchlistPort,
};
use tantra_core::types::InstrumentId;
use tantra_research::{
    MetricDefinition, MetricKeySpec, ScreenerFilterGroup, ScreenerRow, ScreenerScanRequest,
    ScreenerScanResponse,
};
use tantra_runtime_api::screener::{
    evaluate_group, group_metric_keys, latest_metrics, validate_group,
};
use tantra_runtime_api::{
    AlertCondition, AlertEventKind, AlertFrequency, DeliveryMode, DeliveryPolicy, EdgeTrigger,
    NotificationChannel, ScreenSource, UniverseTarget,
};
use tantra_runtime_engine::portfolio::profile_store::DEFAULT_USER_ID;
use tantra_runtime_engine::runtime::market_feed::ports::StoreBarRequest;
use tantra_runtime_engine::runtime::market_feed::wire::{
    BarAggregation, BarSpecification, PriceType,
};
use tantra_runtime_persistence::{
    AlertStoreError, StoredAlertRule, StoredDigestPrefs, UpdateAlertRulePatch,
};

use crate::AppState;
use crate::alerts::{
    builtin_alert_presets, delivery_mode_to_str, frequency_to_str, stored_event_to_dto,
    stored_rule_to_dto,
};

const GAP_REF: &str = "tantra-runtime/docs/plans/0007-group-screener-alerts.md";

fn bound_state(
    cell: &OnceLock<Weak<AppState>>,
    cap: &'static str,
) -> Result<Arc<AppState>, ResearchPortError> {
    cell.get()
        .and_then(Weak::upgrade)
        .ok_or_else(|| ResearchPortError::unavailable(cap, GAP_REF))
}

fn resolve_caller(caller_id: Option<&str>) -> String {
    caller_id
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or(DEFAULT_USER_ID)
        .to_owned()
}

fn parse_universes(raw: &[String]) -> Vec<UniverseTarget> {
    raw.iter()
        .filter_map(|s| {
            let trimmed = s.trim();
            if trimmed.is_empty() {
                return None;
            }
            if let Some(id) = trimmed.strip_prefix("portfolio:") {
                Some(UniverseTarget::Portfolio { id: id.to_owned() })
            } else if let Some(id) = trimmed.strip_prefix("watchlist:") {
                Some(UniverseTarget::Watchlist { id: id.to_owned() })
            } else if let Some(sector) = trimmed.strip_prefix("sector:") {
                Some(UniverseTarget::Sector {
                    sector: sector.to_owned(),
                })
            } else if let Some(index_id) = trimmed.strip_prefix("index:") {
                Some(UniverseTarget::Index {
                    index_id: index_id.to_owned(),
                })
            } else if let Ok(inst) = InstrumentId::parse_qualified(trimmed) {
                Some(UniverseTarget::Explicit {
                    instruments: vec![inst],
                })
            } else {
                Some(UniverseTarget::Index {
                    index_id: trimmed.to_owned(),
                })
            }
        })
        .collect()
}

fn parse_frequency(raw: &str) -> AlertFrequency {
    match raw.trim().to_ascii_lowercase().as_str() {
        "m15" | "15m" => AlertFrequency::M15,
        "m30" | "30m" => AlertFrequency::M30,
        "h1" | "1h" | "hourly" => AlertFrequency::H1,
        _ => AlertFrequency::Daily,
    }
}

fn parse_delivery_mode(raw: &str) -> DeliveryMode {
    match raw.trim().to_ascii_lowercase().as_str() {
        "hourly" | "hourly_digest" => DeliveryMode::HourlyDigest,
        "daily" | "daily_digest" => DeliveryMode::DailyDigest,
        "eod" | "daily_eod" | "eod_summary" => DeliveryMode::EodSummary,
        _ => DeliveryMode::Live,
    }
}

fn parse_channels(raw: &[String]) -> Vec<NotificationChannel> {
    raw.iter()
        .map(|ch| {
            let trimmed = ch.trim();
            if let Some(url) = trimmed.strip_prefix("webhook:") {
                NotificationChannel::Webhook {
                    url: url.to_owned(),
                }
            } else if let Some(address) = trimmed.strip_prefix("email:") {
                NotificationChannel::Email {
                    address: address.to_owned(),
                }
            } else {
                NotificationChannel::InAppWs
            }
        })
        .collect()
}

fn map_store_err(e: AlertStoreError) -> ResearchPortError {
    match e {
        AlertStoreError::NotFound(msg) => ResearchPortError::NotFound(msg),
        AlertStoreError::InvalidInput(msg) => ResearchPortError::InvalidArgument(msg),
        AlertStoreError::Database(err) => ResearchPortError::Internal(err.to_string()),
        AlertStoreError::Serde(err) => ResearchPortError::Internal(err.to_string()),
    }
}

fn dto_to_agent_rule(dto: tantra_runtime_api::AlertRuleDto) -> AlertRule {
    let universes = dto
        .universes
        .iter()
        .map(|u| match u {
            UniverseTarget::Portfolio { id } => format!("portfolio:{id}"),
            UniverseTarget::Watchlist { id } => format!("watchlist:{id}"),
            UniverseTarget::Index { index_id } => format!("index:{index_id}"),
            UniverseTarget::Sector { sector } => format!("sector:{sector}"),
            UniverseTarget::Explicit { instruments } => instruments
                .iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>()
                .join(","),
        })
        .collect();
    let condition = match dto.condition {
        AlertCondition::ScreenEdge { screen, .. } => match screen {
            ScreenSource::Preset { preset_id } => AlertRuleCondition::ScreenEdge {
                preset_id: Some(preset_id),
                group: None,
            },
            ScreenSource::Inline { filters } => AlertRuleCondition::ScreenEdge {
                preset_id: None,
                group: serde_json::from_value(filters).ok(),
            },
        },
        AlertCondition::EventMatch {
            event_kinds,
            symbol_filter,
        } => AlertRuleCondition::EventMatch {
            event_kind: event_kinds
                .first()
                .map(|k| format!("{k:?}").to_ascii_lowercase())
                .unwrap_or_else(|| "event".to_owned()),
            filter: serde_json::json!({ "symbol_filter": symbol_filter }),
        },
    };
    let delivery = dto
        .delivery
        .channels
        .into_iter()
        .map(|c| match c {
            NotificationChannel::InAppWs => "in_app".to_owned(),
            NotificationChannel::Webhook { url } => format!("webhook:{url}"),
            NotificationChannel::Email { address } => format!("email:{address}"),
        })
        .collect();
    AlertRule {
        rule_id: dto.id,
        caller_id: Some(dto.owner),
        spec: AlertRuleSpec {
            name: dto.name,
            universes,
            condition,
            frequency: frequency_to_str(dto.frequency).to_owned(),
            delivery,
            cooldown_secs: Some(dto.delivery.cooldown_secs),
            workspace_id: dto.workspace_id,
        },
        enabled: dto.enabled,
        snoozed_until: dto.snoozed_until,
    }
}

/// In-process [`ScreenerPort`] over [`AppState::bars`].
pub(crate) struct RuntimeScreenerPort {
    state: Arc<OnceLock<Weak<AppState>>>,
}

impl RuntimeScreenerPort {
    pub(crate) fn new(state: Arc<OnceLock<Weak<AppState>>>) -> Self {
        Self { state }
    }
}

#[async_trait::async_trait]
impl ScreenerPort for RuntimeScreenerPort {
    async fn catalog(
        &self,
        category: Option<&str>,
        query: Option<&str>,
    ) -> Result<Vec<ScreenCatalogEntry>, ResearchPortError> {
        let mut entries = Vec::new();
        for preset in builtin_alert_presets() {
            let AlertCondition::ScreenEdge {
                screen: ScreenSource::Inline { filters },
                ..
            } = preset.condition
            else {
                continue;
            };
            let Ok(group) = serde_json::from_value::<ScreenerFilterGroup>(filters) else {
                continue;
            };
            if let Some(cat) = category
                && !preset.category.eq_ignore_ascii_case(cat)
            {
                continue;
            }
            if let Some(q) = query {
                let needle = q.to_ascii_lowercase();
                if !preset.id.to_ascii_lowercase().contains(&needle)
                    && !preset.name.to_ascii_lowercase().contains(&needle)
                    && !preset.description.to_ascii_lowercase().contains(&needle)
                {
                    continue;
                }
            }
            entries.push(ScreenCatalogEntry {
                id: preset.id,
                category: preset.category,
                title: preset.name,
                description: preset.description,
                group,
            });
        }
        Ok(entries)
    }

    async fn metric_search(
        &self,
        query: &str,
        limit: usize,
    ) -> Result<Vec<MetricDefinition>, ResearchPortError> {
        let catalog = vec![
            ("open", "Bar open price", Some("INR")),
            ("high", "Bar high price", Some("INR")),
            ("low", "Bar low price", Some("INR")),
            ("close", "Bar close price", Some("INR")),
            ("volume", "Bar traded volume", Some("shares")),
            (
                "SMA20",
                "20-period Simple Moving Average of close",
                Some("INR"),
            ),
            (
                "SMA50",
                "50-period Simple Moving Average of close",
                Some("INR"),
            ),
            (
                "SMA200",
                "200-period Simple Moving Average of close",
                Some("INR"),
            ),
            ("RSI14", "14-period Relative Strength Index", None),
        ];
        let needle = query.trim().to_ascii_lowercase();
        let cap = if limit == 0 { 25 } else { limit };
        let mut out = Vec::new();
        for (key, desc, unit) in catalog {
            if needle.is_empty()
                || key.to_ascii_lowercase().contains(&needle)
                || desc.to_ascii_lowercase().contains(&needle)
            {
                out.push(MetricDefinition {
                    key: MetricKeySpec::new(key),
                    description: desc.to_owned(),
                    unit: unit.map(ToOwned::to_owned),
                });
                if out.len() >= cap {
                    break;
                }
            }
        }
        Ok(out)
    }

    async fn scan(
        &self,
        request: ScreenerScanRequest,
    ) -> Result<ScreenerScanResponse, ResearchPortError> {
        let state = bound_state(&self.state, "screener_scan")?;
        validate_group(&request.filters)
            .map_err(|e| ResearchPortError::InvalidArgument(e.to_string()))?;
        let metric_keys = group_metric_keys(&request.filters)
            .map_err(|e| ResearchPortError::InvalidArgument(e.to_string()))?;

        let instruments: Vec<InstrumentId> = match request.universe {
            Some(ids) if !ids.is_empty() => ids,
            _ => {
                let mut ids = Vec::new();
                for summary in state.universes.universes(None) {
                    for m in state.universes.members(&summary.index_id, None) {
                        ids.push(m.instrument.clone());
                    }
                }
                ids.sort_by_key(ToString::to_string);
                ids.dedup();
                ids
            }
        };

        let daily_spec = BarSpecification::new(1, BarAggregation::Day, PriceType::Last);
        let mut rows = Vec::new();
        for inst in instruments {
            let bar_req = StoreBarRequest::new(inst.clone(), daily_spec, None, None)
                .map_err(|e| ResearchPortError::Internal(e.to_string()))?;
            let bars = state
                .bars
                .read_bars(&bar_req)
                .await
                .map_err(|e| ResearchPortError::Internal(e.to_string()))?;
            if evaluate_group(&request.filters, &bars)
                .map_err(|e| ResearchPortError::InvalidArgument(e.to_string()))?
            {
                let latest = latest_metrics(&metric_keys, &bars)
                    .map_err(|e| ResearchPortError::Internal(e.to_string()))?;
                let mut metrics: BTreeMap<String, Decimal> = BTreeMap::new();
                for (k, v) in latest {
                    if let Some(d) = v {
                        metrics.insert(k, d);
                    }
                }
                rows.push(ScreenerRow {
                    instrument: inst,
                    metrics,
                });
            }
        }

        let total_matched = u32::try_from(rows.len()).unwrap_or(u32::MAX);
        if let Some(sort) = request.sort {
            let key = sort.metric.key().to_owned();
            rows.sort_by(|a, b| {
                let av = a.metrics.get(&key);
                let bv = b.metrics.get(&key);
                let ord = av.cmp(&bv);
                if sort.descending { ord.reverse() } else { ord }
            });
        }
        if let Some(limit) = request.limit {
            rows.truncate(limit as usize);
        }

        Ok(ScreenerScanResponse {
            rows,
            total_matched,
        })
    }
}

/// In-process [`UniversePort`] over [`AppState::universes`] and [`AppState::classifications`].
pub(crate) struct RuntimeUniversePort {
    state: Arc<OnceLock<Weak<AppState>>>,
}

impl RuntimeUniversePort {
    pub(crate) fn new(state: Arc<OnceLock<Weak<AppState>>>) -> Self {
        Self { state }
    }
}

#[async_trait::async_trait]
impl UniversePort for RuntimeUniversePort {
    async fn resolve_universe(
        &self,
        name: &str,
        as_of: Option<DateTime<Utc>>,
    ) -> Result<UniverseResolveResult, ResearchPortError> {
        let state = bound_state(&self.state, "universe_resolve")?;
        let date = as_of.map(|dt| dt.date_naive());
        let members = state.universes.members(name, date);
        let total = members.len();
        let instruments = members.into_iter().map(|m| m.instrument.clone()).collect();
        Ok(UniverseResolveResult {
            name: name.to_owned(),
            as_of,
            instruments,
            total,
        })
    }

    async fn classification_lookup(
        &self,
        instruments: &[InstrumentId],
    ) -> Result<Vec<InstrumentClassification>, ResearchPortError> {
        let state = bound_state(&self.state, "classification_lookup")?;
        let today = state.clock.now().date_naive();
        let mut out = Vec::with_capacity(instruments.len());
        for inst in instruments {
            let cls = state.classifications.lookup(inst, today);
            out.push(InstrumentClassification {
                instrument_id: inst.clone(),
                sector: cls.and_then(|c| c.sector.clone()),
                industry: cls.and_then(|c| c.industry.clone()),
                market_cap: cls.and_then(|c| c.market_cap_bucket),
                indices: Vec::new(),
            });
        }
        Ok(out)
    }

    async fn qvm_scores(
        &self,
        _instruments: &[InstrumentId],
        _as_of: Option<DateTime<Utc>>,
    ) -> Result<Vec<QvmScore>, ResearchPortError> {
        Err(ResearchPortError::unavailable("qvm_scores", GAP_REF))
    }
}

/// In-process [`AlertRulePort`] over [`AppState::alerts`].
pub(crate) struct RuntimeAlertRulePort {
    state: Arc<OnceLock<Weak<AppState>>>,
}

impl RuntimeAlertRulePort {
    pub(crate) fn new(state: Arc<OnceLock<Weak<AppState>>>) -> Self {
        Self { state }
    }
}

#[async_trait::async_trait]
impl AlertRulePort for RuntimeAlertRulePort {
    async fn list_presets(
        &self,
        category: Option<&str>,
    ) -> Result<Vec<AlertPresetInfo>, ResearchPortError> {
        let presets = builtin_alert_presets()
            .into_iter()
            .filter(|p| {
                category
                    .map(|c| p.category.eq_ignore_ascii_case(c))
                    .unwrap_or(true)
            })
            .map(|p| AlertPresetInfo {
                id: p.id,
                category: p.category,
                title: p.name,
                description: p.description,
            })
            .collect();
        Ok(presets)
    }

    async fn subscribe_preset(
        &self,
        caller_id: Option<&str>,
        preset_id: &str,
        universes: &[String],
        delivery_mode: &str,
        channels: &[String],
        workspace_id: Option<&str>,
    ) -> Result<AlertRule, ResearchPortError> {
        let state = bound_state(&self.state, "alert_subscribe")?;
        let store = state
            .alerts
            .clone()
            .ok_or_else(|| ResearchPortError::unavailable("alerts", GAP_REF))?;
        let preset = builtin_alert_presets()
            .into_iter()
            .find(|p| p.id == preset_id)
            .ok_or_else(|| {
                ResearchPortError::NotFound(format!("preset `{preset_id}` not found"))
            })?;

        let parsed_universes = parse_universes(universes);
        if parsed_universes.is_empty() {
            return Err(ResearchPortError::InvalidArgument(
                "universes must not be empty".to_owned(),
            ));
        }

        let delivery = DeliveryPolicy {
            mode: parse_delivery_mode(delivery_mode),
            channels: parse_channels(channels),
            cooldown_secs: 0,
        };
        let now = state.clock.now();
        let stored = StoredAlertRule {
            id: format!("ar_{}", uuid::Uuid::new_v4().simple()),
            owner: resolve_caller(caller_id),
            workspace_id: workspace_id.map(ToOwned::to_owned),
            name: preset.name,
            universes_json: serde_json::to_string(&parsed_universes)
                .map_err(|e| ResearchPortError::Internal(e.to_string()))?,
            condition_json: serde_json::to_string(&preset.condition)
                .map_err(|e| ResearchPortError::Internal(e.to_string()))?,
            frequency: frequency_to_str(preset.default_frequency).to_owned(),
            delivery_json: serde_json::to_string(&delivery)
                .map_err(|e| ResearchPortError::Internal(e.to_string()))?,
            enabled: true,
            snoozed_until: None,
            created_at: now,
            updated_at: now,
        };
        let created = store.create_rule(&stored).await.map_err(map_store_err)?;
        let dto =
            stored_rule_to_dto(created).map_err(|e| ResearchPortError::Internal(e.message))?;
        Ok(dto_to_agent_rule(dto))
    }

    async fn create_rule(
        &self,
        caller_id: Option<&str>,
        spec: AlertRuleSpec,
    ) -> Result<AlertRule, ResearchPortError> {
        let state = bound_state(&self.state, "alert_create")?;
        let store = state
            .alerts
            .clone()
            .ok_or_else(|| ResearchPortError::unavailable("alerts", GAP_REF))?;

        let parsed_universes = parse_universes(&spec.universes);
        if parsed_universes.is_empty() {
            return Err(ResearchPortError::InvalidArgument(
                "universes must not be empty".to_owned(),
            ));
        }

        let condition = match spec.condition {
            AlertRuleCondition::ScreenEdge { preset_id, group } => {
                if let Some(pid) = preset_id {
                    AlertCondition::ScreenEdge {
                        screen: ScreenSource::Preset { preset_id: pid },
                        trigger: EdgeTrigger::Enter,
                    }
                } else if let Some(g) = group {
                    AlertCondition::ScreenEdge {
                        screen: ScreenSource::Inline {
                            filters: serde_json::to_value(g)
                                .map_err(|e| ResearchPortError::Internal(e.to_string()))?,
                        },
                        trigger: EdgeTrigger::Enter,
                    }
                } else {
                    return Err(ResearchPortError::InvalidArgument(
                        "ScreenEdge requires preset_id or group".to_owned(),
                    ));
                }
            }
            AlertRuleCondition::EventMatch { event_kind, .. } => {
                let kind = match event_kind.as_str() {
                    "results_declared" => AlertEventKind::ResultsDeclared,
                    "upcoming_results" => AlertEventKind::UpcomingResults,
                    "corporate_action" | "corp_action" => AlertEventKind::CorporateAction,
                    "qvm_transition" | "qvm_shift" => AlertEventKind::QvmTransition,
                    _ => AlertEventKind::CorporateAnnouncement,
                };
                AlertCondition::EventMatch {
                    event_kinds: vec![kind],
                    symbol_filter: None,
                }
            }
            AlertRuleCondition::PriceThreshold { .. } => {
                return Err(ResearchPortError::InvalidArgument(
                    "use /api/v2/alerts for single-instrument price thresholds".to_owned(),
                ));
            }
        };

        let delivery = DeliveryPolicy {
            mode: DeliveryMode::Live,
            channels: parse_channels(&spec.delivery),
            cooldown_secs: spec.cooldown_secs.unwrap_or(0),
        };
        let now = state.clock.now();
        let stored = StoredAlertRule {
            id: format!("ar_{}", uuid::Uuid::new_v4().simple()),
            owner: resolve_caller(caller_id),
            workspace_id: spec.workspace_id,
            name: spec.name,
            universes_json: serde_json::to_string(&parsed_universes)
                .map_err(|e| ResearchPortError::Internal(e.to_string()))?,
            condition_json: serde_json::to_string(&condition)
                .map_err(|e| ResearchPortError::Internal(e.to_string()))?,
            frequency: frequency_to_str(parse_frequency(&spec.frequency)).to_owned(),
            delivery_json: serde_json::to_string(&delivery)
                .map_err(|e| ResearchPortError::Internal(e.to_string()))?,
            enabled: true,
            snoozed_until: None,
            created_at: now,
            updated_at: now,
        };
        let created = store.create_rule(&stored).await.map_err(map_store_err)?;
        let dto =
            stored_rule_to_dto(created).map_err(|e| ResearchPortError::Internal(e.message))?;
        Ok(dto_to_agent_rule(dto))
    }

    async fn list_rules(
        &self,
        caller_id: Option<&str>,
        _universe: Option<&str>,
        workspace_id: Option<&str>,
        enabled: Option<bool>,
    ) -> Result<Vec<AlertRule>, ResearchPortError> {
        let state = bound_state(&self.state, "alert_list")?;
        let store = state
            .alerts
            .clone()
            .ok_or_else(|| ResearchPortError::unavailable("alerts", GAP_REF))?;
        let owner = resolve_caller(caller_id);
        let rows = store
            .list_rules(&owner, workspace_id, enabled)
            .await
            .map_err(map_store_err)?;
        rows.into_iter()
            .map(|r| {
                stored_rule_to_dto(r)
                    .map(dto_to_agent_rule)
                    .map_err(|e| ResearchPortError::Internal(e.message))
            })
            .collect()
    }

    async fn update_rule(
        &self,
        caller_id: Option<&str>,
        rule_id: &str,
        patch: AlertRuleUpdate,
    ) -> Result<AlertRule, ResearchPortError> {
        let state = bound_state(&self.state, "alert_update")?;
        let store = state
            .alerts
            .clone()
            .ok_or_else(|| ResearchPortError::unavailable("alerts", GAP_REF))?;
        let owner = resolve_caller(caller_id);
        let universes_json = patch
            .universes
            .as_ref()
            .map(|u| serde_json::to_string(&parse_universes(u)))
            .transpose()
            .map_err(|e| ResearchPortError::Internal(e.to_string()))?;
        let store_patch = UpdateAlertRulePatch {
            name: patch.name,
            workspace_id: None,
            universes_json,
            condition_json: None,
            frequency: patch
                .frequency
                .as_deref()
                .map(|f| frequency_to_str(parse_frequency(f)).to_owned()),
            delivery_json: None,
            enabled: patch.enabled,
            snoozed_until: None,
            updated_at: state.clock.now(),
        };
        let updated = store
            .update_rule(&owner, rule_id, &store_patch)
            .await
            .map_err(map_store_err)?
            .ok_or_else(|| {
                ResearchPortError::NotFound(format!("alert rule `{rule_id}` not found"))
            })?;
        let dto =
            stored_rule_to_dto(updated).map_err(|e| ResearchPortError::Internal(e.message))?;
        Ok(dto_to_agent_rule(dto))
    }

    async fn snooze_rule(
        &self,
        caller_id: Option<&str>,
        rule_id: &str,
        until: DateTime<Utc>,
    ) -> Result<AlertRule, ResearchPortError> {
        let state = bound_state(&self.state, "alert_snooze")?;
        let store = state
            .alerts
            .clone()
            .ok_or_else(|| ResearchPortError::unavailable("alerts", GAP_REF))?;
        let owner = resolve_caller(caller_id);
        let updated = store
            .snooze_rule(&owner, rule_id, Some(until), state.clock.now())
            .await
            .map_err(map_store_err)?
            .ok_or_else(|| {
                ResearchPortError::NotFound(format!("alert rule `{rule_id}` not found"))
            })?;
        let dto =
            stored_rule_to_dto(updated).map_err(|e| ResearchPortError::Internal(e.message))?;
        Ok(dto_to_agent_rule(dto))
    }

    async fn delete_rule(
        &self,
        caller_id: Option<&str>,
        rule_id: &str,
    ) -> Result<(), ResearchPortError> {
        let state = bound_state(&self.state, "alert_delete")?;
        let store = state
            .alerts
            .clone()
            .ok_or_else(|| ResearchPortError::unavailable("alerts", GAP_REF))?;
        let owner = resolve_caller(caller_id);
        if store
            .delete_rule(&owner, rule_id)
            .await
            .map_err(map_store_err)?
        {
            Ok(())
        } else {
            Err(ResearchPortError::NotFound(format!(
                "alert rule `{rule_id}` not found"
            )))
        }
    }

    async fn list_events(
        &self,
        caller_id: Option<&str>,
        rule_id: Option<&str>,
        workspace_id: Option<&str>,
        since: Option<DateTime<Utc>>,
        limit: Option<usize>,
    ) -> Result<Vec<AlertEvent>, ResearchPortError> {
        let state = bound_state(&self.state, "alert_events")?;
        let store = state
            .alerts
            .clone()
            .ok_or_else(|| ResearchPortError::unavailable("alerts", GAP_REF))?;
        let owner = resolve_caller(caller_id);
        let cap = limit.and_then(|l| u32::try_from(l).ok()).unwrap_or(0);
        let rows = store
            .list_events(&owner, rule_id, workspace_id, cap)
            .await
            .map_err(map_store_err)?;
        let mut out = Vec::new();
        for row in rows {
            if let Some(s) = since
                && row.observed_at < s
            {
                continue;
            }
            let dto =
                stored_event_to_dto(row).map_err(|e| ResearchPortError::Internal(e.message))?;
            out.push(AlertEvent {
                event_id: dto.id,
                rule_id: dto.rule_id,
                instruments: vec![dto.instrument],
                summary: dto.summary,
                triggered_at: dto.observed_at,
            });
        }
        Ok(out)
    }

    async fn update_digest_prefs(
        &self,
        caller_id: Option<&str>,
        prefs: AlertDigestPrefs,
    ) -> Result<AlertDigestPrefs, ResearchPortError> {
        let state = bound_state(&self.state, "alert_digest_prefs")?;
        let store = state
            .alerts
            .clone()
            .ok_or_else(|| ResearchPortError::unavailable("alerts", GAP_REF))?;
        let owner = resolve_caller(caller_id);
        let (quiet_start_ist, quiet_end_ist) = match prefs.quiet_hours.as_deref() {
            Some(qh) => {
                if let Some((start, end)) = qh.split_once('-') {
                    (Some(start.trim().to_owned()), Some(end.trim().to_owned()))
                } else {
                    (None, None)
                }
            }
            None => (None, None),
        };
        let mode = parse_delivery_mode(&prefs.mode);
        let channels = parse_channels(&prefs.channels);
        let stored = StoredDigestPrefs {
            owner: owner.clone(),
            mode: delivery_mode_to_str(mode).to_owned(),
            channels_json: serde_json::to_string(&channels)
                .map_err(|e| ResearchPortError::Internal(e.to_string()))?,
            quiet_start_ist,
            quiet_end_ist,
            updated_at: state.clock.now(),
        };
        store
            .save_digest_prefs(&owner, &stored)
            .await
            .map_err(map_store_err)?;
        Ok(prefs)
    }
}

/// In-process [`WatchlistPort`] over [`AppState::profiles`].
pub(crate) struct RuntimeWatchlistPort {
    state: Arc<OnceLock<Weak<AppState>>>,
}

impl RuntimeWatchlistPort {
    pub(crate) fn new(state: Arc<OnceLock<Weak<AppState>>>) -> Self {
        Self { state }
    }
}

#[async_trait::async_trait]
impl WatchlistPort for RuntimeWatchlistPort {
    async fn create_watchlist(
        &self,
        caller_id: Option<&str>,
        name: &str,
        instruments: &[InstrumentId],
    ) -> Result<Watchlist, ResearchPortError> {
        let state = bound_state(&self.state, "watchlist_create")?;
        let profiles = state
            .profiles
            .clone()
            .ok_or_else(|| ResearchPortError::unavailable("profiles", GAP_REF))?;
        let owner = resolve_caller(caller_id);
        let id = format!("wl_{}", uuid::Uuid::new_v4().simple());
        let id_clone = id.clone();
        let name_owned = name.to_owned();
        let syms: Vec<String> = instruments.iter().map(ToString::to_string).collect();
        let owner_clone = owner.clone();
        tokio::task::spawn_blocking(move || {
            profiles.update(&owner_clone, |p| {
                p.watchlists.insert(
                    id_clone,
                    tantra_runtime_api::Watchlist {
                        name: name_owned,
                        instrument_ids: syms,
                    },
                );
                true
            })
        })
        .await
        .map_err(|e| ResearchPortError::Internal(e.to_string()))?
        .map_err(|e| ResearchPortError::Internal(e.to_string()))?;

        Ok(Watchlist {
            id,
            name: name.to_owned(),
            caller_id: Some(owner),
            instruments: instruments.to_vec(),
        })
    }

    async fn list_watchlists(
        &self,
        caller_id: Option<&str>,
    ) -> Result<Vec<Watchlist>, ResearchPortError> {
        let state = bound_state(&self.state, "watchlist_list")?;
        let profiles = state
            .profiles
            .clone()
            .ok_or_else(|| ResearchPortError::unavailable("profiles", GAP_REF))?;
        let owner = resolve_caller(caller_id);
        let owner_clone = owner.clone();
        let profile = tokio::task::spawn_blocking(move || profiles.get(&owner_clone))
            .await
            .map_err(|e| ResearchPortError::Internal(e.to_string()))?
            .map_err(|e| ResearchPortError::Internal(e.to_string()))?;

        Ok(profile
            .watchlists
            .into_iter()
            .map(|(id, wl)| Watchlist {
                id,
                name: wl.name,
                caller_id: Some(owner.clone()),
                instruments: wl
                    .instrument_ids
                    .iter()
                    .filter_map(|s| InstrumentId::parse_qualified(s).ok())
                    .collect(),
            })
            .collect())
    }

    async fn add_instruments(
        &self,
        caller_id: Option<&str>,
        watchlist_id: &str,
        instruments: &[InstrumentId],
    ) -> Result<Watchlist, ResearchPortError> {
        let state = bound_state(&self.state, "watchlist_add")?;
        let profiles = state
            .profiles
            .clone()
            .ok_or_else(|| ResearchPortError::unavailable("profiles", GAP_REF))?;
        let owner = resolve_caller(caller_id);
        let wl_id = watchlist_id.to_owned();
        let to_add: Vec<String> = instruments.iter().map(ToString::to_string).collect();
        let owner_clone = owner.clone();
        let updated_profile = tokio::task::spawn_blocking(move || {
            profiles.update(&owner_clone, |p| {
                if let Some(wl) = p.watchlists.get_mut(&wl_id) {
                    let mut changed = false;
                    for s in to_add {
                        if !wl.instrument_ids.contains(&s) {
                            wl.instrument_ids.push(s);
                            changed = true;
                        }
                    }
                    changed
                } else {
                    false
                }
            })
        })
        .await
        .map_err(|e| ResearchPortError::Internal(e.to_string()))?
        .map_err(|e| ResearchPortError::Internal(e.to_string()))?;

        let wl = updated_profile
            .watchlists
            .get(watchlist_id)
            .ok_or_else(|| {
                ResearchPortError::NotFound(format!("watchlist `{watchlist_id}` not found"))
            })?;
        Ok(Watchlist {
            id: watchlist_id.to_owned(),
            name: wl.name.clone(),
            caller_id: Some(owner),
            instruments: wl
                .instrument_ids
                .iter()
                .filter_map(|s| InstrumentId::parse_qualified(s).ok())
                .collect(),
        })
    }

    async fn remove_instruments(
        &self,
        caller_id: Option<&str>,
        watchlist_id: &str,
        instruments: &[InstrumentId],
    ) -> Result<Watchlist, ResearchPortError> {
        let state = bound_state(&self.state, "watchlist_remove")?;
        let profiles = state
            .profiles
            .clone()
            .ok_or_else(|| ResearchPortError::unavailable("profiles", GAP_REF))?;
        let owner = resolve_caller(caller_id);
        let wl_id = watchlist_id.to_owned();
        let to_remove: Vec<String> = instruments.iter().map(ToString::to_string).collect();
        let owner_clone = owner.clone();
        let updated_profile = tokio::task::spawn_blocking(move || {
            profiles.update(&owner_clone, |p| {
                if let Some(wl) = p.watchlists.get_mut(&wl_id) {
                    let before = wl.instrument_ids.len();
                    wl.instrument_ids.retain(|s| !to_remove.contains(s));
                    wl.instrument_ids.len() != before
                } else {
                    false
                }
            })
        })
        .await
        .map_err(|e| ResearchPortError::Internal(e.to_string()))?
        .map_err(|e| ResearchPortError::Internal(e.to_string()))?;

        let wl = updated_profile
            .watchlists
            .get(watchlist_id)
            .ok_or_else(|| {
                ResearchPortError::NotFound(format!("watchlist `{watchlist_id}` not found"))
            })?;
        Ok(Watchlist {
            id: watchlist_id.to_owned(),
            name: wl.name.clone(),
            caller_id: Some(owner),
            instruments: wl
                .instrument_ids
                .iter()
                .filter_map(|s| InstrumentId::parse_qualified(s).ok())
                .collect(),
        })
    }
}
