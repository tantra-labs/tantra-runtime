//! Transport-agnostic versioned API surface for the Tantra platform.
//!
//! The envelope, error taxonomy, endpoint registry, and version constants live
//! in [`wire`] because they are wire types that every surface — Python, REST,
//! WASM, MCP — reads and writes. This crate holds the request and response
//! DTOs that sit *inside* that envelope, plus the endpoint registry the code
//! generator walks to emit OpenAPI `paths`. The strategy manifest → IR step
//! lives in [`strategy_ir`].
//!
//! It stays transport-free on purpose: no axum, no wasm-bindgen, no I/O. The
//! REST and WASM crates depend on this one, not on each other.

#![deny(missing_docs)]
#![deny(rustdoc::broken_intra_doc_links)]
#![deny(unsafe_code)]

pub mod alerts;
pub mod cache;
pub mod capabilities;
pub mod capital_gains;
#[cfg(feature = "client")]
pub mod client;
pub mod client_ops;
pub mod derivatives_lab;
pub mod experimental_analysis;
pub mod fees;
pub mod ingest;
pub mod market;
pub mod options_chain;
pub mod order_flow;
pub mod portfolio_flow;
pub mod profile;
pub mod rebalance;
pub mod requests;
pub mod research_flow;
pub mod responses;
pub mod run_id;
pub mod run_ports;
pub mod run_resolve;
pub mod runs;
pub mod screener;
pub mod shared_ledger;
pub mod strategies;
pub mod strategy_ir;
pub mod strategy_loop;
pub mod trade_journal;
pub mod trade_plan;
pub mod universes;
pub mod verify;
pub mod wire;

pub use alerts::{
    AlertCondition, AlertDigestsResponse, AlertEventDto, AlertEventKind, AlertEventsResponse,
    AlertFrequency, AlertPresetsResponse, AlertRuleDto, AlertRulesResponse, AlphaAlertPresetDto,
    CreateAlertRuleRequest, DeliveryMode, DeliveryPolicy, DigestPreferencesDto, EdgeTrigger,
    NotificationChannel, ScreenSource, SnoozeAlertRuleRequest, SubscribeAlertPackRequest,
    UniverseTarget, UpdateAlertRuleRequest,
};
pub use cache::{CacheKey, CachedResult, ResultCache, canonical_json_bytes};
pub use capabilities::{Capabilities, CapabilityManifest};
pub use experimental_analysis::{
    AnalogEpisode, AssetClassCatalogGroup, CatalogInstrumentEntry, CycleProgressAnalysis,
    CycleProgressDecile, DailyOhlcRow, DailyOhlcSummary, DataSourceStatus, EventStudyRow,
    EventWindowPoint, ExperimentalCatalogQuery, ExperimentalCatalogResponse,
    ExperimentalCorrelationRequest, ExperimentalCorrelationResponse, ExperimentalEventStudyRequest,
    ExperimentalEventStudyResponse, ExperimentalForecastRequest, ExperimentalForecastResponse,
    ExperimentalIntradayRequest, ExperimentalIntradayResponse, ExperimentalOptionsOverlayRequest,
    ExperimentalOptionsOverlayResponse, ExperimentalOutlierNewsRequest,
    ExperimentalOutlierNewsResponse, ExperimentalReturnsRequest, ExperimentalReturnsResponse,
    ForecastHorizonStep, ForwardConditionEvent, ForwardConditionalGroup, FrictionSummary,
    GapAnalysis, GapBucketRow, GapEventRow, GreenVsRedComparison, IntradayMovementAnalysis,
    IntradaySlotStat, MagnitudePdfBucket, MarkovAnalysis, MarkovCurrentPrediction, MarkovState,
    MarkovStateProbability, MarkovTransitionRow, OptionLegSpec, OptionOverlayStrategy,
    OrbBacktestResult, OrbEquityPoint, OrbTradeRow, OutlierAnalysis, OutlierKpis, OutlierNewsItem,
    OutlierPeriodPoint, OutlierStatus, OverlayEquityPoint, PeriodPoint, PeriodScheduleKind,
    PolarityStats, ProbabilityLevelRow, ReturnBucketRow, ReturnCalcKind, ReturnKpis,
    ReturnPercentiles, RollBasisMode, RollingFiveDayAnalysis, RollingFiveDayPoint,
    RollingPairPoint, ScheduleOption, SideStreakStats, StreakAnalysis, StreakDetail,
    StreakDirection, StreakLengthBucket, StreakSummary, StrikeLabRow, StudyAssetClass,
    StudyEventKind, SubCycleKind, VolatilityRegime,
};
pub use ingest::{MAX_INGEST_BARS, check_ingest_batch};
pub use market::{
    DEFAULT_DEPTH_LEVELS, DEFAULT_TIMEFRAME, InstrumentDto, MAX_DEPTH_LEVELS,
    MAX_INSTRUMENTS_LIMIT, ResolvedBarsQuery, ResolvedInstrumentsQuery, ResolvedQuotesQuery,
    fuzzy_score_instrument, instrument_dto, instrument_json, parse_instrument_id, parse_timeframe,
};
pub use options_chain::{
    AtmIvSource, LegValueProvenance, OptionChainRowDto, OptionChainSource, OptionExpiryDto,
    OptionLegSnapshotDto, OptionsChainQuery, OptionsChainResponse, ResolvedOptionsChainQuery,
    SpotSource, build_tuesday_expiry_schedule, compute_atm_strike, compute_max_pain_strike,
    compute_pcr, format_contract_symbol, format_expiry_entry, iv_regime_label,
    resolve_underlying_symbol, strike_step_for,
};
pub use profile::{
    FreeFormJson, LayoutDocument, LayoutsResponse, Module, ModulesResponse, Profile,
    ProfileRevision, Source, Watchlist,
};
pub use requests::{
    BacktestEventsQuery, BacktestRequest, BarsIngestRequest, BarsQuery, DepthQuery,
    InstrumentsQuery, MAX_BASKET_ORDERS, OrderKindDto, OrdersBasketRequest, OrdersQuery,
    OrdersRequest, PortfolioRiskQuery, QuotesQuery, ScreenerQuery, StrategiesRequest, SweepRequest,
    TimeInForceDto, TradingStateRequest,
};
pub use responses::{
    AuditEntry, BacktestEquityPoint, BacktestHoldingDto, BacktestMetrics, BacktestRebalanceDto,
    BacktestResponse, BacktestStatus, BarsIngestResponse, BarsResponse, BuiltinStrategyDto,
    CapabilitiesResponse, CompiledStrategy, ConcentrationEntry, ConcentrationRiskResponse,
    CorrelationMatrixDto, DepthLevel, DepthResponse, DossierServerCheckDto, EquityCurveSummary,
    EquityPoint, ExcludedInstrumentDto, FeeEntry, FeeTypeSummary, FeesReportResponse, FillEntry,
    GateInstrumentWeightDto, GateReportDto, GateSectorWeightDto, HoldingRiskAttributionDto,
    ImpactTradeDto, InstrumentWeightDto, InstrumentsResponse, LedgerEntry, LedgerHistoryResponse,
    MAX_EQUITY_CURVE_POINTS, MetricUnavailableDto, OrderFillsResponse, OrdersResponse,
    PortfolioAccountsResponse, PortfolioDeletedResponse, PortfolioHoldingsResponse,
    PortfolioImpactRequest, PortfolioImpactResponse, PortfolioMetaDto, PortfolioPositionsResponse,
    PortfolioRiskResponse, PortfolioSnapshotsResponse, PortfolioSummaryResponse,
    PortfolioValueChartResponse, PortfoliosListResponse, PositionAuditTrailResponse,
    PositionsResponse, QuotesResponse, ResearchDossierMetaDto, ResearchDossierResponse,
    ResearchDossiersListResponse, RiskRangeDto, RunStatus, ScreenerResponse, ScreenerResultRow,
    SessionStatusDto, SnapshotEntry, StrategiesResponse, StrategyParameterKind,
    StrategyParameterSpec, StreamFrame, SweepReportResponse, SweepResponse, SweepStatus,
    TaxReportResponse, TaxReportSummary, TaxTransaction, TimeSeriesRiskDto, TradesResponse,
    TradingStateChange, TradingStateResponse, UnderlyingWeightDto, WACEntry,
    WeightedAverageCostResponse, daily_equity_curve, daily_equity_curve_with_breakdown,
};
pub use run_id::{RunId, RunIdError, RunIdGenerator};
pub use run_ports::{JournalWriter, RunExecutor, RunJob, RunOutcome};
pub use run_resolve::{
    DEFAULT_BAR_SPEC, DEFAULT_INITIAL_CAPITAL, FILL_MODELS, MAX_COMMISSION_PER_FILL,
    MAX_SLIPPAGE_BPS, ResolvedBacktest, ResolvedRequest, ResolvedSweep, unknown_strategy,
};
pub use runs::{MANIFEST_VERSION, RunEvent, RunKind, RunManifest, TransitionError};
pub use screener::{
    DEFAULT_SCREENER_TIMEFRAME, MAX_SCREENER_BARS, MAX_SCREENER_ROWS, MAX_SCREENER_UNIVERSE,
    ResolvedScreenerQuery, ResolvedScreenerUniverse, ScreenerSortDir, check_scan_budget,
};
pub use shared_ledger::{ClosedLotEntry, ClosedLotSink, FillSink, SharedLedger};
pub use strategies::{
    MAX_COMPILED_STRATEGIES, StrategyCatalog, compile_strategy, list_strategies,
    parse_compile_request,
};
pub use strategy_ir::{
    IrError, StrategyIr, StrategyManifest, StrategySubscriptions, Subscriptions, TimeframeSpec,
    Universe,
};
pub use strategy_loop::{
    BackgroundSpanDto, BarColorOverrideDto, ChartPointDto, ChartSeriesDto, ColorSpecDto,
    ExpiryHedgeRequest, ExpiryHedgeResponse, HedgeLegDto, HedgeLegSideDto, HedgeLevelOverlayDto,
    HedgeOptionKindDto, HedgeRecommendationDto, HedgeStructureKindDto, HintAnnotationDto,
    HintMetricDto, HintSeverityDto, HudTableCellDto, HudTableDto, HudTableRowDto, LevelLineDto,
    LevelLineStyleDto, LoopBarDto, LoopEntryTriggerMode, LoopExpiryHorizon, LoopPipelineSpecDto,
    LoopSessionPreset, LoopSessionSnapshotSummaryDto, LoopStopPolicyMode, LoopTimeframe,
    MarkerKindDto, MarkerLocationDto, MarkerShapeDto, MarkerSideDto, OverlaySceneDto,
    PenetrationDistributionDto, PlotStyleDto, SEMANTIC_COLOR_TOKENS, SceneLayerGroupDto,
    SceneLayerMaskDto, SeriesFillDto, SignalDirectionDto, SignalMarkerDto, StopComparisonRowDto,
    StopComparisonSummaryDto, StopKindDto, StopLineDto, StrategyLoopKpisDto, StrategyLoopRequest,
    StrategyLoopResponse, StrategyParameterBoundsDto, StrategySweepRequest, StrategySweepResponse,
    StrategyTradeSummaryDto, SweepCandidateResultDto, SweepKpiDeltaDto, TablePositionDto,
    TradeConnectorRayDto, ZoneBandDto,
};
pub use trade_plan::{TradePlanPreviewRequest, TradePlanPreviewResponse};
pub use universes::{
    ResolvedUniversesQuery, UniverseDetailQuery, UniverseDetailResponse, UniverseMemberDto,
    UniverseSummaryDto, UniversesQuery, UniversesResponse,
};
pub use verify::{VerifyStrategyRequest, VerifyStrategyResponse, verify_strategy};
pub use wire::{
    API_VERSION, Access, ApiResponse, ApiVersion, Endpoint, EnvelopeMeta, ErrorCode, ErrorDetail,
    Event, HttpMethod, Message, ParamLocation, ResponseEnvelope, SCHEMA_VERSION, TradingState,
    WRITE_PATHS, write_endpoints,
};
