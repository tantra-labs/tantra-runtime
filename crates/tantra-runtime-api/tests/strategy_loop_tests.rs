//! Serialization contract tests for strategy-loop and `OverlaySceneDto` wire types.

use rust_decimal::Decimal;
use tantra_runtime_api::strategy_loop::{
    BackgroundSpanDto, BarColorOverrideDto, ChartPointDto, ChartSeriesDto, ColorSpecDto,
    HedgeLegSideDto, HedgeLevelOverlayDto, HedgeOptionKindDto, HintAnnotationDto, HintMetricDto,
    HintSeverityDto, HudTableCellDto, HudTableDto, HudTableRowDto, LevelLineDto, LevelLineStyleDto,
    MarkerKindDto, MarkerLocationDto, MarkerShapeDto, MarkerSideDto, OverlaySceneDto, PlotStyleDto,
    SceneLayerMaskDto, SeriesFillDto, SignalMarkerDto, StopKindDto, StopLineDto, TablePositionDto,
    TradeConnectorRayDto, ZoneBandDto,
};

#[test]
fn overlay_scene_dto_serializes_expected_wire_keys() {
    let mut scene = OverlaySceneDto {
        strategy_id: "elephant_edge_v3".to_string(),
        symbol: "NSE:NIFTYBEES".to_string(),
        timeframe: "1d".to_string(),
        layers: SceneLayerMaskDto::default(),
        signals: vec![SignalMarkerDto {
            price: Decimal::new(26550, 2),
            index: 12,
            side: MarkerSideDto::Buy,
            kind: MarkerKindDto::SweepSaved,
            shape: None,
            location: None,
            text: None,
            color: None,
        }],
        connectors: vec![TradeConnectorRayDto {
            from_index: 12,
            from_price: Decimal::new(26550, 2),
            to_index: 17,
            to_price: Decimal::new(27100, 2),
            side: MarkerSideDto::Buy,
            realized_r: Decimal::new(24, 1),
            stopped_out: false,
            label: Some("+2.4R".to_string()),
        }],
        bands: vec![ZoneBandDto {
            low: Decimal::new(26200, 2),
            high: Decimal::new(26450, 2),
            x0: 0,
            x1: 20,
            fill_index: 0,
            label: Some("S1".to_string()),
        }],
        levels: vec![LevelLineDto {
            price: Decimal::new(26600, 2),
            x0: 0,
            x1: 20,
            label: Some("Equilibrium".to_string()),
            style: LevelLineStyleDto::default(),
        }],
        stops: vec![StopLineDto {
            price: Decimal::new(26050, 2),
            x0: 12,
            x1: 17,
            kind: StopKindDto::Initial,
            previous: Some(Decimal::new(26325, 2)),
        }],
        indicators: vec![ChartSeriesDto {
            name: "EMA(20)".to_string(),
            points: vec![ChartPointDto {
                x: Decimal::from(12),
                y: Decimal::new(26500, 2),
            }],
            style: None,
            color: None,
            point_colors: Vec::new(),
            line_width: None,
            dashed: None,
            pane_id: None,
        }],
        hints: vec![HintAnnotationDto {
            bar_index: 12,
            price: Decimal::new(26550, 2),
            severity: HintSeverityDto::Positive,
            title: "Sweep Saved".to_string(),
            detail: "Outer buffer survived".to_string(),
            metrics: vec![HintMetricDto {
                key: "Net R".to_string(),
                value: "+2.40R".to_string(),
            }],
        }],
        hedges: vec![HedgeLevelOverlayDto {
            role: "Short OTM PE".to_string(),
            side: HedgeLegSideDto::Sell,
            option_kind: HedgeOptionKindDto::Put,
            strike: Decimal::from(260),
            x0: 0,
            x1: 20,
            breakeven: Some(Decimal::new(25850, 2)),
            max_loss: Some(Decimal::from(1200)),
            summary: Some("Bull Put Spread".to_string()),
        }],
        bar_colors: Vec::new(),
        bg_spans: Vec::new(),
        fills: Vec::new(),
        tables: Vec::new(),
    };
    scene.layers.hedges = true;
    let json = serde_json::to_value(&scene).expect("scene serializes");
    assert_eq!(json["signals"][0]["kind"], "sweep_saved");
    assert_eq!(json["stops"][0]["kind"], "initial");
    assert_eq!(json["stops"][0]["previous"], "263.25");
    assert_eq!(json["hedges"][0]["option_kind"], "put");
    assert!(json.get("bar_colors").is_none());
    assert!(json.get("bg_spans").is_none());
    assert!(json.get("fills").is_none());
    assert!(json.get("tables").is_none());

    let decoded: OverlaySceneDto = serde_json::from_value(json).expect("round-trip");
    assert_eq!(decoded, scene);
}

#[test]
fn overlay_scene_dto_backward_compat_legacy_json_roundtrip() {
    let legacy = serde_json::json!({
        "strategy_id": "orb_15",
        "symbol": "NSE:RELIANCE",
        "timeframe": "5m",
        "signals": [{
            "price": "2850.50",
            "index": 3,
            "side": "buy",
            "kind": "breakout"
        }],
        "indicators": [{
            "name": "VWAP",
            "points": [{ "x": "3", "y": "2845.00" }]
        }]
    });
    let decoded: OverlaySceneDto = serde_json::from_value(legacy).expect("legacy json decodes");
    assert_eq!(decoded.strategy_id, "orb_15");
    assert!(decoded.bar_colors.is_empty());
    assert!(decoded.bg_spans.is_empty());
    assert!(decoded.fills.is_empty());
    assert!(decoded.tables.is_empty());
    assert_eq!(decoded.signals[0].shape, None);
    assert_eq!(decoded.indicators[0].style, None);
    assert!(decoded.validate().is_ok());
}

#[test]
fn overlay_scene_dto_pine_primitives_roundtrip_and_validate() {
    let bull = ColorSpecDto::parse("bull").expect("bull token");
    let hex_color = ColorSpecDto::parse("#1a2B3c80").expect("hex8 color");
    let scene = OverlaySceneDto {
        strategy_id: "pine_supertrend".to_string(),
        symbol: "NSE:NIFTY50".to_string(),
        timeframe: "15m".to_string(),
        layers: SceneLayerMaskDto::default(),
        signals: vec![SignalMarkerDto {
            price: Decimal::new(2415050, 2),
            index: 10,
            side: MarkerSideDto::Buy,
            kind: MarkerKindDto::Breakout,
            shape: Some(MarkerShapeDto::TriangleUp),
            location: Some(MarkerLocationDto::BelowBar),
            text: Some("LONG".to_string()),
            color: Some(bull.clone()),
        }],
        connectors: Vec::new(),
        bands: Vec::new(),
        levels: Vec::new(),
        stops: Vec::new(),
        indicators: vec![ChartSeriesDto {
            name: "Supertrend".to_string(),
            points: vec![ChartPointDto {
                x: Decimal::from(10),
                y: Decimal::new(24100, 0),
            }],
            style: Some(PlotStyleDto::LineBr),
            color: Some(bull.clone()),
            point_colors: vec![Some(hex_color.clone())],
            line_width: Some(2),
            dashed: Some(false),
            pane_id: Some("price".to_string()),
        }],
        hints: Vec::new(),
        hedges: Vec::new(),
        bar_colors: vec![BarColorOverrideDto {
            bar_index: 10,
            body: Some(bull.clone()),
            wick: None,
            border: Some(hex_color.clone()),
            priority: 5,
        }],
        bg_spans: vec![BackgroundSpanDto {
            x0: Decimal::from(8),
            x1: Decimal::from(12),
            color: hex_color.clone(),
            opacity: Decimal::new(15, 2),
        }],
        fills: vec![SeriesFillDto {
            upper_series: "EMA(20)".to_string(),
            lower_series: "Supertrend".to_string(),
            color_up: bull.clone(),
            color_down: Some(ColorSpecDto::parse("bear").expect("bear token")),
            opacity: Decimal::new(20, 2),
        }],
        tables: vec![HudTableDto {
            position: TablePositionDto::TopRight,
            rows: vec![HudTableRowDto {
                cells: vec![HudTableCellDto {
                    text: "Trend: UP".to_string(),
                    color: Some(bull),
                    bg_color: Some(hex_color),
                }],
            }],
        }],
    };
    assert!(scene.validate().is_ok());
    let json = serde_json::to_value(&scene).expect("pine scene serializes");
    assert_eq!(json["signals"][0]["shape"], "triangle_up");
    assert_eq!(json["signals"][0]["location"], "below_bar");
    assert_eq!(json["indicators"][0]["style"], "line_br");
    assert_eq!(json["tables"][0]["position"], "top_right");

    let decoded: OverlaySceneDto = serde_json::from_value(json).expect("pine roundtrip");
    assert_eq!(decoded, scene);
}

#[test]
fn color_spec_dto_rejects_invalid_and_css_strings() {
    assert!(ColorSpecDto::parse("rgb(255, 0, 0)").is_err());
    assert!(ColorSpecDto::parse("red").is_err());
    assert!(ColorSpecDto::parse("#12345").is_err());
    assert!(ColorSpecDto::parse("#GGGGGG").is_err());
    assert!(ColorSpecDto::parse("javascript:alert(1)").is_err());

    let bad_json = serde_json::json!("rgb(1,2,3)");
    assert!(serde_json::from_value::<ColorSpecDto>(bad_json).is_err());
}

#[test]
fn overlay_scene_dto_validation_rejects_bounds_and_caps() {
    let base = OverlaySceneDto {
        strategy_id: "test".to_string(),
        symbol: "NSE:NIFTY50".to_string(),
        timeframe: "1d".to_string(),
        layers: SceneLayerMaskDto::default(),
        signals: Vec::new(),
        connectors: Vec::new(),
        bands: Vec::new(),
        levels: Vec::new(),
        stops: Vec::new(),
        indicators: Vec::new(),
        hints: Vec::new(),
        hedges: Vec::new(),
        bar_colors: Vec::new(),
        bg_spans: Vec::new(),
        fills: Vec::new(),
        tables: Vec::new(),
    };

    let mut inverted_span = base.clone();
    inverted_span.bg_spans.push(BackgroundSpanDto {
        x0: Decimal::from(10),
        x1: Decimal::from(5),
        color: ColorSpecDto::parse("bull").unwrap(),
        opacity: Decimal::new(5, 1),
    });
    assert!(inverted_span.validate().is_err());

    let mut bad_opacity = base.clone();
    bad_opacity.bg_spans.push(BackgroundSpanDto {
        x0: Decimal::from(1),
        x1: Decimal::from(5),
        color: ColorSpecDto::parse("bull").unwrap(),
        opacity: Decimal::new(15, 1),
    });
    assert!(bad_opacity.validate().is_err());

    let mut bad_width = base.clone();
    bad_width.indicators.push(ChartSeriesDto {
        name: "EMA".to_string(),
        points: Vec::new(),
        style: None,
        color: None,
        point_colors: Vec::new(),
        line_width: Some(9),
        dashed: None,
        pane_id: None,
    });
    assert!(bad_width.validate().is_err());

    let mut too_many_bars = base.clone();
    too_many_bars.bar_colors = vec![
        BarColorOverrideDto {
            bar_index: 0,
            body: None,
            wick: None,
            border: None,
            priority: 0,
        };
        OverlaySceneDto::MAX_BAR_COLORS + 1
    ];
    assert!(too_many_bars.validate().is_err());

    let mut too_many_cells = base;
    too_many_cells.tables.push(HudTableDto {
        position: TablePositionDto::TopLeft,
        rows: vec![HudTableRowDto {
            cells: vec![
                HudTableCellDto {
                    text: "x".to_string(),
                    color: None,
                    bg_color: None,
                };
                OverlaySceneDto::MAX_TABLE_CELLS + 1
            ],
        }],
    });
    assert!(too_many_cells.validate().is_err());
}
