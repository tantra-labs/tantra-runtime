//! Conformance tests: the generated OpenAPI 3.1 document must cover every
//! route, register the wire/profile component schemas, and match the
//! checked-in static artifact (`schema/openapi.v2.json`).

use tantra_runtime_server::openapi::{OpenApiDocument, Operation};
use tantra_runtime_server::{RouteScope, route_registry};

fn brace(path: &str) -> String {
    path.split('/')
        .map(|s| match s.strip_prefix(':') {
            Some(n) => format!("{{{n}}}"),
            None => s.to_string(),
        })
        .collect::<Vec<_>>()
        .join("/")
}

fn op<'a>(doc: &'a OpenApiDocument, method: &str, path: &str) -> Option<&'a Operation> {
    let item = doc.paths.get(&brace(path))?;
    match method {
        "GET" => item.get.as_ref(),
        "POST" => item.post.as_ref(),
        "PUT" => item.put.as_ref(),
        "PATCH" => item.patch.as_ref(),
        "DELETE" => item.delete.as_ref(),
        other => panic!("unknown method {other}"),
    }
}

fn all_ops(doc: &OpenApiDocument) -> Vec<&Operation> {
    doc.paths
        .values()
        .flat_map(|i| [&i.get, &i.post, &i.put, &i.patch, &i.delete])
        .filter_map(|o| o.as_ref())
        .collect()
}

/// Every registry entry (minus root doc routes) has an operation in the document.
#[test]
fn every_registry_route_has_an_operation() {
    let doc = OpenApiDocument::generate();
    for e in route_registry().iter().filter(|e| !e.root) {
        assert!(
            op(&doc, e.method, e.path).is_some(),
            "missing {} {}",
            e.method,
            e.path
        );
    }
}

/// Every operation's security comes from its route's scope.
#[test]
fn operation_security_matches_scope() {
    let v2 = OpenApiDocument::generate();
    for e in route_registry().iter().filter(|e| !e.root) {
        let o = op(&v2, e.method, e.path).expect("operation exists");
        let got = serde_json::to_value(&o.security).expect("serializes");
        let want = match e.scope {
            RouteScope::Public => serde_json::json!([]),
            RouteScope::Required(s) => serde_json::json!([{"Bearer": [s]}]),
            RouteScope::Authenticated => serde_json::json!([{"Bearer": []}]),
        };
        assert_eq!(got, want, "security mismatch for {} {}", e.method, e.path);
    }
}

/// No hand-written operation lacks a route.
#[test]
fn no_phantom_operations() {
    assert_eq!(OpenApiDocument::phantom_operations(), Vec::<String>::new());
}

/// operationIds are unique within each document.
#[test]
fn operation_ids_are_unique() {
    {
        let doc = OpenApiDocument::generate();
        let mut seen = std::collections::BTreeSet::new();
        for o in all_ops(&doc) {
            assert!(
                seen.insert(o.operation_id.clone()),
                "duplicate operationId {}",
                o.operation_id
            );
        }
    }
}

/// `x-tantra-max-body-bytes` equals the registry body limit.
#[test]
fn max_body_bytes_matches_registry() {
    let v2 = OpenApiDocument::generate();
    for e in route_registry().iter().filter(|e| !e.root) {
        let o = op(&v2, e.method, e.path).expect("operation exists");
        assert_eq!(
            o.max_body_bytes, e.body_limit,
            "body cap {} {}",
            e.method, e.path
        );
    }
}

/// Regenerates `schema/openapi.v2.json`; run with `-- --ignored write_static_artifact`.
#[test]
#[ignore = "writes schema/openapi.v2.json"]
fn write_static_artifact() {
    let path = concat!(env!("CARGO_MANIFEST_DIR"), "/schema/openapi.v2.json");
    std::fs::write(path, OpenApiDocument::v2_json()).expect("write artifact");
}

/// The gap's listed wire models are registered as component schemas.
#[test]
fn wire_schemas_are_registered() {
    let doc = OpenApiDocument::generate();
    for name in [
        "ErrorDetail",
        "Profile",
        "QuoteTick",
        "TradingState",
        "StrategyLoopRequest",
        "StrategyLoopResponse",
        "StrategySweepRequest",
        "StrategySweepResponse",
        "ExpiryHedgeRequest",
        "ExpiryHedgeResponse",
        "OverlaySceneDto",
        "ChatThreadDto",
        "ChatThreadsListDto",
        "ChatThreadMessageDto",
        "ChatThreadDetailDto",
        "CreateChatThreadRequest",
        "PatchChatThreadRequest",
        "DeleteChatThreadResponse",
        "OptionsChainResponse",
        "OptionChainRowDto",
        "OptionLegSnapshotDto",
        "OptionExpiryDto",
        "OptionChainSource",
        "UniversesResponse",
        "UniverseSummaryDto",
        "UniverseDetailResponse",
        "UniverseMemberDto",
        "ScreenerQuery",
        "ScreenerResponse",
        "ScreenerResultRow",
        "BacktestMetrics",
        "BacktestEquityPoint",
        "PortfolioRebalanceRequest",
        "PortfolioRebalanceResponse",
        "RebalanceLegDto",
        "RebalanceTargetDto",
        "TradingStateRequest",
        "TradingStateResponse",
        "TradingStateChange",
    ] {
        assert!(
            doc.components.schemas.contains_key(name),
            "missing component schema {name}"
        );
    }
}

#[test]
fn put_trading_state_request_schema_exposes_override_limit_halt() {
    let doc = serde_json::to_value(OpenApiDocument::generate()).expect("serialize");
    let req_schema = &doc["paths"]["/trading-state"]["put"]["requestBody"]["content"]["application/json"]
        ["schema"];
    let props = &req_schema["properties"];
    assert!(
        props.get("override_limit_halt").is_some(),
        "PUT /trading-state requestBody schema missing override_limit_halt: {req_schema}"
    );
    assert!(
        doc["components"]["schemas"]["TradingStateRequest"]["properties"]
            .get("override_limit_halt")
            .is_some(),
        "components.schemas.TradingStateRequest missing override_limit_halt"
    );
}

/// The checked-in static artifact matches the generated v2 document
/// (compared as JSON values, so formatting differences are tolerated).
#[test]
fn static_artifact_is_current() {
    let artifact_path = concat!(env!("CARGO_MANIFEST_DIR"), "/schema/openapi.v2.json");
    let artifact = std::fs::read_to_string(artifact_path)
        .unwrap_or_else(|e| panic!("failed to read {artifact_path}: {e}"));
    let artifact_value: serde_json::Value = serde_json::from_str(&artifact)
        .unwrap_or_else(|e| panic!("artifact is not valid JSON: {e}"));
    let generated = serde_json::to_value(OpenApiDocument::generate())
        .expect("generated document serializes to JSON");
    assert_eq!(
        artifact_value, generated,
        "static artifact is stale; regenerate it from OpenApiDocument::v2_json()"
    );
}

fn collect_refs(v: &serde_json::Value, out: &mut std::collections::BTreeSet<String>) {
    match v {
        serde_json::Value::Object(m) => {
            for (k, val) in m {
                if k == "$ref"
                    && let Some(s) = val.as_str()
                {
                    let name = s
                        .strip_prefix("#/definitions/")
                        .or_else(|| s.strip_prefix("#/components/schemas/"))
                        .unwrap_or(s);
                    out.insert(name.to_string());
                } else {
                    collect_refs(val, out);
                }
            }
        }
        serde_json::Value::Array(a) => a.iter().for_each(|x| collect_refs(x, out)),
        _ => {}
    }
}

#[test]
fn every_schema_ref_resolves() {
    let doc = serde_json::to_value(OpenApiDocument::generate()).expect("serialize");
    let mut refs = std::collections::BTreeSet::new();
    collect_refs(&doc, &mut refs);
    let schemas = doc["components"]["schemas"]
        .as_object()
        .expect("components.schemas");
    let missing: Vec<&String> = refs.iter().filter(|r| !schemas.contains_key(*r)).collect();
    assert!(missing.is_empty(), "dangling $ref targets: {missing:?}");
}

/// Paging and fee/equity-curve fields are visible in the component schemas.
#[test]
fn screener_backtest_and_rebalance_schemas_expose_their_fields() {
    let doc = serde_json::to_value(OpenApiDocument::generate()).unwrap();
    let schemas = &doc["components"]["schemas"];
    let props = |name: &str| schemas[name]["properties"].clone();
    assert!(props("ScreenerResponse").get("next_cursor").is_some());
    assert!(props("ScreenerQuery").get("limit").is_some());
    assert!(props("ScreenerQuery").get("cursor").is_some());
    assert!(props("BacktestMetrics").get("total_fees").is_some());
    assert!(props("BacktestMetrics").get("equity_curve").is_some());
    assert!(props("PortfolioRebalanceResponse").is_object());
    let summary = doc["paths"]["/portfolios/{id}/rebalance"]["post"]["summary"]
        .as_str()
        .unwrap();
    assert!(summary.contains("Read-only dry-run"), "{summary}");
}

/// tantra-runtime gap 0079, plan 0020: no null verbs; info.version is the spec version 2.0.0.
#[test]
fn path_items_have_no_null_methods_and_version_is_v2() {
    let doc = serde_json::to_value(OpenApiDocument::generate()).expect("serializes");
    assert_eq!(doc["info"]["version"], "2.0.0");
    let paths = doc["paths"].as_object().expect("paths object");
    for (path, item) in paths {
        for (method, op) in item.as_object().expect("path item object") {
            assert!(!op.is_null(), "{method} {path} serializes as null");
        }
    }
}

/// `"METHOD /path"` keys whose 200 response schema (or, with `include_request`, request body)
/// is the untyped `AnyValue`.
fn any_value_operations(include_request: bool) -> std::collections::BTreeSet<String> {
    let doc = serde_json::to_value(OpenApiDocument::generate()).expect("serialize");
    let mut out = std::collections::BTreeSet::new();
    for (path, item) in doc["paths"].as_object().expect("paths") {
        for (method, op) in item.as_object().expect("path item") {
            let req = &op["requestBody"];
            let res = &op["responses"]["200"];
            let req_any = include_request && req.to_string().contains("AnyValue");
            if req_any || res.to_string().contains("AnyValue") {
                out.insert(format!("{} {path}", method.to_uppercase()));
            }
        }
    }
    out
}

/// tantra-runtime gap 0079, plan 0020 wave 2a: these operations carry real typed schemas.
#[test]
fn wave_2a_operations_are_typed() {
    const TYPED: &[&str] = &[
        "POST /bars",
        "POST /bars/download",
        "GET /bars/{id}",
        "GET /depth/{id}",
        "GET /instruments/{id}",
        "GET /quotes",
        "GET /orders",
        "POST /orders",
        "POST /orders/basket",
        "GET /orders/{id}/fills",
        "POST /positions/close",
        "POST /alerts/evaluate",
        "DELETE /alerts/rules/{id}",
        "GET /approvals",
        "POST /approvals/{id}/approve",
        "POST /approvals/{id}/reject",
        "GET /block-deals",
        "GET /calendar",
        "GET /instruments/{id}/profile",
        "GET /orders/events",
        "GET /orders/{id}",
        "POST /orders/{id}/cancel",
        "GET /alerts",
        "POST /alerts",
        "DELETE /alerts/{id}",
    ];
    // Handlers with no body extractor still carry a synthesized request body; wave 2d removes
    // it, so only their responses are checked here.
    const NO_BODY: &[&str] = &[
        "POST /positions/close",
        "POST /alerts/evaluate",
        "POST /approvals/{id}/approve",
        "POST /approvals/{id}/reject",
        "POST /orders/{id}/cancel",
    ];
    let with_req = any_value_operations(true);
    let resp_only = any_value_operations(false);
    let still: Vec<&&str> = TYPED
        .iter()
        .filter(|k| {
            if NO_BODY.contains(*k) {
                resp_only.contains(**k)
            } else {
                with_req.contains(**k)
            }
        })
        .collect();
    assert!(still.is_empty(), "still AnyValue: {still:?}");
}

/// tantra-runtime gap 0079, plan 0020 wave 2b: portfolio, portfolios, profile and reports
/// operations carry real typed schemas.
#[test]
fn wave_2b_operations_are_typed() {
    const TYPED: &[&str] = &[
        "GET /portfolio/accounts",
        "GET /portfolio/holdings",
        "GET /portfolio/positions",
        "GET /portfolio/trades",
        "GET /portfolios",
        "GET /portfolios/{id}",
        "PUT /portfolios/{id}",
        "DELETE /portfolios/{id}",
        "GET /portfolios/{id}/document",
        "POST /portfolios/{id}/impact",
        "GET /portfolios/{id}/risk",
        "GET /profile",
        "PUT /profile",
        "GET /profile/layouts",
        "PUT /profile/layouts/{name}",
        "DELETE /profile/layouts/{name}",
        "GET /profile/modules",
        "PUT /profile/modules/{id}",
        "DELETE /profile/modules/{id}",
        "GET /reports/audit",
        "GET /reports/concentration",
        "GET /reports/equity-curve",
        "GET /reports/fees",
        "GET /reports/ledger",
        "GET /reports/snapshots",
        "GET /reports/tax",
        "GET /reports/wac",
    ];
    // Handlers with no body extractor carry no request schema to check.
    const NO_BODY: &[&str] = &[
        "GET /portfolio/accounts",
        "GET /portfolio/holdings",
        "GET /portfolio/positions",
        "GET /portfolio/trades",
        "GET /portfolios",
        "GET /portfolios/{id}",
        "DELETE /portfolios/{id}",
        "GET /portfolios/{id}/document",
        "GET /portfolios/{id}/risk",
        "GET /profile",
        "GET /profile/layouts",
        "DELETE /profile/layouts/{name}",
        "GET /profile/modules",
        "DELETE /profile/modules/{id}",
        "GET /reports/audit",
        "GET /reports/concentration",
        "GET /reports/equity-curve",
        "GET /reports/fees",
        "GET /reports/ledger",
        "GET /reports/snapshots",
        "GET /reports/tax",
        "GET /reports/wac",
    ];
    let with_req = any_value_operations(true);
    let resp_only = any_value_operations(false);
    let still: Vec<&&str> = TYPED
        .iter()
        .filter(|k| {
            if NO_BODY.contains(*k) {
                resp_only.contains(**k)
            } else {
                with_req.contains(**k)
            }
        })
        .collect();
    assert!(still.is_empty(), "still AnyValue: {still:?}");
}

/// tantra-runtime gap 0079, plan 0020 wave 2c: backtest, sweep, strategy, dossier, library,
/// trade-journal and meta operations carry real typed schemas. `GET /backtests/{id}/events` is
/// an SSE stream and is left for wave 2d.
#[test]
fn wave_2c_operations_are_typed() {
    const TYPED: &[&str] = &[
        "GET /backtests",
        "POST /backtests",
        "GET /backtests/{id}",
        "GET /backtests/{id}/journal",
        "GET /sweeps",
        "POST /sweeps",
        "GET /sweeps/{id}",
        "GET /sweeps/{id}/journal",
        "GET /strategies",
        "POST /strategies",
        "POST /strategies/verify",
        "GET /research/dossiers",
        "POST /research/dossiers",
        "GET /research/dossiers/{id}",
        "POST /research/dossiers/{id}/verify",
        "GET /trade-journal/accounts",
        "POST /trade-journal/accounts",
        "GET /trade-journal/calendar",
        "GET /trade-journal/compare",
        "GET /trade-journal/notes",
        "POST /trade-journal/notes",
        "GET /trade-journal/overview",
        "GET /trade-journal/trades",
        "PATCH /trade-journal/trades/{id}",
        "GET /capabilities",
        "GET /health",
        "POST /studies/indicators/compute",
        "GET /studies/library/entries",
        "GET /studies/library/entries/{id}",
        "POST /studies/signal-study",
    ];
    // Handlers with no body extractor carry a synthesized request body; wave 2d removes it.
    const NO_BODY: &[&str] = &["POST /research/dossiers/{id}/verify"];
    let with_req = any_value_operations(true);
    let resp_only = any_value_operations(false);
    let still: Vec<&&str> = TYPED
        .iter()
        .filter(|k| {
            if NO_BODY.contains(*k) || k.starts_with("GET ") {
                resp_only.contains(**k)
            } else {
                with_req.contains(**k)
            }
        })
        .collect();
    assert!(still.is_empty(), "still AnyValue: {still:?}");
}

/// tantra-runtime gap 0079, plan 0020 wave 2d: the whole spec is free of the untyped `AnyValue`.
#[test]
fn spec_has_no_any_value() {
    let doc = serde_json::to_string(&OpenApiDocument::generate()).expect("serialize");
    assert!(
        !doc.contains("AnyValue"),
        "AnyValue still present in the spec"
    );
    assert!(
        !OpenApiDocument::v2_json().contains("AnyValue"),
        "AnyValue still present in the v2 JSON"
    );
}

/// tantra-runtime gap 0079, plan 0020 wave 2d: no `null` operation members.
#[test]
fn spec_has_no_null_members() {
    let doc = serde_json::to_value(OpenApiDocument::generate()).expect("serialize");
    for (path, item) in doc["paths"].as_object().expect("paths") {
        for (method, op) in item.as_object().expect("path item") {
            assert!(!op.is_null(), "{method} {path} is null");
            assert!(
                !op.as_object()
                    .expect("operation")
                    .get("requestBody")
                    .is_some_and(|b| b.is_null()),
                "{method} {path} has requestBody: null"
            );
        }
    }
    assert!(!OpenApiDocument::v2_json().contains("\"requestBody\": null"));
}

/// tantra-runtime gap 0079, plan 0020 wave 2d: non-JSON transports are marked explicitly.
#[test]
fn raw_transport_routes_are_marked() {
    let doc = serde_json::to_value(OpenApiDocument::generate()).expect("serialize");
    let want = [
        ("get", "/acp", "websocket"),
        ("get", "/ws/chat", "websocket"),
        ("get", "/stream", "websocket"),
        ("post", "/mcp", "json-rpc"),
        ("delete", "/mcp", "json-rpc"),
        ("get", "/backtests/{id}/events", "sse"),
    ];
    for (method, path, kind) in want {
        assert_eq!(
            doc["paths"][path][method]["x-tantra-transport"], kind,
            "{method} {path}"
        );
    }
    let marked = doc["paths"]
        .as_object()
        .expect("paths")
        .values()
        .flat_map(|i| i.as_object().expect("item").values())
        .filter(|o| o.get("x-tantra-transport").is_some())
        .count();
    assert_eq!(
        marked,
        want.len(),
        "unexpected extra raw-transport operations"
    );
    let registry_marked = route_registry()
        .iter()
        .filter(|e| e.meta.transport.is_some())
        .count();
    assert_eq!(registry_marked, want.len());
}

/// tantra-runtime gap 0079, plan 0020 wave 2d: every JSON route declares a non-empty 200/201
/// JSON response.
#[test]
fn every_json_route_declares_its_response() {
    let doc = serde_json::to_value(OpenApiDocument::generate()).expect("serialize");
    let mut bad = Vec::new();
    for (path, item) in doc["paths"].as_object().expect("paths") {
        for (method, op) in item.as_object().expect("item") {
            if op.get("x-tantra-transport").is_some() {
                continue;
            }
            let res = &op["responses"];
            let schema = ["200", "201"]
                .iter()
                .find_map(|s| res[*s]["content"]["application/json"].get("schema"));
            match schema {
                Some(s) if s.as_object().is_some_and(|o| !o.is_empty()) => {}
                _ => bad.push(format!("{} {path}", method.to_uppercase())),
            }
        }
    }
    assert!(bad.is_empty(), "no JSON response declared: {bad:?}");
}
