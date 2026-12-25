//! `/trade-journal/*` route tests.

use axum::Router;
use axum::body::Body;
use axum::http::{Request, StatusCode};
use chrono::NaiveDate;
use rust_decimal::Decimal;
use serde_json::Value;
use tantra_ledger::performance::model::{
    AccountProvenance, ClosedTrade, JournalAccountId, TradeAnnotation,
};
use tantra_ledger::performance::store::{JournalStore, StoreError, StoreLimits};
use tantra_runtime_server::{AppState, api_router_with};
use tower::util::ServiceExt;

/// A closed trade (net P&L 980 INR) with no annotation.
fn closed_trade(id: &str, exit_date: NaiveDate) -> ClosedTrade {
    let entry = tantra_core::Price::try_new("2500.00".parse::<Decimal>().unwrap()).unwrap();
    let exit = tantra_core::Price::try_new("2600.00".parse::<Decimal>().unwrap()).unwrap();
    ClosedTrade {
        trade_id: id.to_string(),
        instrument: tantra_core::InstrumentId::try_new(tantra_core::Exchange::Nse, "RELIANCE")
            .unwrap(),
        side: tantra_core::PositionSide::Long,
        quantity: tantra_core::Quantity::from_u64(10),
        entry_price: entry,
        exit_price: exit,
        realized_pnl: tantra_core::Money::inr(Decimal::from(1000)),
        fees: tantra_core::Money::inr(Decimal::from(20)),
        holding_period_days: 45,
        is_long_term: false,
        exit_date,
        duration_ms: None,
        annotation: TradeAnnotation::new(),
        account_id: None,
    }
}

fn day(m: u32, d: u32) -> NaiveDate {
    NaiveDate::from_ymd_opt(2026, m, d).unwrap()
}

fn router_with_store(store: JournalStore) -> Router {
    api_router_with(AppState::default().with_journal_store(store))
}

fn build_router() -> Router {
    let mut store = JournalStore::new();
    let acc_id = JournalAccountId::new("acc-journal-1");
    store
        .create_account(
            acc_id.clone(),
            "Journal Account 1",
            AccountProvenance::Manual,
            tantra_core::Currency::Inr,
        )
        .unwrap();

    let mut trade = closed_trade("T-1", now());
    trade.annotation = TradeAnnotation::new()
        .with_tags(vec!["breakout".into()])
        .with_rating(4)
        .with_planned_risk(tantra_core::Money::inr(Decimal::from(500)));
    store.set_closed_trade(trade);

    let state = AppState::default().with_journal_store(store);
    api_router_with(state)
}

async fn call(router: &Router, method: &str, uri: &str, body: Option<&str>) -> (StatusCode, Value) {
    let request = if let Some(b) = body {
        Request::builder()
            .method(method)
            .uri(v2(uri))
            .header("content-type", "application/json")
            .body(Body::from(b.to_string()))
            .unwrap()
    } else {
        Request::builder()
            .method(method)
            .uri(v2(uri))
            .header("content-type", "application/json")
            .body(Body::empty())
            .unwrap()
    };
    let res = router.clone().oneshot(request).await.unwrap();
    let status = res.status();
    let bytes = axum::body::to_bytes(res.into_body(), usize::MAX)
        .await
        .unwrap();
    (
        status,
        serde_json::from_slice(&bytes).unwrap_or(Value::Null),
    )
}

fn json_body(value: &Value) -> String {
    serde_json::to_string(value).unwrap()
}

#[tokio::test]
async fn trade_journal_requires_configured_store() {
    let router = api_router_with(AppState::default());
    let res = router
        .oneshot(
            Request::builder()
                .method("GET")
                .uri("/api/v2/trade-journal/accounts")
                .header("content-type", "application/json")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::SERVICE_UNAVAILABLE);
}

#[tokio::test]
async fn list_accounts() {
    let router = build_router();
    let (status, body) = call(&router, "GET", "/api/v2/trade-journal/accounts", None).await;
    assert_eq!(status, StatusCode::OK);
    let accounts = &body["data"]["accounts"];
    assert_eq!(accounts.as_array().unwrap().len(), 1);
    assert_eq!(accounts[0]["id"], "acc-journal-1");
    assert_eq!(accounts[0]["display_name"], "Journal Account 1");
}

#[tokio::test]
async fn create_account() {
    let router = build_router();
    let (status, body) = call(
        &router,
        "POST",
        "/api/v2/trade-journal/accounts",
        Some(&json_body(&serde_json::json!({
            "display_name": "New Account",
            "provenance": "Imported",
            "currency": "INR",
            "starting_balance": "50000.00"
        }))),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED);
    assert_eq!(body["data"]["display_name"], "New Account");
    assert_eq!(body["data"]["provenance"], "Imported");
    assert_eq!(body["data"]["starting_balance"], "50000.00");

    // Listing now shows two accounts.
    let (status, body) = call(&router, "GET", "/api/v2/trade-journal/accounts", None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["data"]["accounts"].as_array().unwrap().len(), 2);
}

#[tokio::test]
async fn create_account_bad_provenance() {
    let router = build_router();
    let (status, _body) = call(
        &router,
        "POST",
        "/api/v2/trade-journal/accounts",
        Some(&json_body(&serde_json::json!({
            "display_name": "X",
            "provenance": "NotAProvenance",
            "currency": "INR"
        }))),
    )
    .await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
}

#[tokio::test]
async fn list_trades() {
    let router = build_router();
    let (status, body) = call(&router, "GET", "/api/v2/trade-journal/trades", None).await;
    assert_eq!(status, StatusCode::OK);
    let trades = &body["data"]["trades"];
    assert_eq!(trades.as_array().unwrap().len(), 1);
    assert_eq!(trades[0]["trade_id"], "T-1");
    assert_eq!(trades[0]["instrument"], "NSE:RELIANCE");
    assert_eq!(trades[0]["annotation"]["rating"], 4);
    assert_eq!(trades[0]["annotation"]["tags"][0], "breakout");
    assert_eq!(trades[0]["annotation"]["planned_risk"]["amount"], "500");
    // net_pnl = 1000 realized - 20 fees = 980 (Decimal trims trailing zeros)
    assert_eq!(trades[0]["net_pnl"], "980");
}

#[tokio::test]
async fn patch_trade_annotation() {
    let router = build_router();
    let (status, body) = call(
        &router,
        "PATCH",
        "/api/v2/trade-journal/trades/T-1",
        Some(&json_body(&serde_json::json!({
            "rating": 5,
            "review": "great setup",
            "planned_risk": "600.00"
        }))),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["data"]["rating"], 5);
    assert_eq!(body["data"]["review"], "great setup");
    assert_eq!(body["data"]["planned_risk"]["amount"], "600.00");
}

#[tokio::test]
async fn overview() {
    let router = build_router();
    let (status, body) = call(&router, "GET", "/api/v2/trade-journal/overview", None).await;
    assert_eq!(status, StatusCode::OK);
    let metrics = &body["data"]["metrics"];
    assert_eq!(metrics["total_trades"], 1);
    assert_eq!(metrics["wins"], 1);
    assert_eq!(metrics["net_pnl"], "980");
    assert_eq!(metrics["trades_with_risk"], 1);
    let edge = &body["data"]["edge_score"];
    assert_eq!(edge["version"], 2); // tantra-ledger-performance EDGE_SCORE_VERSION
    // With a single trade the score is None (needs >= 5).
    assert!(edge["score"].is_null());
}

#[tokio::test]
async fn calendar() {
    let router = build_router();
    let (status, body) = call(
        &router,
        "GET",
        "/api/v2/trade-journal/calendar?month=2026-03",
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let cal = &body["data"]["calendar"];
    assert_eq!(cal["year"], 2026);
    assert_eq!(cal["month"], 3);
    let days: Vec<_> = cal["weeks"]
        .as_array()
        .unwrap()
        .iter()
        .flat_map(|w| w["days"].as_array().unwrap().iter())
        .collect();
    // March 15 should have a trade.
    let mar15 = days.iter().find(|d| d["date"] == "2026-03-15").unwrap();
    assert_eq!(mar15["trades"], 1);
    assert_eq!(mar15["net_pnl"], "980");
}

#[tokio::test]
async fn notes() {
    let router = build_router();
    // POST a note.
    let (status, _body) = call(
        &router,
        "POST",
        "/api/v2/trade-journal/notes",
        Some(&json_body(&serde_json::json!({
            "account_id": "acc-journal-1",
            "day": "2026-03-15",
            "text": "Nice setup"
        }))),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED);

    // GET the notes.
    let (status, body) = call(
        &router,
        "GET",
        "/api/v2/trade-journal/notes?account=acc-journal-1",
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let notes = &body["data"]["notes"];
    assert_eq!(notes.as_array().unwrap().len(), 1);
    assert_eq!(notes[0]["text"], "Nice setup");
    assert_eq!(notes[0]["day"], "2026-03-15");
}

#[tokio::test]
async fn compare() {
    let router = build_router();
    let (status, body) = call(
        &router,
        "GET",
        "/api/v2/trade-journal/compare?accountA=acc-journal-1&accountB=acc-journal-1",
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert!(!body["data"]["is_prior_period"].as_bool().unwrap());
    assert_eq!(body["data"]["account_a"]["account_id"], "acc-journal-1");
    assert_eq!(body["data"]["account_b"]["account_id"], "acc-journal-1");
}

#[tokio::test]
async fn compare_splits_trades_by_account() {
    let mut store = JournalStore::new();
    let booked = |id: &str, account: Option<&str>, pnl: i64| {
        let mut t = closed_trade(id, now());
        t.realized_pnl = tantra_core::Money::inr(Decimal::from(pnl));
        t.account_id = account.map(JournalAccountId::new);
        t
    };
    store.set_closed_trade(booked("A1", Some("acc-a"), 1000));
    store.set_closed_trade(booked("A2", Some("acc-a"), 500));
    store.set_closed_trade(booked("B1", Some("acc-b"), 300));
    // Stored before accounts were recorded: the caller's paper account.
    store.set_closed_trade(booked("L1", None, 100));
    let router = router_with_store(store);
    let paper = tantra_runtime_engine::exec::paper_exchange::shared_account_id_for(
        tantra_runtime_engine::portfolio::profile_store::DEFAULT_USER_ID,
    )
    .0;

    let get = |a: String, b: String| {
        let router = router.clone();
        async move {
            let uri = format!("/api/v2/trade-journal/compare?accountA={a}&accountB={b}");
            let (status, body) = call(&router, "GET", &uri, None).await;
            assert_eq!(status, StatusCode::OK);
            body
        }
    };
    let body = get("acc-a".into(), "acc-b".into()).await;
    assert_eq!(body["data"]["account_a"]["metrics"]["total_trades"], 2);
    assert_eq!(body["data"]["account_b"]["metrics"]["total_trades"], 1);
    assert_eq!(body["data"]["account_a"]["metrics"]["net_pnl"], "1460");
    assert_eq!(body["data"]["account_b"]["metrics"]["net_pnl"], "280");

    let body = get(paper, "acc-b".into()).await;
    assert_eq!(body["data"]["account_a"]["metrics"]["total_trades"], 1);
    assert_eq!(body["data"]["account_b"]["metrics"]["total_trades"], 1);
}

#[tokio::test]
async fn routes_are_not_flagged_not_implemented() {
    let router = api_router_with(AppState::default());
    let (_status, body) = call(&router, "GET", "/api/v2/capabilities", None).await;
    let flagged: Vec<String> = body["data"]["capabilities"]["not_implemented"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v.as_str().unwrap().to_owned())
        .collect();
    for route in [
        "GET /trade-journal/accounts",
        "POST /trade-journal/accounts",
        "GET /trade-journal/overview",
        "GET /trade-journal/trades",
        "PATCH /trade-journal/trades/:id",
        "GET /trade-journal/calendar",
        "GET /trade-journal/notes",
        "POST /trade-journal/notes",
        "GET /trade-journal/compare",
    ] {
        assert!(
            !flagged.contains(&route.to_string()),
            "{route} is flagged not-implemented"
        );
    }
}

/// Router over a store that is already full (one account, one annotation, one note).
fn full_router() -> Router {
    let mut store = JournalStore::with_limits(StoreLimits {
        max_accounts: Some(1),
        max_annotations: Some(1),
        max_notes: Some(1),
        max_closed_trades: Some(1),
    });
    let acc = JournalAccountId::new("acc-1");
    store
        .create_account(
            acc.clone(),
            "A",
            AccountProvenance::Manual,
            tantra_core::Currency::Inr,
        )
        .unwrap();
    store.set_closed_trade(closed_trade("T-1", now()));
    store.set_note(&acc, now(), "first").unwrap();
    api_router_with(AppState::default().with_journal_store(store))
}

#[tokio::test]
async fn full_journal_refuses_new_entries_with_conflict() {
    let router = full_router();
    let cases = [
        (
            "POST",
            "/trade-journal/accounts",
            "accounts",
            serde_json::json!({
                "display_name": "B", "provenance": "Manual", "currency": "INR",
                "starting_balance": "1"
            }),
        ),
        (
            "POST",
            "/trade-journal/notes",
            "notes",
            serde_json::json!({"account_id": "acc-1", "day": "2026-03-16", "text": "second"}),
        ),
    ];
    for (method, uri, collection, body) in cases {
        let (status, res) = call(&router, method, uri, Some(&json_body(&body))).await;
        assert_eq!(status, StatusCode::CONFLICT, "{uri}: {res}");
        let text = res.to_string();
        assert!(text.contains("journal_capacity_exceeded"), "{uri}: {text}");
        assert!(text.contains(collection), "{uri}: {text}");
    }
}

#[tokio::test]
async fn patch_unknown_trade_is_not_found() {
    let (status, _) = call(
        &full_router(),
        "PATCH",
        "/trade-journal/trades/T-2",
        Some(&json_body(&serde_json::json!({"rating": 1}))),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn full_journal_still_updates_existing_entries() {
    let router = full_router();
    let (status, _) = call(
        &router,
        "PATCH",
        "/trade-journal/trades/T-1",
        Some(&json_body(&serde_json::json!({"rating": 5}))),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let note = serde_json::json!({"account_id": "acc-1", "day": "2026-03-15", "text": "edited"});
    let (status, _) = call(
        &router,
        "POST",
        "/trade-journal/notes",
        Some(&json_body(&note)),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED);
}

#[tokio::test]
async fn note_on_unknown_account_is_still_not_found() {
    let note = serde_json::json!({"account_id": "ghost", "day": "2026-03-15", "text": "x"});
    let (status, _) = call(
        &full_router(),
        "POST",
        "/trade-journal/notes",
        Some(&json_body(&note)),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
}

async fn create_account_json(router: &Router, body: Value) -> (StatusCode, Value) {
    call(
        router,
        "POST",
        "/api/v2/trade-journal/accounts",
        Some(&json_body(&body)),
    )
    .await
}

#[tokio::test]
async fn account_without_starting_balance() {
    let router = build_router();
    let (status, body) = create_account_json(
        &router,
        serde_json::json!({"display_name": "N", "provenance": "Manual", "currency": "INR"}),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    assert!(body["data"]["starting_balance"].is_null());
}

#[tokio::test]
async fn usd_account_keeps_usd_balance() {
    let router = build_router();
    let (status, body) = create_account_json(
        &router,
        serde_json::json!({
            "display_name": "U", "provenance": "Manual", "currency": "USD",
            "starting_balance": "100.50"
        }),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    assert_eq!(body["data"]["currency"], "USD");
    assert_eq!(body["data"]["starting_balance"], "100.50");
}

#[tokio::test]
async fn bad_starting_balance_is_unprocessable() {
    let (status, _) = create_account_json(
        &build_router(),
        serde_json::json!({
            "display_name": "B", "provenance": "Manual", "currency": "INR",
            "starting_balance": "lots"
        }),
    )
    .await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
}

#[tokio::test]
async fn patch_is_visible_in_trades_and_overview() {
    let mut store = JournalStore::new();
    store.set_closed_trade(closed_trade("T-1", now()));
    let router = router_with_store(store);
    let (_, before) = call(&router, "GET", "/api/v2/trade-journal/overview", None).await;
    assert_eq!(before["data"]["metrics"]["trades_with_risk"], 0);

    let (status, _) = call(
        &router,
        "PATCH",
        "/api/v2/trade-journal/trades/T-1",
        Some(&json_body(&serde_json::json!({
            "tags": ["a", "b"], "rating": 3, "review": "ok", "planned_risk": "200"
        }))),
    )
    .await;
    assert_eq!(status, StatusCode::OK);

    let (_, body) = call(&router, "GET", "/api/v2/trade-journal/trades", None).await;
    let annotation = &body["data"]["trades"][0]["annotation"];
    assert_eq!(annotation["rating"], 3);
    assert_eq!(annotation["review"], "ok");
    assert_eq!(annotation["tags"], serde_json::json!(["a", "b"]));
    assert_eq!(annotation["planned_risk"]["amount"], "200");
    let (_, after) = call(&router, "GET", "/api/v2/trade-journal/overview", None).await;
    assert_eq!(after["data"]["metrics"]["trades_with_risk"], 1);
}

#[tokio::test]
async fn patch_unknown_trade_404_and_rating_range_422() {
    let router = build_router();
    let (status, _) = call(
        &router,
        "PATCH",
        "/api/v2/trade-journal/trades/NOPE",
        Some(&json_body(&serde_json::json!({"rating": 3}))),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    for rating in [0, 6] {
        let (status, _) = call(
            &router,
            "PATCH",
            "/api/v2/trade-journal/trades/T-1",
            Some(&json_body(&serde_json::json!({"rating": rating}))),
        )
        .await;
        assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "rating {rating}");
    }
}

fn cursor_router() -> Router {
    let mut store = JournalStore::new();
    // Id order (A < B < C) differs from exit-date order (B, A, C).
    store.set_closed_trade(closed_trade("T-B", day(3, 10)));
    store.set_closed_trade(closed_trade("T-A", day(3, 11)));
    store.set_closed_trade(closed_trade("T-C", day(3, 12)));
    router_with_store(store)
}

#[tokio::test]
async fn cursor_pagination_returns_each_trade_once_in_date_order() {
    let router = cursor_router();
    let mut seen = Vec::new();
    let mut uri = "/api/v2/trade-journal/trades?limit=1".to_string();
    for _ in 0..5 {
        let (status, body) = call(&router, "GET", &uri, None).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        for t in body["data"]["trades"].as_array().unwrap() {
            seen.push(t["trade_id"].as_str().unwrap().to_string());
        }
        match body["data"]["next_cursor"].as_str() {
            Some(c) => uri = format!("/api/v2/trade-journal/trades?limit=1&cursor={c}"),
            None => break,
        }
    }
    assert_eq!(seen, ["T-B", "T-A", "T-C"]);
}

#[tokio::test]
async fn unknown_cursor_is_unprocessable() {
    let (status, _) = call(
        &cursor_router(),
        "GET",
        "/api/v2/trade-journal/trades?cursor=ghost",
        None,
    )
    .await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
}

#[tokio::test]
async fn limit_zero_does_not_panic() {
    let (status, body) = call(
        &cursor_router(),
        "GET",
        "/api/v2/trade-journal/trades?limit=0",
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["data"]["trades"].as_array().unwrap().len(), 1);
}

#[tokio::test]
async fn notes_for_unknown_account_is_empty() {
    let (status, body) = call(
        &build_router(),
        "GET",
        "/api/v2/trade-journal/notes?account=ghost",
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert!(body["data"]["notes"].as_array().unwrap().is_empty());
}

#[tokio::test]
async fn sql_repository_behaves_like_the_in_memory_store() {
    let db = tantra_runtime_persistence::Database::connect("sqlite::memory:")
        .await
        .unwrap();
    tantra_runtime_persistence::migrate(&db).await.unwrap();
    let repo = std::sync::Arc::new(tantra_runtime_persistence::SqlxTradeJournalStore::new(&db));
    let owner = tantra_runtime_engine::portfolio::profile_store::DEFAULT_USER_ID;
    assert!(
        tantra_runtime_persistence::TradeJournalRepository::record_closed_trade(
            repo.as_ref(),
            owner,
            &closed_trade("T-1", day(3, 15)),
        )
        .await
        .unwrap()
    );
    let router = api_router_with(AppState::default().with_journal_repository(repo));

    let (status, body) = create_account_json(
        &router,
        serde_json::json!({"display_name": "S", "provenance": "Manual", "currency": "USD",
            "starting_balance": "10"}),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    assert_eq!(body["data"]["starting_balance"], "10");
    let account_id = body["data"]["id"].as_str().unwrap().to_string();

    let (status, _) = call(
        &router,
        "PATCH",
        "/api/v2/trade-journal/trades/T-1",
        Some(&json_body(
            &serde_json::json!({"rating": 5, "planned_risk": "100"}),
        )),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let (status, _) = call(
        &router,
        "PATCH",
        "/api/v2/trade-journal/trades/NOPE",
        Some(&json_body(&serde_json::json!({"rating": 5}))),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);

    let (_, body) = call(&router, "GET", "/api/v2/trade-journal/trades", None).await;
    assert_eq!(body["data"]["trades"][0]["annotation"]["rating"], 5);
    assert_eq!(
        body["data"]["trades"][0]["annotation"]["planned_risk"]["amount"],
        "100"
    );

    let (status, _) = call(
        &router,
        "POST",
        "/api/v2/trade-journal/notes",
        Some(&json_body(&serde_json::json!({
            "account_id": account_id, "day": "2026-03-15", "text": "hi"
        }))),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED);
    let (_, body) = call(
        &router,
        "GET",
        &format!("/api/v2/trade-journal/notes?account={account_id}"),
        None,
    )
    .await;
    assert_eq!(body["data"]["notes"][0]["text"], "hi");
    let (_, body) = call(&router, "GET", "/api/v2/trade-journal/accounts", None).await;
    assert_eq!(body["data"]["accounts"].as_array().unwrap().len(), 1);
}

#[test]
fn store_test_helpers() {
    // Exercise the store helpers used by the handlers directly.
    let mut store = JournalStore::new();
    assert_eq!(store.closed_trade_count(), 0);
    assert!(
        store
            .create_account(
                JournalAccountId::new("a"),
                "A",
                AccountProvenance::Manual,
                tantra_core::Currency::Inr,
            )
            .is_ok()
    );
    assert_eq!(
        store
            .create_account(
                JournalAccountId::new("a"),
                "B",
                AccountProvenance::Manual,
                tantra_core::Currency::Inr,
            )
            .unwrap_err(),
        StoreError::AccountAlreadyExists(JournalAccountId::new("a"))
    );
    assert!(
        store
            .set_note(&JournalAccountId::new("ghost"), now(), "x")
            .is_err()
    );
    assert_eq!(store.account_count(), 1);
}

fn now() -> NaiveDate {
    NaiveDate::from_ymd_opt(2026, 3, 15).unwrap()
}

fn v2(uri: &str) -> String {
    if uri.starts_with("/api/") {
        uri.to_string()
    } else {
        format!("/api/v2{uri}")
    }
}
