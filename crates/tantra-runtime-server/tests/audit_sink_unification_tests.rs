//! Step 19 Phase 2 (plan `0029-one-audit-sink`): live execution fans out every actor audit
//! event through `AuditSink` into both `sebi_audit_ledger` and `tantra-exec-audit::AuditJournal`,
//! preserving real cancellation attribution and clean journal lock teardown.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use chrono::Utc;
use tantra_core::{
    AlgoId, Exchange, FillReport, InstrumentId, Money, OrderAck, OrderRequest, OrderSide,
    OrderStatus, OrderType, Price, PriceBand, Product, Quantity, Tick,
};
use tantra_exec_audit::{AuditEvent as JournalEvent, AuditJournal, SystemMeta};
use tantra_exec_core::{
    BrokerError, BrokerExecutor, ChannelExecutionStream, ExecutionEventSink, ExecutionStream,
    OrderSnapshot,
};
use tantra_exec_router::BrokerCostModel;
use tantra_risk::OperatorId;
use tantra_runtime_engine::actors::{
    LiveAccount, LiveExecutionConfig, MarketDataMsg, Metering, RiskMsg, Strategy, StreamFactory,
};
use tantra_runtime_persistence::{AuditLedger, Database};
use tantra_runtime_server::serve_config::{
    ServeEnv, ServeFile, ServeOverrides, load_server_file, load_server_file_at, resolve,
};
use tantra_runtime_server::{ServeConfig, prepare_server_with_database};
use tokio::sync::oneshot;
use uuid::Uuid;

const ALGO_ID: &str = "ALGO-AUDIT-01";
const ACCOUNT_ID: &str = "acct-sebi-1";

struct OneShotTickStrategy {
    algo_id: String,
    account: String,
    placed: bool,
}

#[async_trait]
impl Strategy for OneShotTickStrategy {
    fn name(&self) -> &str {
        "one_shot_tick_strategy"
    }

    fn algo_id(&self) -> &str {
        &self.algo_id
    }

    async fn on_tick(&mut self, tick: &Tick) -> Vec<OrderRequest> {
        if self.placed {
            return Vec::new();
        }
        self.placed = true;
        vec![
            OrderRequest::with_id(
                Uuid::from_u128(101),
                tick.instrument().clone(),
                OrderSide::Buy,
                OrderType::Limit(
                    tick.last_price()
                        .unwrap_or_else(|| Price::from_rupees("3750.00").unwrap()),
                ),
                Quantity::from_u64(10),
                self.algo_id.as_str(),
            )
            .with_client_id(self.account.clone()),
        ]
    }
}

#[derive(Default)]
struct ScriptedBroker {
    next_id: AtomicU64,
    cancelled: Mutex<Vec<String>>,
}

#[async_trait]
impl BrokerExecutor for ScriptedBroker {
    fn name(&self) -> &str {
        "scripted_audit"
    }

    async fn place_order(&self, req: OrderRequest) -> Result<OrderAck, BrokerError> {
        let seq = self.next_id.fetch_add(1, Ordering::SeqCst) + 1;
        Ok(OrderAck::new(
            format!("BRK-LIVE-{seq}"),
            req.client_order_id,
            OrderStatus::New,
            Utc::now(),
        ))
    }

    async fn cancel_order(&self, req: &tantra_core::CancelRequest) -> Result<(), BrokerError> {
        let order_id = req
            .order_id
            .as_ref()
            .map(|i| i.0.as_str())
            .unwrap_or_default();
        self.cancelled.lock().unwrap().push(order_id.to_string());
        Ok(())
    }

    async fn get_order_status(&self, _order_id: &str) -> Result<OrderStatus, BrokerError> {
        Ok(OrderStatus::New)
    }

    async fn fetch_order_book(&self) -> Result<Vec<OrderSnapshot>, BrokerError> {
        Ok(Vec::new())
    }
}

fn stream_factory(keep: Arc<Mutex<Vec<ExecutionEventSink>>>) -> StreamFactory {
    Arc::new(move || {
        let keep = Arc::clone(&keep);
        Box::pin(async move {
            let (stream, sink) = ChannelExecutionStream::channel(32);
            keep.lock().unwrap().push(sink);
            Ok(Box::new(stream) as Box<dyn ExecutionStream>)
        })
    })
}

fn build_serve_config(dir: &Path, journal_dir: PathBuf) -> ServeConfig {
    std::fs::create_dir_all(dir.join("catalog")).unwrap();
    let mut cfg = ServeConfig::new(dir);
    cfg.addr = "127.0.0.1:0".parse().unwrap();
    cfg.runs.journals_dir = dir.join("_journals");
    cfg.runs.profiles_dir = dir.join("_profiles");
    cfg.runs.portfolios_dir = dir.join("_portfolios");
    cfg.runs.dossiers_dir = dir.join("_dossiers");
    let risk_path = dir.join("risk.toml");
    std::fs::write(&risk_path, "[risk]\nstrictness = \"fail_closed\"\n").unwrap();
    cfg.risk.risk_config = Some(risk_path);
    cfg.audit.journal_dir = Some(journal_dir);
    cfg
}

fn build_live_config(
    db: Database,
    broker: Arc<ScriptedBroker>,
    stream: StreamFactory,
) -> LiveExecutionConfig {
    let account = LiveAccount {
        account: ACCOUNT_ID.to_string(),
        executor: broker,
        stream,
        route: tantra_runtime_server::live_routing::resilient_route_builder(
            BrokerCostModel::FlatFee { fee: 10.into() },
        ),
        product: tantra_exec_core::Product::Delivery,
        opening_cash: Money::inr(1_000_000.into()),
        metering: Metering::AlreadyApplied,
    };
    let cfg = LiveExecutionConfig::new(db, vec![account], Arc::new(Utc::now));
    assert!(
        cfg.audit_ledger.is_none(),
        "audit_ledger left None so PreparedServer wires FanOutAuditSink"
    );
    cfg
}

#[tokio::test(flavor = "multi_thread")]
async fn live_execution_fans_out_order_lifecycle_to_table_and_journal_and_reconciles() {
    let dir = tempfile::tempdir().unwrap();
    let journal_dir = dir.path().join("sebi_journal");
    let cfg = build_serve_config(dir.path(), journal_dir.clone());
    let db = Database::connect("sqlite::memory:").await.unwrap();

    let keep_streams: Arc<Mutex<Vec<ExecutionEventSink>>> = Arc::default();
    let broker = Arc::new(ScriptedBroker::default());

    let prepared = prepare_server_with_database(&cfg, Some(db.clone()))
        .await
        .unwrap();

    let inst = InstrumentId::try_new(Exchange::Nse, "TCS").unwrap();
    prepared.state().risk_engine.with(|e| {
        e.set_price_band(
            inst.clone(),
            PriceBand::try_new(
                Price::from_rupees("3500.00").unwrap(),
                Price::from_rupees("4000.00").unwrap(),
                Price::from_rupees("3750.00").unwrap(),
            )
            .unwrap(),
        );
        e.register_algo_by(
            &OperatorId::service("test"),
            &AlgoId::new(ALGO_ID),
            Utc::now(),
        );
    });

    let (handle_tx, handle_rx) = oneshot::channel();
    let broker_for_cfg = Arc::clone(&broker);
    let streams_for_cfg = Arc::clone(&keep_streams);
    let prepared = prepared
        .with_live_execution(
            || {
                Some(OneShotTickStrategy {
                    algo_id: ALGO_ID.to_string(),
                    account: ACCOUNT_ID.to_string(),
                    placed: false,
                })
            },
            move |db| build_live_config(db, broker_for_cfg, stream_factory(streams_for_cfg)),
            Duration::from_secs(5),
        )
        .unwrap()
        .with_live_execution_handle(move |handle| {
            let _ = handle_tx.send(handle);
        });

    let (bound_tx, bound_rx) = oneshot::channel();
    let (stop_tx, stop_rx) = oneshot::channel::<()>();
    let server = tokio::spawn(prepared.serve_with_shutdown(
        move |addr, _| {
            let _ = bound_tx.send(addr);
        },
        async move {
            let _ = stop_rx.await;
        },
    ));

    let _addr = bound_rx.await.expect("server bound");
    let live = handle_rx.await.expect("live execution started");

    // 1. Subscribe NSE:TCS and ingest a tick so Strategy -> Risk -> Execution places an order.
    live.market_data_sender()
        .send(MarketDataMsg::Subscribe(inst.clone()))
        .await
        .unwrap();
    let now = Utc::now();
    live.market_data_sender()
        .send(MarketDataMsg::IngestTick(Tick::Ltp {
            instrument: inst.clone(),
            price: Price::from_rupees("3750.00").unwrap(),
            volume: Quantity::from_u64(100),
            exchange_ts: now,
            receive_ts: now,
        }))
        .await
        .unwrap();

    // Poll until `broker_ack` is persisted in `sebi_audit_ledger`.
    let ledger_probe = AuditLedger::from_database(db.clone()).await.unwrap();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    let placed_order_id = loop {
        let acks = ledger_probe
            .query_by_event_type("broker_ack")
            .await
            .unwrap();
        if let Some(ack_row) = acks.first() {
            break ack_row
                .broker_order_id
                .clone()
                .expect("broker_ack carries broker_order_id");
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for broker_ack"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    };

    // 2. Cancel the placed order via live execution actor.
    live.cancel_order(&placed_order_id, ALGO_ID)
        .await
        .expect("cancel_order succeeded");

    // 3. Submit an out-of-band order that RiskActor refuses (`risk_refusal` + `risk_breach`).
    let bad_req = OrderRequest::with_id(
        Uuid::from_u128(102),
        inst.clone(),
        OrderSide::Buy,
        OrderType::Limit(Price::from_rupees("4500.00").unwrap()),
        Quantity::from_u64(10),
        ALGO_ID,
    )
    .with_client_id(ACCOUNT_ID);
    let (eval_tx, eval_rx) = oneshot::channel();
    live.risk_sender()
        .send(RiskMsg::EvaluateOrder {
            request: bad_req,
            now: Utc::now(),
            reply_to: eval_tx,
        })
        .await
        .unwrap();
    assert!(
        eval_rx.await.unwrap().is_err(),
        "out-of-band order must fail"
    );

    // 4. Record an execution fill report through RiskActor.
    let fill = FillReport {
        product: Product::Delivery,
        fill_id: "FILL-AUDIT-101".to_string(),
        order_id: placed_order_id.clone(),
        client_order_id: Uuid::from_u128(101).into(),
        instrument: inst.clone(),
        side: OrderSide::Buy,
        price: Price::from_rupees("3750.00").unwrap(),
        quantity: Quantity::from_u64(10),
        algo_id: ALGO_ID.into(),
        timestamp: Utc::now(),
        correlation_id: Some(Uuid::new_v4()),
        client_id: Some(ACCOUNT_ID.to_string()),
        account_id: None,
        fee: Money::zero_inr(),
        fee_breakdown: None,
        trace_context: None,
    };
    live.risk_sender()
        .send(RiskMsg::RecordFill(fill))
        .await
        .unwrap();

    // Wait until all 6 rows (order_attempt, broker_ack, cancellation, risk_refusal, risk_breach, fill) land.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        if ledger_probe.count().await.unwrap() >= 6 {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for all 6 audit rows"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    // Drop our handle and shut down the server cleanly.
    drop(live);
    stop_tx.send(()).unwrap();
    let outcome = tokio::time::timeout(Duration::from_secs(15), server)
        .await
        .expect("server stopped in time")
        .unwrap()
        .unwrap();
    assert_eq!(outcome.live_shutdown_error, None);

    // 5. Verify SQLite/DB `sebi_audit_ledger` chain and records.
    let ledger = AuditLedger::from_database(db).await.unwrap();
    let all_rows = ledger.query_all().await.unwrap();
    assert_eq!(all_rows.len(), 6);
    assert_eq!(ledger.verify_chain().await.unwrap(), 6);

    // 6. Re-open `AuditJournal` (proving `.journal.lock` was released cleanly on shutdown)
    // and verify its hash chain.
    let journal =
        AuditJournal::open(&journal_dir, SystemMeta::default()).expect("journal lock released");
    journal.verify().expect("journal hash chain valid");
    let journal_records = journal.records().unwrap();

    // `risk_breach` is skipped by JournalAuditSink on purpose; the 5 order events must match 1-to-1.
    let table_order_rows: Vec<_> = all_rows
        .iter()
        .filter(|r| r.event_type != "risk_breach" && r.event_type != "fill_estimated")
        .collect();
    assert_eq!(table_order_rows.len(), 5);
    assert_eq!(journal_records.len(), 5);

    for (row, jrec) in table_order_rows.iter().zip(journal_records.iter()) {
        let expected_journal_event = match row.event_type.as_str() {
            "order_attempt" | "broker_ack" => JournalEvent::Placed,
            "cancellation" => JournalEvent::Cancelled,
            "risk_refusal" => JournalEvent::Rejected,
            "fill" => JournalEvent::Filled,
            other => panic!("unexpected table event_type: {other}"),
        };
        assert_eq!(
            jrec.event, expected_journal_event,
            "event mismatch for {}",
            row.event_type
        );
        assert_eq!(row.algo_id, jrec.algo_id);
        assert_eq!(row.client_id, jrec.client_account_id);
        assert_eq!(row.client_order_id, jrec.client_order_id.to_string());
        assert_eq!(row.broker_order_id, jrec.exchange_order_id);

        let payload: serde_json::Value = serde_json::from_str(&jrec.raw_payload).unwrap();
        assert_eq!(payload["kind"].as_str(), Some(row.event_type.as_str()));
        assert_eq!(payload["instrument"].as_str(), Some("NSE:TCS"));
    }

    // 7. Explicitly assert the cancellation record carries real attribution (never "default"/"unknown").
    let cancels = ledger.query_by_event_type("cancellation").await.unwrap();
    assert_eq!(cancels.len(), 1);
    assert_eq!(cancels[0].client_id, ACCOUNT_ID);
    assert_ne!(cancels[0].client_id, "default");
    assert_eq!(cancels[0].instrument, "NSE:TCS");
    assert_ne!(cancels[0].instrument, "unknown");
    assert_eq!(cancels[0].client_order_id, Uuid::from_u128(101).to_string());
    assert_eq!(
        cancels[0].broker_order_id.as_deref(),
        Some(placed_order_id.as_str())
    );
}

#[test]
fn tantra_jsonc_audit_journal_dir_resolves_relative_and_flag_overrides() {
    let tmp = tempfile::tempdir().unwrap();
    let cfg_dir = tmp.path().join("etc/tantra");
    std::fs::create_dir_all(&cfg_dir).unwrap();
    let cfg_path = cfg_dir.join("tantra.jsonc");
    std::fs::write(
        &cfg_path,
        r#"{
            // Server block with relative audit.journal_dir
            "server": {
                "audit": {
                    "journal_dir": "state/sebi-audit"
                }
            }
        }"#,
    )
    .unwrap();

    // 1. Direct file load resolves relative `audit.journal_dir` against the config file's directory.
    let loaded = load_server_file_at(&cfg_path)
        .unwrap()
        .expect("server block present");
    let resolved = resolve(
        Some(loaded.clone()),
        &ServeEnv::default(),
        &ServeOverrides::default(),
    )
    .unwrap();
    assert_eq!(
        resolved.audit.journal_dir,
        Some(cfg_dir.join("state/sebi-audit"))
    );

    // 2. `ServeOverrides::audit_journal_dir` (`--audit-journal-dir`) overrides the file value.
    let flag_dir = tmp.path().join("override/audit-wal");
    let overrides = ServeOverrides {
        audit_journal_dir: Some(flag_dir.clone()),
        ..ServeOverrides::default()
    };
    let resolved_override = resolve(Some(loaded), &ServeEnv::default(), &overrides).unwrap();
    assert_eq!(resolved_override.audit.journal_dir, Some(flag_dir));

    // 3. Project `tantra.jsonc` wins over user `tantra.jsonc` on `ServeFile::over`, and unknown keys fail.
    let home = tmp.path().join("home");
    let user_dir = home.join("tantra");
    let proj_dir = tmp.path().join("project");
    std::fs::create_dir_all(&user_dir).unwrap();
    std::fs::create_dir_all(&proj_dir).unwrap();
    std::fs::write(
        user_dir.join("tantra.jsonc"),
        r#"{ "server": { "audit": { "journal_dir": "user-audit" } } }"#,
    )
    .unwrap();
    std::fs::write(
        proj_dir.join("tantra.jsonc"),
        r#"{ "server": { "audit": { "journal_dir": "proj-audit" } } }"#,
    )
    .unwrap();
    let merged = load_server_file(&proj_dir, &|k| {
        (k == "XDG_CONFIG_HOME").then(|| home.to_string_lossy().to_string())
    })
    .unwrap()
    .unwrap();
    let merged_cfg = resolve(
        Some(merged),
        &ServeEnv::default(),
        &ServeOverrides::default(),
    )
    .unwrap();
    assert_eq!(
        merged_cfg.audit.journal_dir,
        Some(proj_dir.join("proj-audit"))
    );

    let bad: serde_json::Value =
        serde_json::from_str(r#"{"audit":{"unknown_field":"nope"}}"#).unwrap();
    assert!(ServeFile::from_value(bad, &cfg_path, &cfg_dir).is_err());
}
