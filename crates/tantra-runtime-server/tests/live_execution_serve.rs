//! Gap 0053: live execution runs beside the REST server on the same risk engine.

use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use tantra_core::{Money, OrderAck, OrderRequest, OrderStatus, Tick};
use tantra_exec_core::{
    BrokerError, BrokerExecutor, ChannelExecutionStream, ExecutionEventSink, ExecutionStream,
    OrderSnapshot, Product,
};
use tantra_exec_router::BrokerCostModel;
use tantra_risk::GlobalState;
use tantra_runtime_engine::actors::{
    LiveAccount, LiveExecutionConfig, Metering, Strategy, StreamFactory,
};
use tantra_runtime_persistence::Database;
use tantra_runtime_server::{PreparedServer, ServeConfig, prepare_server_with_database};
use tokio::sync::oneshot;

struct Idle;

#[async_trait]
impl Strategy for Idle {
    fn name(&self) -> &str {
        "idle"
    }
    fn algo_id(&self) -> &str {
        "ALGO-1"
    }
    async fn on_tick(&mut self, _tick: &Tick) -> Vec<OrderRequest> {
        Vec::new()
    }
}

/// Broker with an empty order book that can fail.
#[derive(Default)]
struct Broker {
    book_error: AtomicBool,
}

#[async_trait]
impl BrokerExecutor for Broker {
    fn name(&self) -> &str {
        "scripted"
    }
    async fn place_order(&self, _req: OrderRequest) -> Result<OrderAck, BrokerError> {
        Err(BrokerError::InvalidRequest("no orders in this test".into()))
    }
    async fn cancel_order(&self, _req: &tantra_core::CancelRequest) -> Result<(), BrokerError> {
        Ok(())
    }
    async fn get_order_status(&self, _order_id: &str) -> Result<OrderStatus, BrokerError> {
        Ok(OrderStatus::New)
    }
    async fn fetch_order_book(&self) -> Result<Vec<OrderSnapshot>, BrokerError> {
        if self.book_error.load(Ordering::SeqCst) {
            return Err(BrokerError::Transport("book unavailable".into()));
        }
        Ok(Vec::new())
    }
}

/// Streams stay open while `keep` holds; every factory call after the first fails.
fn streams(keep: Arc<std::sync::Mutex<Vec<ExecutionEventSink>>>) -> StreamFactory {
    let used = Arc::new(AtomicBool::new(false));
    Arc::new(move || {
        let (keep, used) = (Arc::clone(&keep), Arc::clone(&used));
        Box::pin(async move {
            if used.swap(true, Ordering::SeqCst) {
                return Err(BrokerError::Transport("stream refused".into()));
            }
            let (stream, sink) = ChannelExecutionStream::channel(8);
            keep.lock().unwrap().push(sink);
            Ok(Box::new(stream) as Box<dyn ExecutionStream>)
        })
    })
}

fn live_config(db: Database, broker: Arc<Broker>, stream: StreamFactory) -> LiveExecutionConfig {
    let account = LiveAccount {
        account: "acct-a".into(),
        executor: broker,
        stream,
        route: tantra_runtime_server::live_routing::resilient_route_builder(
            BrokerCostModel::FlatFee { fee: 10.into() },
        ),
        product: Product::Delivery,
        opening_cash: Money::inr(1_000_000.into()),
        metering: Metering::AlreadyApplied,
    };
    let mut c = LiveExecutionConfig::new(db, vec![account], Arc::new(chrono::Utc::now));
    c.policy.max_restarts = 2;
    c.policy.backoff_initial = Duration::from_millis(10);
    c.policy.backoff_max = Duration::from_millis(20);
    c
}

/// Server config over an empty lakehouse; `strict` writes a fail-closed risk file.
fn serve_config(dir: &Path, strict: bool) -> ServeConfig {
    std::fs::create_dir_all(dir.join("catalog")).unwrap();
    let mut cfg = ServeConfig::new(dir);
    cfg.addr = "127.0.0.1:0".parse().unwrap();
    cfg.runs.journals_dir = dir.join("_journals");
    cfg.runs.profiles_dir = dir.join("_profiles");
    cfg.runs.portfolios_dir = dir.join("_portfolios");
    cfg.runs.dossiers_dir = dir.join("_dossiers");
    if strict {
        let path = dir.join("risk.toml");
        std::fs::write(&path, "[risk]\nstrictness = \"fail_closed\"\n").unwrap();
        cfg.risk.risk_config = Some(path);
    }
    cfg
}

async fn memory_db() -> Database {
    Database::connect("sqlite::memory:").await.unwrap()
}

fn error_text(r: anyhow::Result<PreparedServer>) -> String {
    format!("{:#}", r.err().expect("must be refused"))
}

#[tokio::test(flavor = "multi_thread")]
async fn live_execution_needs_a_database_and_a_fail_closed_gate() {
    let keep = Arc::default();
    let dir = tempfile::tempdir().unwrap();
    let prepared = prepare_server_with_database(&serve_config(dir.path(), true), None)
        .await
        .unwrap();
    let err = error_text(prepared.with_live_execution(
        || Some(Idle),
        |db| live_config(db, Arc::default(), streams(Arc::clone(&keep))),
        Duration::from_secs(5),
    ));
    assert!(err.contains("needs a database"), "{err}");

    let dir = tempfile::tempdir().unwrap();
    let prepared =
        prepare_server_with_database(&serve_config(dir.path(), false), Some(memory_db().await))
            .await
            .unwrap();
    let err = error_text(prepared.with_live_execution(
        || Some(Idle),
        |db| live_config(db, Arc::default(), streams(Arc::clone(&keep))),
        Duration::from_secs(5),
    ));
    assert!(err.contains("permissive"), "{err}");
}

#[tokio::test(flavor = "multi_thread")]
async fn failed_live_start_fails_the_server() {
    let dir = tempfile::tempdir().unwrap();
    let broker = Arc::new(Broker::default());
    broker.book_error.store(true, Ordering::SeqCst);
    let prepared =
        prepare_server_with_database(&serve_config(dir.path(), true), Some(memory_db().await))
            .await
            .unwrap()
            .with_live_execution(
                || Some(Idle),
                |db| live_config(db, broker, streams(Arc::default())),
                Duration::from_secs(5),
            )
            .unwrap();
    let bound = Arc::new(AtomicBool::new(false));
    let seen = Arc::clone(&bound);
    let err = tokio::time::timeout(
        Duration::from_secs(10),
        prepared.serve_with_shutdown(
            move |_, _| seen.store(true, Ordering::SeqCst),
            std::future::pending::<()>(),
        ),
    )
    .await
    .expect("must not serve")
    .unwrap_err();
    assert!(format!("{err:#}").contains("book unavailable"), "{err:#}");
    assert!(!bound.load(Ordering::SeqCst), "never announced as serving");
}

#[tokio::test(flavor = "multi_thread")]
async fn live_halt_stops_the_rest_gate_and_survives_a_restart() {
    let dir = tempfile::tempdir().unwrap();
    let db = memory_db().await;
    let cfg = serve_config(dir.path(), true);
    let keep: Arc<std::sync::Mutex<Vec<ExecutionEventSink>>> = Arc::default();
    let prepared = prepare_server_with_database(&cfg, Some(db.clone()))
        .await
        .unwrap()
        .with_live_execution(
            || Some(Idle),
            |db| live_config(db, Arc::default(), streams(Arc::clone(&keep))),
            Duration::from_secs(5),
        )
        .unwrap();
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
    let addr = bound_rx.await.expect("server bound");

    // The broker stream drops for good: live execution halts the shared engine.
    keep.lock().unwrap().clear();
    let url = format!("http://{addr}/api/v2/trading-state");
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let body = http_get(&url).await;
        if body.to_lowercase().contains("halted") {
            break;
        }
        assert!(tokio::time::Instant::now() < deadline, "not halted: {body}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    stop_tx.send(()).unwrap();
    let outcome = tokio::time::timeout(Duration::from_secs(15), server)
        .await
        .expect("stops in time")
        .unwrap()
        .unwrap();
    assert_eq!(outcome.live_shutdown_error, None);

    // The halt was saved: a new server on the same database starts halted.
    let (_, state) = prepare_server_with_database(&cfg, Some(db))
        .await
        .unwrap()
        .into_router();
    assert!(
        state
            .risk_engine
            .read(|e| matches!(e.global_state(), GlobalState::Halted { .. }))
    );
}

/// Minimal HTTP/1.1 GET returning the raw response.
async fn http_get(url: &str) -> String {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let rest = url.strip_prefix("http://").unwrap();
    let (host, path) = rest.split_once('/').unwrap();
    let mut sock = tokio::net::TcpStream::connect(host).await.unwrap();
    sock.write_all(
        format!("GET /{path} HTTP/1.1\r\nHost: {host}\r\nConnection: close\r\n\r\n").as_bytes(),
    )
    .await
    .unwrap();
    let mut out = String::new();
    sock.read_to_string(&mut out).await.unwrap();
    out
}

#[tokio::test(flavor = "multi_thread")]
async fn live_config_builder_fails_closed_on_empty_accounts_and_missing_credentials() {
    use tantra_runtime_server::{
        LiveAccountServeConfig, LiveBrokerKind, ServeLiveConfig, build_live_execution_config_with,
    };

    let db = memory_db().await;
    let empty_cfg = ServeLiveConfig {
        enabled: true,
        accounts: Vec::new(),
        ..Default::default()
    };
    let err = build_live_execution_config_with(&empty_cfg, db.clone(), &|_| None)
        .await
        .err()
        .expect("empty accounts must fail");
    assert!(err.to_string().contains("empty"), "{err}");

    let zerodha_cfg = ServeLiveConfig {
        enabled: true,
        accounts: vec![LiveAccountServeConfig {
            account: "z-acct".into(),
            broker: LiveBrokerKind::Zerodha,
            product: Product::Delivery,
            opening_cash: rust_decimal::Decimal::from(100_000),
        }],
        ..Default::default()
    };
    let err = build_live_execution_config_with(&zerodha_cfg, db.clone(), &|k| {
        (k == "TANTRA_ZERODHA_API_KEY").then(|| "k1".into())
    })
    .await
    .err()
    .expect("missing access token must fail");
    assert!(
        err.to_string().contains("TANTRA_ZERODHA_ACCESS_TOKEN"),
        "{err}"
    );

    let upstox_cfg = ServeLiveConfig {
        enabled: true,
        accounts: vec![LiveAccountServeConfig {
            account: "u-acct".into(),
            broker: LiveBrokerKind::Upstox,
            product: Product::Intraday,
            opening_cash: rust_decimal::Decimal::from(50_000),
        }],
        ..Default::default()
    };
    let err = build_live_execution_config_with(&upstox_cfg, db.clone(), &|k| {
        (k == "TANTRA_UPSTOX_API_KEY").then(|| "   ".into())
    })
    .await
    .err()
    .expect("blank api key must fail");
    assert!(err.to_string().contains("TANTRA_UPSTOX_API_KEY"), "{err}");

    let angelone_cfg = ServeLiveConfig {
        enabled: true,
        accounts: vec![LiveAccountServeConfig {
            account: "a-acct".into(),
            broker: LiveBrokerKind::AngelOne,
            product: Product::Delivery,
            opening_cash: rust_decimal::Decimal::from(75_000),
        }],
        ..Default::default()
    };
    let err = build_live_execution_config_with(&angelone_cfg, db.clone(), &|k| match k {
        "TANTRA_ANGELONE_API_KEY" => Some("ak".into()),
        "TANTRA_ANGELONE_CLIENT_CODE" => Some("cc".into()),
        "TANTRA_ANGELONE_PASSWORD" => Some("pw".into()),
        _ => None,
    })
    .await
    .err()
    .expect("missing totp secret must fail");
    assert!(
        err.to_string().contains("TANTRA_ANGELONE_TOTP_SECRET"),
        "{err}"
    );

    // _FILE precedence over direct env var builds Zerodha & Upstox LiveAccount offline.
    let dir = tempfile::tempdir().unwrap();
    let tok_file = dir.path().join("z_tok");
    std::fs::write(&tok_file, "file-token\n").unwrap();
    let tok_path = tok_file.to_string_lossy().to_string();
    let built = build_live_execution_config_with(&zerodha_cfg, db.clone(), &|k| match k {
        "TANTRA_ZERODHA_API_KEY" => Some("zk".into()),
        "TANTRA_ZERODHA_ACCESS_TOKEN_FILE" => Some(tok_path.clone()),
        "TANTRA_ZERODHA_ACCESS_TOKEN" => Some("env-token".into()),
        _ => None,
    })
    .await
    .expect("valid zerodha config builds");
    assert_eq!(built.accounts.len(), 1);
    assert_eq!(built.accounts[0].account, "z-acct");
    assert_eq!(built.accounts[0].product, Product::Delivery);
    assert_eq!(built.accounts[0].opening_cash, Money::inr(100_000.into()));
    assert!(matches!(built.accounts[0].metering, Metering::Preset));

    // prepare_server_with_database fails closed when live.enabled=true and accounts is empty.
    let srv_dir = tempfile::tempdir().unwrap();
    let mut srv_cfg = serve_config(srv_dir.path(), true);
    srv_cfg.live.enabled = true;
    let err = format!(
        "{:#}",
        prepare_server_with_database(&srv_cfg, Some(db))
            .await
            .err()
            .expect("empty live accounts must fail server prepare")
    );
    assert!(err.contains("empty"), "{err}");
}
