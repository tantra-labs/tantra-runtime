mod support;

use chrono::Utc;
use tantra_core::{
    Exchange, FillReport, InstrumentId, Money, OrderAck, OrderRequest, OrderSide, OrderStatus,
    OrderType, Price, Quantity,
};
use tantra_runtime_persistence::SqliteAuditLedger;

#[tokio::test]
async fn test_sqlite_sebi_audit_ledger_lifecycle() {
    let ledger = SqliteAuditLedger::from_database(support::test_db().await)
        .await
        .expect("audit ledger creation failed");

    let algo_id = "algo-sebi-test-01";
    let client_id = "client-retail-99";
    let inst = InstrumentId::try_new(Exchange::Nse, "RELIANCE").unwrap();
    let req = OrderRequest::with_id(
        tantra_core::uuid::Uuid::from_u128(1),
        inst.clone(),
        OrderSide::Buy,
        OrderType::Limit(Price::from_rupees("2850.50").unwrap()),
        Quantity::from_u64(100),
        algo_id,
    )
    .with_client_id(client_id);
    let correlation_id = req.correlation_id();

    // 1. Record Order Attempt
    let attempt_id = ledger.record_order_attempt(&req).await.unwrap();
    assert!(attempt_id > 0);

    // 2. Record Pre-Trade Risk Refusal
    let refusal_id = ledger
        .record_risk_refusal(&req, "SEBI OTR threshold breached: 52.5 > 50.0", 42)
        .await
        .unwrap();
    assert!(refusal_id > attempt_id);

    // 3. Record Broker Ack
    let ack = OrderAck {
        order_id: "BRK-ORDER-999".to_string(),
        client_order_id: req.client_order_id,
        exchange_order_id: Some("EX-NSE-888".to_string()),
        status: OrderStatus::New,
        timestamp: Utc::now(),
        correlation_id: Some(correlation_id),
        client_id: Some(client_id.to_string()),
        trace_context: None,
    };
    let ack_id = ledger.record_broker_ack(&req, &ack, 1250).await.unwrap();
    assert!(ack_id > refusal_id);

    // 4. Record Modification
    let mod_id = ledger
        .record_modification(
            algo_id,
            client_id,
            correlation_id,
            &ack.order_id,
            "NSE:RELIANCE",
            Some(Price::from_rupees("2855.00").unwrap()),
            Quantity::from_u64(100),
            310,
        )
        .await
        .unwrap();
    assert!(mod_id > ack_id);

    // 5. Record Cancellation
    let cancel_id = ledger
        .record_cancellation(
            algo_id,
            client_id,
            correlation_id,
            &ack.order_id,
            "NSE:RELIANCE",
            "User requested cancel",
            250,
        )
        .await
        .unwrap();
    assert!(cancel_id > mod_id);

    // 6. Record Fill
    let fill = FillReport {
        product: tantra_core::Product::Delivery,
        fill_id: "FILL-111".to_string(),
        order_id: ack.order_id.clone(),
        client_order_id: req.client_order_id,
        instrument: inst,
        side: OrderSide::Buy,
        price: Price::from_rupees("2850.50").unwrap(),
        quantity: Quantity::from_u64(100),
        algo_id: algo_id.into(),
        timestamp: Utc::now(),
        correlation_id: Some(correlation_id),
        client_id: Some(client_id.to_string()),
        account_id: None,
        fee: Money::zero_inr(),
        fee_breakdown: None,
        trace_context: None,
    };
    let fill_record_id = ledger.record_fill(&fill).await.unwrap();
    assert!(fill_record_id > cancel_id);

    // 7. Verification: count total records
    let count = ledger.count().await.unwrap();
    assert_eq!(count, 6);

    // 8. Query by algo_id
    let algo_records = ledger.query_by_algo_id(algo_id).await.unwrap();
    assert_eq!(algo_records.len(), 6);
    assert_eq!(algo_records[0].event_type, "order_attempt");
    assert_eq!(algo_records[1].event_type, "risk_refusal");
    assert_eq!(
        algo_records[1].refusal_reason.as_deref(),
        Some("SEBI OTR threshold breached: 52.5 > 50.0")
    );
    assert_eq!(algo_records[1].latency_us, Some(42));
    assert_eq!(algo_records[2].event_type, "broker_ack");
    assert_eq!(algo_records[2].latency_us, Some(1250));

    // 9. Query by correlation_id
    let corr_records = ledger
        .query_by_correlation_id(&correlation_id.to_string())
        .await
        .unwrap();
    assert_eq!(corr_records.len(), 6);

    // 10. Query by event_type
    let fills = ledger.query_by_event_type("fill").await.unwrap();
    assert_eq!(fills.len(), 1);
    assert_eq!(fills[0].price.as_deref(), Some("2850.50"));

    // 11. Export NDJSON
    let mut buffer = Vec::new();
    let exported = ledger.export_ndjson(&mut buffer).await.unwrap();
    assert_eq!(exported, 6);
    let ndjson_str = String::from_utf8(buffer).unwrap();
    let lines: Vec<&str> = ndjson_str.trim().split('\n').collect();
    assert_eq!(lines.len(), 6);
}

use tantra_runtime_persistence::{AuditError, Database, GENESIS_HASH};

fn sample_request(n: u128) -> OrderRequest {
    OrderRequest::with_id(
        tantra_core::uuid::Uuid::from_u128(n),
        InstrumentId::try_new(Exchange::Nse, "TCS").unwrap(),
        OrderSide::Buy,
        OrderType::Market,
        Quantity::from_u64(1),
        "algo-chain",
    )
    .with_client_id("client-chain")
}

async fn seeded_ledger() -> SqliteAuditLedger {
    let ledger = SqliteAuditLedger::from_database(support::test_db().await)
        .await
        .unwrap();
    for n in 1..=3 {
        ledger
            .record_order_attempt(&sample_request(n))
            .await
            .unwrap();
    }
    ledger
}

#[tokio::test]
async fn chain_links_rows_and_verifies() {
    let ledger = seeded_ledger().await;
    let rows = ledger.query_all().await.unwrap();
    assert_eq!(rows[0].prev_hash, GENESIS_HASH);
    assert_eq!(rows[1].prev_hash, rows[0].row_hash);
    assert_eq!(rows[2].prev_hash, rows[1].row_hash);
    assert_eq!(ledger.verify_chain().await.unwrap(), 3);
}

async fn exec(ledger: &SqliteAuditLedger, sql: &str) -> Result<(), String> {
    match ledger.database() {
        Database::Sqlite(p) => sqlx::query(sql).execute(p).await.map(|_| ()),
        Database::Postgres(p) => sqlx::query(sql).execute(p).await.map(|_| ()),
    }
    .map_err(|e| e.to_string())
}

/// Drop the trigger guarding `op` ("update" or "delete"); PostgreSQL has one trigger for both.
async fn drop_trigger(ledger: &SqliteAuditLedger, op: &str) {
    let sql = match ledger.database() {
        Database::Sqlite(_) => format!("DROP TRIGGER sebi_audit_ledger_no_{op}"),
        Database::Postgres(_) => {
            "DROP TRIGGER sebi_audit_ledger_no_mutation ON sebi_audit_ledger".to_string()
        }
    };
    exec(ledger, &sql).await.unwrap();
}

#[tokio::test]
async fn update_and_delete_are_rejected_by_triggers() {
    let ledger = seeded_ledger().await;
    let upd = exec(
        &ledger,
        "UPDATE sebi_audit_ledger SET status = 'x' WHERE id = 1",
    )
    .await;
    assert!(upd.unwrap_err().contains("append-only"));
    let del = exec(&ledger, "DELETE FROM sebi_audit_ledger WHERE id = 1").await;
    assert!(del.unwrap_err().contains("append-only"));
    assert_eq!(ledger.verify_chain().await.unwrap(), 3);
}

#[tokio::test]
async fn tampered_row_is_detected() {
    let ledger = seeded_ledger().await;
    // A privileged attacker bypasses the trigger; the chain must still expose the edit.
    drop_trigger(&ledger, "update").await;
    exec(
        &ledger,
        "UPDATE sebi_audit_ledger SET quantity = '999' WHERE id = 2",
    )
    .await
    .unwrap();
    match ledger.verify_chain().await.unwrap_err() {
        AuditError::ChainBroken { id, .. } => assert_eq!(id, 2),
        other => panic!("unexpected {other:?}"),
    }
}

#[tokio::test]
async fn removed_row_is_detected() {
    let ledger = seeded_ledger().await;
    drop_trigger(&ledger, "delete").await;
    exec(&ledger, "DELETE FROM sebi_audit_ledger WHERE id = 2")
        .await
        .unwrap();
    match ledger.verify_chain().await.unwrap_err() {
        AuditError::ChainBroken { id, .. } => assert_eq!(id, 3),
        other => panic!("unexpected {other:?}"),
    }
}

#[tokio::test]
async fn audit_sink_dispatches_all_variants_and_export_csv_escapes_fields() {
    use chrono::TimeZone;
    use tantra_exec_core::audit::{AuditEvent, AuditSink, RiskBreachEvent};
    use uuid::Uuid;

    let ledger = SqliteAuditLedger::from_database(support::test_db().await)
        .await
        .unwrap();
    let sink: &dyn AuditSink = &ledger;

    let inst = InstrumentId::try_new(Exchange::Nse, "INFY").unwrap();
    let cid = Uuid::from_u128(42);
    let mut req = OrderRequest::with_id(
        cid,
        inst.clone(),
        OrderSide::Buy,
        OrderType::Limit(Price::from_rupees("1500.25").unwrap()),
        Quantity::from_u64(10),
        "ALGO-SINK",
    )
    .with_client_id("acct-sink");
    req.tag = Some("note,with,\"quotes\"".to_string());

    let t1 = Utc.with_ymd_and_hms(2026, 5, 1, 9, 15, 1).unwrap();
    let t2 = Utc.with_ymd_and_hms(2026, 5, 1, 9, 15, 2).unwrap();
    let t3 = Utc.with_ymd_and_hms(2026, 5, 1, 9, 15, 3).unwrap();
    let t4 = Utc.with_ymd_and_hms(2026, 5, 1, 9, 15, 4).unwrap();
    let t5 = Utc.with_ymd_and_hms(2026, 5, 1, 9, 15, 5).unwrap();
    let t6 = Utc.with_ymd_and_hms(2026, 5, 1, 9, 15, 6).unwrap();

    // 1. OrderAttempt
    sink.record(&AuditEvent::OrderAttempt {
        request: Box::new(req.clone()),
        timestamp: t1,
    })
    .await
    .unwrap();

    // 2. RiskRefusal
    sink.record(&AuditEvent::RiskRefusal {
        request: Box::new(req.clone()),
        refusal_reason: "band, \"breach\"\nline2".to_string(),
        eval_duration_us: 15,
        timestamp: t2,
    })
    .await
    .unwrap();

    // 3. RiskBreach
    sink.record(&AuditEvent::RiskBreach(RiskBreachEvent {
        ts: t2,
        algo_id: "ALGO-SINK".to_string(),
        instrument: inst.clone(),
        refusal_reason: "price_band".to_string(),
        rule_code: "price_band_violation",
        eval_duration_us: 15,
        requested_qty: Some(Quantity::from_u64(10)),
        requested_price: Some(Price::from_rupees("1500.25").unwrap()),
    }))
    .await
    .unwrap();

    // 4. BrokerAck
    let ack = OrderAck {
        order_id: "BRK-42".to_string(),
        client_order_id: req.client_order_id,
        exchange_order_id: Some("EX-42".to_string()),
        status: OrderStatus::New,
        timestamp: t3,
        correlation_id: Some(req.correlation_id()),
        client_id: Some("acct-sink".to_string()),
        trace_context: None,
    };
    sink.record(&AuditEvent::BrokerAck {
        request: Box::new(req.clone()),
        ack: Box::new(ack),
        dispatch_duration_us: 350,
    })
    .await
    .unwrap();

    // 5. Modification
    sink.record(&AuditEvent::Modification {
        algo_id: "ALGO-SINK".to_string(),
        client_id: "acct-sink".to_string(),
        correlation_id: req.correlation_id(),
        client_order_id: Some(cid),
        order_id: "BRK-42".to_string(),
        instrument: "NSE:INFY".to_string(),
        new_price: Some(Price::from_rupees("1505.00").unwrap()),
        new_qty: Quantity::from_u64(15),
        latency_us: 120,
        timestamp: t4,
    })
    .await
    .unwrap();

    // 6. Cancellation
    sink.record(&AuditEvent::Cancellation {
        algo_id: "ALGO-SINK".to_string(),
        client_id: "acct-sink".to_string(),
        correlation_id: req.correlation_id(),
        client_order_id: Some(cid),
        order_id: "BRK-42".to_string(),
        instrument: "NSE:INFY".to_string(),
        reason: "user_requested".to_string(),
        latency_us: 90,
        timestamp: t5,
    })
    .await
    .unwrap();

    // 7. Fill & 8. EstimatedFill
    let fill = FillReport {
        product: tantra_core::Product::Delivery,
        fill_id: "F-42".to_string(),
        order_id: "BRK-42".to_string(),
        client_order_id: req.client_order_id,
        instrument: inst,
        side: OrderSide::Buy,
        price: Price::from_rupees("1505.00").unwrap(),
        quantity: Quantity::from_u64(15),
        algo_id: "ALGO-SINK".into(),
        timestamp: t6,
        correlation_id: Some(req.correlation_id()),
        client_id: Some("acct-sink".to_string()),
        account_id: None,
        fee: Money::zero_inr(),
        fee_breakdown: None,
        trace_context: None,
    };
    sink.record(&AuditEvent::Fill(Box::new(fill.clone())))
        .await
        .unwrap();
    sink.record(&AuditEvent::EstimatedFill(Box::new(fill)))
        .await
        .unwrap();

    assert_eq!(ledger.verify_chain().await.unwrap(), 8);
    let rows = ledger.query_all().await.unwrap();
    assert_eq!(rows[0].timestamp_ms, t1.timestamp_millis());
    assert_eq!(rows[1].timestamp_ms, t2.timestamp_millis());
    assert_eq!(rows[4].event_type, "modification");
    assert_eq!(rows[4].client_order_id, cid.to_string());
    assert_eq!(rows[4].timestamp_ms, t4.timestamp_millis());
    assert_eq!(rows[5].event_type, "cancellation");
    assert_eq!(rows[5].client_order_id, cid.to_string());
    assert_eq!(rows[5].timestamp_ms, t5.timestamp_millis());
    assert_eq!(rows[7].event_type, "fill_estimated");

    let mut csv_buf = Vec::new();
    let exported = ledger.export_csv(&mut csv_buf).await.unwrap();
    assert_eq!(exported, 8);
    let csv_text = String::from_utf8(csv_buf).unwrap();
    assert!(csv_text.starts_with(
        "id,timestamp_ms,timestamp_utc,event_type,algo_id,client_id,correlation_id,\
         client_order_id,broker_order_id,exchange_order_id,instrument,side,order_type,\
         quantity,price,status,refusal_reason,latency_us,metadata_json,prev_hash,row_hash\n"
    ));
    assert!(csv_text.contains("\"note,with,\"\"quotes\"\"\""));
    assert!(csv_text.contains("\"band, \"\"breach\"\"\nline2\""));
}
