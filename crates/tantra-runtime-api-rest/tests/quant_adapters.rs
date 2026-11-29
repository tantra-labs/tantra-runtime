use std::str::FromStr;
use std::sync::Arc;

use rust_decimal::Decimal;
use serde_json::json;
use tantra_agent_mcp::{AllocationToolService, McpServer, RpcMessage};
use tantra_runtime_api_rest::quant_adapters::{
    BlackScholesPricing, LedgerAllocationEngine, india_fee_schedule,
};

fn server() -> McpServer {
    McpServer::new()
        .with_allocation_engine(Arc::new(LedgerAllocationEngine))
        .with_option_pricing(Arc::new(BlackScholesPricing))
}

#[tokio::test]
async fn test_tool_portfolio_optimize_mean_variance() {
    let server = server();
    let msg = RpcMessage::Request {
        id: json!(301),
        method: "tools/call".to_string(),
        params: json!({
            "name": "tantra_portfolio_optimize",
            "arguments": {
                "symbols": ["ASSET_A", "ASSET_B"],
                "expected_returns": [0.10, 0.12],
                "covariance_matrix": [
                    [1.0, 0.5],
                    [0.5, 1.0]
                ],
                "objective": "mean_variance",
                "risk_free_rate": 0.0
            }
        }),
    };

    let resp = server.handle_message(&msg).await.expect("response");
    if let RpcMessage::Response { result, error, .. } = resp {
        assert!(error.is_none(), "unexpected error: {:?}", error);
        let res = result.unwrap();
        let structured = &res["structuredContent"];
        assert_eq!(structured["schema"], "tantra/result/v1");
        assert_eq!(structured["status"], "ok");
        let data = &structured["data"];
        assert_eq!(data["objective"], "mean_variance");

        let weights = data["weights"].as_array().expect("weights array");
        assert_eq!(weights.len(), 2);

        let w_a = weights[0]["weight"]
            .as_str()
            .unwrap()
            .parse::<f64>()
            .unwrap();
        let w_b = weights[1]["weight"]
            .as_str()
            .unwrap()
            .parse::<f64>()
            .unwrap();
        assert!((w_a + w_b - 1.0).abs() < 1e-4);
        assert!(w_a > 0.0 && w_b > 0.0);
        // Asset B has higher expected return with identical variance, so w_b > w_a
        assert!(w_b > w_a);

        let exp_ret = data["expected_return"]
            .as_str()
            .unwrap()
            .parse::<f64>()
            .unwrap();
        assert!(exp_ret > 0.10 && exp_ret < 0.12);

        let vol = data["volatility"].as_str().unwrap().parse::<f64>().unwrap();
        assert!(vol > 0.0);

        let sharpe = data["sharpe_ratio"]
            .as_str()
            .unwrap()
            .parse::<f64>()
            .unwrap();
        assert!(sharpe > 0.0);

        let eff = data["effective_assets"]
            .as_str()
            .unwrap()
            .parse::<f64>()
            .unwrap();
        assert!((1.0..=2.0).contains(&eff));

        // Check DisplayBlocks
        let blocks = structured["blocks"].as_array().expect("blocks");
        assert!(blocks.iter().any(|b| b["type"] == "metric_grid"));
        assert!(blocks.iter().any(|b| b["type"] == "table"));
    } else {
        panic!("unexpected response type");
    }
}

#[tokio::test]
async fn test_tool_portfolio_optimize_risk_parity() {
    let server = server();
    let msg = RpcMessage::Request {
        id: json!(302),
        method: "tools/call".to_string(),
        params: json!({
            "name": "tantra_portfolio_optimize",
            "arguments": {
                "symbols": ["LOW_VOL", "HIGH_VOL"],
                "covariance_matrix": [
                    [0.04, 0.0],
                    [0.0, 0.16]
                ],
                "objective": "risk_parity"
            }
        }),
    };

    let resp = server.handle_message(&msg).await.expect("response");
    if let RpcMessage::Response { result, error, .. } = resp {
        assert!(error.is_none(), "unexpected error: {:?}", error);
        let res = result.unwrap();
        let structured = &res["structuredContent"];
        assert_eq!(structured["status"], "ok");
        let data = &structured["data"];
        assert_eq!(data["objective"], "risk_parity");

        let weights = data["weights"].as_array().expect("weights array");
        assert_eq!(weights.len(), 2);

        let w_low = weights[0]["weight"]
            .as_str()
            .unwrap()
            .parse::<f64>()
            .unwrap();
        let w_high = weights[1]["weight"]
            .as_str()
            .unwrap()
            .parse::<f64>()
            .unwrap();
        assert!((w_low + w_high - 1.0).abs() < 1e-4);
        // Inverse volatility on diag(0.04, 0.16) -> vol 0.2 vs 0.4 -> 2/3 vs 1/3
        assert!((w_low - 2.0 / 3.0).abs() < 0.02);
        assert!((w_high - 1.0 / 3.0).abs() < 0.02);

        let vol = data["volatility"].as_str().unwrap().parse::<f64>().unwrap();
        assert!(vol > 0.0);
    } else {
        panic!("unexpected response type");
    }
}

#[tokio::test]
async fn test_tool_portfolio_optimize_weight_bounds() {
    let server = server();
    let msg = RpcMessage::Request {
        id: json!(303),
        method: "tools/call".to_string(),
        params: json!({
            "name": "tantra_portfolio_optimize",
            "arguments": {
                "symbols": ["ASSET_A", "ASSET_B"],
                "covariance_matrix": [
                    [0.04, 0.0],
                    [0.0, 0.16]
                ],
                "objective": "risk_parity",
                "weight_bounds": [
                    { "instrument": "ASSET_A", "min": 0.0, "max": 0.50 }
                ]
            }
        }),
    };

    let resp = server.handle_message(&msg).await.expect("response");
    if let RpcMessage::Response { result, error, .. } = resp {
        assert!(error.is_none(), "unexpected error: {:?}", error);
        let res = result.unwrap();
        let data = &res["structuredContent"]["data"];
        let weights = data["weights"].as_array().expect("weights array");
        let w_a = weights[0]["weight"]
            .as_str()
            .unwrap()
            .parse::<f64>()
            .unwrap();
        // Asset A unconstrained would be ~0.667, but clamped to <= 0.50
        assert!(w_a <= 0.50001);
        let w_b = weights[1]["weight"]
            .as_str()
            .unwrap()
            .parse::<f64>()
            .unwrap();
        assert!((w_a + w_b - 1.0).abs() < 1e-4);
    } else {
        panic!("unexpected response type");
    }
}

#[tokio::test]
async fn test_tool_portfolio_optimize_hrp() {
    let server = server();
    let msg = RpcMessage::Request {
        id: json!(304),
        method: "tools/call".to_string(),
        params: json!({
            "name": "tantra_portfolio_optimize",
            "arguments": {
                "symbols": ["ASSET_A", "ASSET_B"],
                "covariance_matrix": [
                    [0.04, 0.0],
                    [0.0, 0.16]
                ],
                "objective": "hrp"
            }
        }),
    };

    let resp = server.handle_message(&msg).await.expect("response");
    if let RpcMessage::Response { result, error, .. } = resp {
        assert!(error.is_none(), "unexpected error: {:?}", error);
        let res = result.unwrap();
        let structured = &res["structuredContent"];
        assert_eq!(structured["schema"], "tantra/result/v1");
        assert_eq!(structured["status"], "ok");
        let data = &structured["data"];
        assert_eq!(data["objective"], "hrp");
        let weights = data["weights"].as_array().expect("weights array");
        assert_eq!(weights.len(), 2);
        let mut total = 0.0f64;
        for w in weights {
            let value: f64 = w["weight"].as_str().unwrap().parse().unwrap();
            assert!(value > 0.0, "HRP weights must be positive");
            total += value;
        }
        assert!(
            (total - 1.0).abs() < 1e-4,
            "weights must sum to 1, got {total}"
        );
    } else {
        panic!("unexpected response type");
    }
}

#[tokio::test]
async fn test_tool_price_derivatives_call() {
    let server = server();
    let msg = RpcMessage::Request {
        id: json!(401),
        method: "tools/call".to_string(),
        params: json!({
            "name": "tantra_price_derivatives",
            "arguments": {
                "spot": 100.0,
                "strike": 100.0,
                "t_years": 1.0,
                "risk_free_rate": 0.05,
                "volatility": 0.20,
                "option_type": "call"
            }
        }),
    };

    let resp = server.handle_message(&msg).await.expect("response");
    if let RpcMessage::Response { result, error, .. } = resp {
        assert!(error.is_none(), "unexpected error: {:?}", error);
        let res = result.unwrap();
        let structured = &res["structuredContent"];
        assert_eq!(structured["schema"], "tantra/result/v1");
        assert_eq!(structured["status"], "ok");

        let data = &structured["data"];
        assert_eq!(data["option_type"], "call");
        assert_eq!(data["moneyness"], "ATM");

        let price: f64 = data["price"].as_str().unwrap().parse().unwrap();
        let delta: f64 = data["delta"].as_str().unwrap().parse().unwrap();
        let gamma: f64 = data["gamma"].as_str().unwrap().parse().unwrap();
        let vega: f64 = data["vega"].as_str().unwrap().parse().unwrap();
        let theta: f64 = data["theta"].as_str().unwrap().parse().unwrap();
        let rho: f64 = data["rho"].as_str().unwrap().parse().unwrap();

        // Standard Black-Scholes call (S=100, K=100, T=1, r=0.05, vol=0.20): price ≈ 10.45, delta ≈ 0.637
        assert!(price > 10.0 && price < 11.0, "price was {}", price);
        assert!(delta > 0.60 && delta < 0.68, "delta was {}", delta);
        assert!(gamma > 0.0, "gamma must be positive");
        assert!(vega > 0.0, "vega must be positive");
        assert!(theta < 0.0, "theta must be negative");
        assert!(rho > 0.0, "call rho must be positive");

        let blocks = structured["blocks"].as_array().expect("blocks array");
        assert_eq!(blocks.len(), 2);
    } else {
        panic!("unexpected response type");
    }
}

#[tokio::test]
async fn test_tool_price_derivatives_put() {
    let server = server();
    let msg = RpcMessage::Request {
        id: json!(402),
        method: "tools/call".to_string(),
        params: json!({
            "name": "tantra_price_derivatives",
            "arguments": {
                "spot": 100.0,
                "strike": 105.0,
                "t_years": 0.5,
                "risk_free_rate": 0.05,
                "volatility": 0.20,
                "option_type": "put",
                "dividend_yield": 0.01
            }
        }),
    };

    let resp = server.handle_message(&msg).await.expect("response");
    if let RpcMessage::Response { result, error, .. } = resp {
        assert!(error.is_none(), "unexpected error: {:?}", error);
        let res = result.unwrap();
        let structured = &res["structuredContent"];
        assert_eq!(structured["status"], "ok");

        let data = &structured["data"];
        assert_eq!(data["option_type"], "put");
        assert_eq!(data["moneyness"], "ITM");

        let price: f64 = data["price"].as_str().unwrap().parse().unwrap();
        let delta: f64 = data["delta"].as_str().unwrap().parse().unwrap();
        let intrinsic: f64 = data["intrinsic_value"].as_str().unwrap().parse().unwrap();

        assert_eq!(intrinsic, 5.0);
        assert!(price >= 5.0, "ITM put price must exceed intrinsic value");
        assert!(delta < 0.0 && delta > -1.0, "put delta must be in (-1, 0)");
    } else {
        panic!("unexpected response type");
    }
}

#[test]
fn multi_period_optimize_envelope() {
    let value = AllocationToolService::with_engine(Arc::new(LedgerAllocationEngine))
        .multi_period_optimize(&json!({
            "covariance_matrix": [[0.04, 0.01], [0.01, 0.16]],
            "expected_returns": [0.08, 0.06],
            "objective": "mean_variance",
            "periods": 3,
            "symbols": ["A", "B"]
        }))
        .expect("multi_period_optimize succeeds");
    assert_eq!(value["schema"], "tantra/result/v1");
    assert_eq!(value["status"], "ok");
    let data = &value["data"];
    let steps = data["steps"].as_array().expect("steps array");
    assert_eq!(steps.len(), 3);
    let total_cost: f64 = data["total_transaction_cost"]
        .as_str()
        .unwrap()
        .parse()
        .unwrap();
    assert!(total_cost >= 0.0);
    for step in steps {
        let weights = step["target_weights"]
            .as_array()
            .expect("target_weights array");
        let sum: f64 = weights
            .iter()
            .map(|w| w["weight"].as_str().unwrap().parse::<f64>().unwrap())
            .sum();
        assert!((sum - 1.0).abs() < 1e-6, "step weights sum to {sum}");
    }
}

#[tokio::test]
async fn research_calc_uses_india_fee_schedule() {
    let tool = tantra_agent_chat_tools::ResearchCalcTool::with_fee_schedule(india_fee_schedule());
    let ctx = tantra_agent_chat::ToolContext::new(
        None,
        tantra_agent_chat::event::TurnId(0),
        tantra_agent_chat::event::CallId::new("c1"),
        tokio::sync::mpsc::channel(4).0,
    );
    let out = tantra_agent_chat::ChatTool::execute(
        &tool,
        json!({"operation":"statutory_costs","statutory_costs":{"segment":"delivery","side":"buy","notional":"100000"}}),
        ctx,
    )
    .await
    .unwrap();
    assert!(out.ok, "research_calc failed: {out:?}");
    let dec = |v: &serde_json::Value| Decimal::from_str(v.as_str().unwrap()).unwrap();
    let payload = &out.payload;
    assert_eq!(dec(&payload["charges"]["stt"]), Decimal::from(100));
    assert_eq!(dec(&payload["charges"]["stamp_duty"]), Decimal::from(15));
    assert!(!payload["fee_schedule_id"].as_str().unwrap().is_empty());
}
