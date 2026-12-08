use super::*;
use crate::pricer::{MetricError, PricingMetric};
use serde_json::{json, Value};

fn letf() -> LETFTrade {
    LETFTrade {
        trade_id: "100".into(),
        stock: "AAPL".into(),
        amount: 10.0,
        beta: 3.0,
        stock_value: Some(100.0),
    }
}

fn future() -> Future {
    Future {
        trade_id: "future-1".into(),
        stock: "AAPL".into(),
        amount: 2.0,
        initial_val: Some(200.0),
    }
}

fn cash() -> Cash {
    Cash {
        trade_id: "cash-1".into(),
        amount: 50.0,
    }
}

fn perp() -> PerpTrade {
    PerpTrade {
        trade_id: "perp-1".into(),
        underlying: "AAPL".into(),
        amount: 1.0,
    }
}

fn trades() -> [TradeTypes; 4] {
    [
        TradeTypes::LETF(letf()),
        TradeTypes::Future(future()),
        TradeTypes::Cash(cash()),
        TradeTypes::Perp(perp()),
    ]
}

fn market(spot: Option<f64>) -> Arc<LETFMarketType> {
    let market = LETFMarketType::new("unit-test-market".into());
    if let Some(spot) = spot {
        market
            .market
            .insert(LETFMarketTypes::Stock("AAPL".into()), spot);
    }
    Arc::new(market)
}

fn complete_market() -> Arc<LETFMarketType> {
    let market = market(Some(120.0));
    market
        .market
        .insert(LETFMarketTypes::Perp("AAPL".into()), 120.0);
    market
}

fn assert_close(actual: f64, expected: f64) {
    let tolerance = 1e-12 * expected.abs().max(1.0);
    assert!(
        actual.is_finite() && (actual - expected).abs() <= tolerance,
        "expected {expected}, got {actual} (tolerance {tolerance})"
    );
}

fn assert_exposure(result: PV01Results, trade_id: &str, amount: f64) {
    assert_eq!(result.len(), 1, "unexpected trade buckets: {result:?}");
    let exposure = result.get(trade_id).expect("missing trade bucket");
    assert_eq!(exposure.len(), 1, "unexpected asset buckets: {exposure:?}");
    assert_close(exposure["AAPL"], amount);
}

#[test]
fn letf_identity_display_and_direction() {
    let mut trade = letf();
    assert_eq!(trade.id(), "100");
    assert_eq!(trade.to_string(), "100");
    for (amount, expected) in [
        (10.0, TradeDirection::Create),
        (0.0, TradeDirection::Create),
        (-10.0, TradeDirection::Delete),
    ] {
        trade.amount = amount;
        assert_eq!(trade.direction(), expected, "amount {amount}");
    }
}

#[test]
fn letf_equality_uses_trade_id_even_when_economic_terms_change() {
    let original = letf();
    let changed = LETFTrade {
        stock: "MSFT".into(),
        amount: -5.0,
        beta: -2.0,
        stock_value: None,
        ..original.clone()
    };
    assert_eq!(original, changed);
    assert_ne!(
        original,
        LETFTrade {
            trade_id: "other".into(),
            ..original.clone()
        }
    );
}

#[tokio::test]
async fn letf_price_handles_returns_leverage_and_position_sign() {
    // Fixed price oracles, rather than repeating the implementation's formula.
    for (spot, amount, beta, expected) in [
        (120.0, 10.0, 3.0, 6.0),
        (80.0, 10.0, 3.0, -6.0),
        (100.0, 10.0, 3.0, 0.0),
        (120.0, -10.0, 3.0, -6.0),
        (120.0, 10.0, -3.0, -6.0),
        (120.0, 0.0, 3.0, 0.0),
        (120.0, 10.0, 0.0, 0.0),
    ] {
        let trade = LETFTrade {
            amount,
            beta,
            ..letf()
        };
        assert_eq!(trade.initial_pv().await, Some(0.0));
        assert_close(trade.price(market(Some(spot))).await.unwrap(), expected);
    }
}

#[tokio::test]
async fn letf_requires_both_a_spot_quote_and_an_initial_stock_value() {
    let trade = letf();
    let missing_basis = LETFTrade {
        stock_value: None,
        ..trade.clone()
    };
    let unrelated = market(None);
    unrelated
        .market
        .insert(LETFMarketTypes::Stock("MSFT".into()), 120.0);
    for (trade, market) in [
        (trade.clone(), unrelated),
        (missing_basis.clone(), market(Some(120.0))),
        (missing_basis, market(None)),
    ] {
        assert!(trade.price(market.clone()).await.is_err());
        assert!(trade.pv01(market).await.is_empty());
    }
}

#[tokio::test]
async fn letf_pv01_uses_initial_basis_and_signed_leverage() {
    for (amount, beta, expected) in [
        (10.0, 3.0, 0.3),
        (-10.0, 3.0, -0.3),
        (10.0, -3.0, -0.3),
        (0.0, 3.0, 0.0),
    ] {
        let trade = LETFTrade {
            amount,
            beta,
            ..letf()
        };
        for spot in [80.0, 120.0] {
            assert_exposure(trade.pv01(market(Some(spot))).await, "100", expected);
        }
    }
}

#[tokio::test]
async fn letf_and_future_recompute_only_when_their_stock_quote_changes() {
    let letf = letf();
    let future = future();
    let trades: [&dyn PriceTrade<LETFMarketType>; 2] = [&letf, &future];
    for (old, new, expected) in [
        (Some(100.0), Some(120.0), true),
        (Some(100.0), Some(100.0), false),
        (Some(100.0), None, true),
        (None, Some(100.0), true),
        (None, None, false),
    ] {
        let old = market(old);
        let mut new = market(new);
        // Names and unrelated quotes must not cause unnecessary repricing.
        Arc::get_mut(&mut new).unwrap().market_name = "new-market".into();
        new.market
            .insert(LETFMarketTypes::Stock("MSFT".into()), 999.0);
        new.market
            .insert(LETFMarketTypes::Perp("AAPL".into()), 130.0);
        for trade in &trades {
            assert_eq!(
                trade.needs_recompute(old.clone(), new.clone()).await,
                expected,
                "trade {}",
                trade.id()
            );
        }
    }
}

#[test]
fn future_identity_and_equality_ignore_economic_terms() {
    let original = future();
    assert_eq!(original.id(), "future-1");
    let changed = Future {
        stock: "MSFT".into(),
        amount: -8.0,
        initial_val: None,
        ..original.clone()
    };
    assert_eq!(original, changed);
    assert_ne!(
        original,
        Future {
            trade_id: "other".into(),
            ..original.clone()
        }
    );
}

#[test]
fn future_and_cash_direction_remains_create_for_signed_positions() {
    for amount in [-10.0, 0.0, 10.0] {
        assert_eq!(
            Future { amount, ..future() }.direction(),
            TradeDirection::Create
        );
        assert_eq!(
            Cash { amount, ..cash() }.direction(),
            TradeDirection::Create
        );
    }
}

#[tokio::test]
async fn future_price_uses_signed_quantity_and_does_not_require_initial_pv() {
    for (amount, expected) in [(2.0, 240.0), (-2.0, -240.0), (0.0, 0.0)] {
        let trade = Future {
            amount,
            initial_val: None,
            ..future()
        };
        assert_eq!(trade.initial_pv().await, None);
        assert_close(trade.price(market(Some(120.0))).await.unwrap(), expected);
        assert!(trade.price(market(None)).await.is_err());
    }
    assert_eq!(future().initial_pv().await, Some(200.0));
}

#[tokio::test]
async fn future_pv01_is_quantity_even_without_a_market_quote() {
    for amount in [-2.0, 0.0, 2.0] {
        let trade = Future { amount, ..future() };
        assert_exposure(trade.pv01(market(None)).await, "future-1", amount);
    }
}

#[tokio::test]
async fn future_pnl_requires_initial_pv_and_subtracts_it_from_current_value() {
    let mut trade = future();
    assert_close(trade.pnl(market(Some(120.0))).await.unwrap(), 40.0);
    assert!(trade.pnl(market(None)).await.is_err());
    trade.initial_val = None;
    assert!(trade.pnl(market(Some(120.0))).await.is_err());
}

#[test]
fn cash_identity_and_equality_use_trade_id() {
    let original = cash();
    assert_eq!(original.id(), "cash-1");
    assert_eq!(
        original,
        Cash {
            amount: -100.0,
            ..original.clone()
        }
    );
    assert_ne!(
        original,
        Cash {
            trade_id: "other".into(),
            ..original.clone()
        }
    );
}

#[tokio::test]
async fn cash_has_constant_value_zero_pnl_and_no_market_exposure() {
    for amount in [-50.0, 0.0, 50.0] {
        let mut trade = Cash { amount, ..cash() };
        assert_eq!(trade.initial_pv().await, Some(amount));
        for snapshot in [market(None), complete_market()] {
            assert_eq!(trade.price(snapshot.clone()).await, Ok(amount));
            assert_eq!(trade.pnl(snapshot.clone()).await, Ok(0.0));
            assert!(trade.pv01(snapshot).await.is_empty());
        }
        assert!(!trade.needs_recompute(market(None), complete_market()).await);
    }
}

#[tokio::test]
async fn letf_hedge_creates_offsetting_future_and_cash_legs() {
    for amount in [10.0, -10.0] {
        let trade = LETFTrade { amount, ..letf() };
        let snapshot = market(Some(100.0));
        let hedges = trade.hedge(snapshot.as_ref().clone()).await;
        let [LETFHedge::Future(future), LETFHedge::Cash(cash)] = hedges.as_slice() else {
            panic!("expected a future and cash hedge, got {hedges:?}");
        };
        assert_eq!(future.trade_id, "101");
        assert_eq!(future.stock, "AAPL");
        assert_close(future.amount, if amount > 0.0 { -0.3 } else { 0.3 });
        assert_eq!(future.initial_val, Some(-3.0 * amount));
        assert_eq!(cash.trade_id, "102");
        assert_eq!(cash.amount, 3.0 * amount);
        // A zero-cost hedge at inception offsets both gains and losses later.
        for spot in [80.0, 100.0, 120.0] {
            let snapshot = market(Some(spot));
            let combined = trade.price(snapshot.clone()).await.unwrap()
                + future.price(snapshot.clone()).await.unwrap()
                + cash.price(snapshot).await.unwrap();
            assert_close(combined, 0.0);
        }
    }
}

#[tokio::test]
async fn letf_hedge_is_empty_when_the_stock_quote_is_missing() {
    assert!(letf().hedge(market(None).as_ref().clone()).await.is_empty());
}

#[test]
fn hedge_variants_preserve_all_fields_in_json() {
    for (hedge, expected) in [
        (
            LETFHedge::Future(future()),
            json!({"Future": {"trade_id": "future-1", "stock": "AAPL", "amount": 2.0, "initial_val": 200.0}}),
        ),
        (
            LETFHedge::Cash(cash()),
            json!({"Cash": {"trade_id": "cash-1", "amount": 50.0}}),
        ),
    ] {
        assert_eq!(serde_json::to_value(&hedge).unwrap(), expected);
        let decoded: LETFHedge = serde_json::from_value(expected.clone()).unwrap();
        assert_eq!(serde_json::to_value(decoded).unwrap(), expected);
    }
}

#[test]
fn trade_types_expose_the_correct_identity_name_amount_and_display() {
    for (trade, id, name, amount, display) in [
        (TradeTypes::LETF(letf()), "100", "AAPL", 10.0, "AAPL"),
        (
            TradeTypes::Future(future()),
            "future-1",
            "AAPL",
            2.0,
            "AAPL",
        ),
        (TradeTypes::Cash(cash()), "cash-1", "Cash", 50.0, "cash"),
        (TradeTypes::Perp(perp()), "perp-1", "AAPL", 1.0, "AAPL"),
    ] {
        assert_eq!(trade.id(), id);
        assert_eq!(trade.trade_name(), name);
        assert_eq!(trade.amount(), amount);
        assert_eq!(trade.to_string(), display);
    }
}

#[test]
fn trade_types_direction_delegates_to_each_variant() {
    for amount in [-1.0, 0.0, 1.0] {
        let signed_direction = if amount < 0.0 {
            TradeDirection::Delete
        } else {
            TradeDirection::Create
        };
        for (trade, expected) in [
            (
                TradeTypes::LETF(LETFTrade { amount, ..letf() }),
                signed_direction,
            ),
            (
                TradeTypes::Future(Future { amount, ..future() }),
                TradeDirection::Create,
            ),
            (
                TradeTypes::Cash(Cash { amount, ..cash() }),
                TradeDirection::Create,
            ),
            (
                TradeTypes::Perp(PerpTrade { amount, ..perp() }),
                signed_direction,
            ),
        ] {
            assert_eq!(trade.direction(), expected, "{trade:?}");
        }
    }
}

#[test]
fn trade_types_equality_distinguishes_variants_but_uses_id_within_each_variant() {
    let variants = [
        TradeTypes::LETF(letf()),
        TradeTypes::Future(Future {
            trade_id: "100".into(),
            ..future()
        }),
        TradeTypes::Cash(Cash {
            trade_id: "100".into(),
            ..cash()
        }),
        TradeTypes::Perp(PerpTrade {
            trade_id: "100".into(),
            ..perp()
        }),
    ];
    for (index, original) in variants.iter().enumerate() {
        let mut changed = serde_json::to_value(original).unwrap();
        let fields = changed
            .as_object_mut()
            .unwrap()
            .values_mut()
            .next()
            .unwrap();
        fields["amount"] = json!(-999.0);
        let changed: TradeTypes = serde_json::from_value(changed).unwrap();
        assert_eq!(*original, changed);
        for other in &variants[index + 1..] {
            assert_ne!(original, other);
        }
    }
}

#[tokio::test]
async fn trade_types_delegate_initial_pv_price_pnl_and_risk() {
    for (mut trade, initial_pv, pv, pnl, exposure) in [
        (TradeTypes::LETF(letf()), 0.0, 6.0, 6.0, Some(0.3)),
        (TradeTypes::Future(future()), 200.0, 240.0, 40.0, Some(2.0)),
        (TradeTypes::Cash(cash()), 50.0, 50.0, 0.0, None),
        // Equal spot/perp quotes leave only the existing 0.0001 funding rate.
        (
            TradeTypes::Perp(perp()),
            0.0,
            120.012,
            120.012,
            Some(1.0001),
        ),
    ] {
        let before = serde_json::to_value(&trade).unwrap();
        let market = complete_market();
        assert_close(trade.initial_pv().await.unwrap(), initial_pv);
        assert_close(trade.price(market.clone()).await.unwrap(), pv);
        assert_close(trade.pnl(market.clone()).await.unwrap(), pnl);
        let risk = trade.pv01(market).await;
        if let Some(amount) = exposure {
            assert_exposure(risk, &trade.id(), amount);
        } else {
            assert!(risk.is_empty());
        }
        assert_eq!(serde_json::to_value(&trade).unwrap(), before);
    }
}

#[tokio::test]
async fn trade_types_propagate_missing_quotes_and_initial_values() {
    for trade in trades() {
        if matches!(trade, TradeTypes::Cash(_)) {
            continue;
        }
        assert!(trade.price(market(None)).await.is_err());
    }
    let letf = TradeTypes::LETF(LETFTrade {
        stock_value: None,
        ..letf()
    });
    assert!(letf.price(complete_market()).await.is_err());
    assert!(letf.pv01(complete_market()).await.is_empty());
    let perp = TradeTypes::Perp(perp());
    assert!(perp.price(market(Some(120.0))).await.is_err());
    assert!(perp.pv01(market(Some(120.0))).await.is_empty());
    let mut future = TradeTypes::Future(Future {
        initial_val: None,
        ..future()
    });
    assert_eq!(future.initial_pv().await, None);
    assert!(future.pnl(complete_market()).await.is_err());
    assert_eq!(future.price(complete_market()).await, Ok(240.0));
}

#[tokio::test]
async fn trade_types_recompute_for_the_relevant_market_changes() {
    for (old_spot, new_spot, old_perp, new_perp, expected) in [
        (
            Some(100.0),
            Some(100.0),
            Some(100.0),
            Some(100.0),
            [false, false, false, false],
        ),
        (
            Some(100.0),
            Some(120.0),
            Some(100.0),
            Some(100.0),
            [true, true, false, true],
        ),
        (
            Some(100.0),
            Some(100.0),
            Some(100.0),
            Some(120.0),
            [false, false, false, true],
        ),
        (None, Some(100.0), None, None, [true, true, false, true]),
        (
            Some(100.0),
            None,
            Some(100.0),
            None,
            [true, true, false, true],
        ),
    ] {
        let old = market(old_spot);
        let new = market(new_spot);
        if let Some(perp) = old_perp {
            old.market
                .insert(LETFMarketTypes::Perp("AAPL".into()), perp);
        }
        if let Some(perp) = new_perp {
            new.market
                .insert(LETFMarketTypes::Perp("AAPL".into()), perp);
        }
        for (trade, expected) in trades().into_iter().zip(expected) {
            assert_eq!(
                trade.needs_recompute(old.clone(), new.clone()).await,
                expected,
                "{trade:?}"
            );
        }
    }
}

#[tokio::test]
async fn trade_types_metrics_use_trade_ids_for_values_and_asset_names_for_risk() {
    for (mut trade, pv, pnl, risk) in [
        (TradeTypes::LETF(letf()), 6.0, 6.0, Some(0.3)),
        (TradeTypes::Future(future()), 240.0, 40.0, Some(2.0)),
        (TradeTypes::Cash(cash()), 50.0, 0.0, None),
        (TradeTypes::Perp(perp()), 120.012, 120.012, Some(1.0001)),
    ] {
        for (metric, expected) in [(PricingMetric::PV, pv), (PricingMetric::PnL, pnl)] {
            let result = trade
                .compute_metric(&metric, complete_market())
                .await
                .unwrap();
            assert_eq!(result.len(), 1);
            assert_close(result[&trade.id()], expected);
        }
        let result = trade
            .compute_metric(&PricingMetric::PV01, complete_market())
            .await
            .unwrap();
        if let Some(expected) = risk {
            assert_eq!(result.len(), 1);
            assert_close(result["AAPL"], expected);
        } else {
            assert!(result.is_empty());
        }
    }
}

#[tokio::test]
async fn trade_types_report_missing_scalar_markets_as_missing_market_errors() {
    for mut trade in trades() {
        if matches!(trade, TradeTypes::Cash(_)) {
            continue;
        }
        for metric in [PricingMetric::PV, PricingMetric::PnL] {
            let error = trade
                .compute_metric(&metric, market(None))
                .await
                .unwrap_err();
            assert!(
                matches!(error, MetricError::MissingMarket(ref message) if message.contains(&trade.id()) && message.contains(metric.as_str()))
            );
        }
    }
}

#[tokio::test]
async fn trade_types_reject_unsupported_custom_metrics_for_every_variant() {
    for mut trade in trades() {
        let error = trade
            .compute_metric(&PricingMetric::new("Vega"), complete_market())
            .await
            .unwrap_err();
        assert!(matches!(error, MetricError::UnsupportedMetric(name) if name == "Vega"));
    }
}

#[test]
fn reduce_returns_an_independent_copy_of_the_replacement_trade() {
    let original = TradeTypes::LETF(letf());
    for replacement in trades() {
        let before = serde_json::to_value(&replacement).unwrap();
        let mut reduced = original.reduce(&replacement);
        // Compare fields through JSON: PartialEq deliberately checks only IDs.
        assert_eq!(serde_json::to_value(&reduced).unwrap(), before);
        match &mut reduced {
            TradeTypes::LETF(trade) => trade.amount = -999.0,
            TradeTypes::Future(trade) => trade.amount = -999.0,
            TradeTypes::Cash(trade) => trade.amount = -999.0,
            TradeTypes::Perp(trade) => trade.amount = -999.0,
        }
        assert_eq!(serde_json::to_value(&replacement).unwrap(), before);
    }
}

#[test]
fn trade_types_json_round_trips_preserve_variant_names_and_all_fields() {
    let expected = [
        json!({"LETF": {"trade_id": "100", "stock": "AAPL", "amount": 10.0, "beta": 3.0, "stock_value": 100.0}}),
        json!({"Future": {"trade_id": "future-1", "stock": "AAPL", "amount": 2.0, "initial_val": 200.0}}),
        json!({"Cash": {"trade_id": "cash-1", "amount": 50.0}}),
        json!({"Perp": {"trade_id": "perp-1", "underlying": "AAPL", "amount": 1.0}}),
    ];
    for (trade, expected) in trades().into_iter().zip(expected) {
        assert_eq!(serde_json::to_value(&trade).unwrap(), expected);
        let payload = serde_json::to_vec(&expected).unwrap();
        let decoded: TradeTypes = serde_json::from_slice(&payload).unwrap();
        assert_eq!(serde_json::to_value(decoded).unwrap(), expected);
    }
}

#[test]
fn optional_initial_values_accept_absent_or_null_fields() {
    for initial in [None, Some(Value::Null)] {
        let mut letf =
            json!({"LETF": {"trade_id": "100", "stock": "AAPL", "amount": 10.0, "beta": 3.0}});
        let mut future =
            json!({"Future": {"trade_id": "future-1", "stock": "AAPL", "amount": 2.0}});
        if let Some(initial) = initial {
            letf["LETF"]["stock_value"] = initial.clone();
            future["Future"]["initial_val"] = initial;
        }
        assert!(matches!(
            serde_json::from_value::<TradeTypes>(letf).unwrap(),
            TradeTypes::LETF(LETFTrade {
                stock_value: None,
                ..
            })
        ));
        assert!(matches!(
            serde_json::from_value::<TradeTypes>(future).unwrap(),
            TradeTypes::Future(Future {
                initial_val: None,
                ..
            })
        ));
    }
}

#[test]
fn malformed_or_incomplete_trade_payloads_are_rejected() {
    for payload in [
        json!({"Unknown": {"trade_id": "100", "amount": 1.0}}),
        json!({"Cash": {"amount": 1.0}}),
        json!({"Cash": {"trade_id": "cash-1", "amount": "invalid"}}),
        json!({"LETF": {"trade_id": "100", "stock": "AAPL", "amount": 10.0}}),
        json!({"Future": {"trade_id": "future-1", "amount": 2.0}}),
        json!({"Perp": {"trade_id": "perp-1", "amount": 1.0}}),
        json!({"trade_id": "cash-1", "amount": 50.0}),
        Value::Null,
    ] {
        assert!(
            serde_json::from_value::<TradeTypes>(payload.clone()).is_err(),
            "accepted invalid payload: {payload}"
        );
    }
    for bytes in [b"not json".as_slice(), b"{", b"\xff"] {
        assert!(serde_json::from_slice::<TradeTypes>(bytes).is_err());
    }
}

#[tokio::test]
async fn pricing_errors_identify_missing_data_and_survive_metric_and_pnl_calls() {
    for (mut trade, snapshot, reason) in [
        (
            TradeTypes::LETF(letf()),
            market(None),
            "Missing stock quote",
        ),
        (
            TradeTypes::LETF(LETFTrade {
                stock_value: None,
                ..letf()
            }),
            complete_market(),
            "Missing initial stock value",
        ),
        (
            TradeTypes::Future(future()),
            market(None),
            "Missing stock quote",
        ),
        (
            TradeTypes::Perp(perp()),
            market(None),
            "Missing stock quote",
        ),
        (
            TradeTypes::Perp(perp()),
            market(Some(120.0)),
            "Missing perpetual quote",
        ),
    ] {
        let error = trade.price(snapshot.clone()).await.unwrap_err();
        if reason == "Missing initial stock value" {
            assert!(matches!(error, MetricError::Calculation(_)));
        } else {
            assert!(matches!(error, MetricError::MissingMarket(_)));
        }
        let message = error.to_string();
        assert!(
            message.contains(reason) && message.contains("AAPL") && message.contains(&trade.id()),
            "{message}"
        );
        assert_eq!(trade.pnl(snapshot.clone()).await.unwrap_err(), error);
        for metric in [PricingMetric::PV, PricingMetric::PnL] {
            let metric_error = trade
                .compute_metric(&metric, snapshot.clone())
                .await
                .unwrap_err();
            assert_eq!(
                std::mem::discriminant(&metric_error),
                std::mem::discriminant(&error)
            );
            let message = metric_error.to_string();
            assert!(
                message.contains(reason)
                    && message.contains(&trade.id())
                    && message.contains(metric.as_str()),
                "{message}"
            );
        }
    }
    let mut no_initial_pv = Future {
        initial_val: None,
        ..future()
    };
    let message = no_initial_pv
        .pnl(complete_market())
        .await
        .unwrap_err()
        .to_string();
    assert!(message.contains("Missing initial PV") && message.contains("future-1"));
}

#[tokio::test]
async fn portfolio_pricing_reports_failed_constituents_instead_of_a_partial_total() {
    use crate::trade::TradeRep;
    let valid = TradeRep::from([TradeTypes::Cash(cash()), TradeTypes::Future(future())]);
    assert_eq!(valid.price(complete_market()).await, Ok(290.0));
    let empty = TradeRep::<TradeTypes>::default();
    assert_eq!(empty.price(market(None)).await, Ok(0.0));
    let invalid = TradeRep::from([TradeTypes::Cash(cash()), TradeTypes::LETF(letf())]);
    let error = invalid.price(market(None)).await.unwrap_err();
    assert!(matches!(error, MetricError::MissingMarket(_)));
    let message = error.to_string();
    assert!(
        message.contains("100")
            && message.contains("Missing stock quote")
            && message.contains("AAPL")
    );
}

crate::extend_trade!(TradeWithPreviousPv, TradeTypes);

#[tokio::test]
async fn previous_pv_wrapper_propagates_errors_and_updates_only_after_success() {
    let mut trade = TradeWithPreviousPv::new(TradeTypes::LETF(letf()), Some(0.0));
    let error = trade.price(market(None)).await.unwrap_err();
    assert_eq!(trade.pnl(market(None)).await.unwrap_err(), error);
    assert_eq!(trade.prev_pv, Some(0.0));
    assert_close(trade.pnl(complete_market()).await.unwrap(), 6.0);
    assert_close(trade.prev_pv.unwrap(), 6.0);
    assert_eq!(trade.pnl(complete_market()).await, Ok(0.0));
}
