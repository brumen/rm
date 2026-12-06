use super::*;
use crate::dst::{ConsumerConfig, OffsetReset, Record, SendFault};
use crate::market::MarketTypeT;
use crate::markets::letf_market::LETFMarketType;
use crate::pricer::PriceTrade;
use std::sync::Arc;

fn setup(config: LetfGeneratorConfig) -> (Broker, LetfMarketGenerator) {
    let mut broker = Broker::new();
    broker.create_topic(&config.market_topic, 1).unwrap();
    broker.create_topic(&config.positions_topic, 1).unwrap();
    (broker, LetfMarketGenerator::new(config).unwrap())
}

fn quote(record: &Record) -> (String, f64) {
    let (key, price): (LETFMarketTypes, f64) =
        serde_json::from_slice(record.payload.as_deref().unwrap()).unwrap();
    let LETFMarketTypes::Stock(symbol) = key else {
        panic!("expected a stock update, got {key:?}");
    };
    (symbol, price)
}

fn trade(record: &Record) -> LETFTrade {
    let value: TradeTypes = serde_json::from_slice(record.payload.as_deref().unwrap()).unwrap();
    let TradeTypes::LETF(trade) = value else {
        panic!("expected a LETF position, got {value:?}");
    };
    trade
}

#[test]
fn initial_quotes_match_python_and_are_published_at_caller_time() {
    let (mut broker, mut generator) = setup(LetfGeneratorConfig::default());
    let consumer = broker
        .subscribe(ConsumerConfig::new("letf.mkt_raw", "market-ingress"))
        .unwrap();
    broker.advance(17).unwrap();
    for (symbol, price) in [("AAPL", 50.0), ("NVDA", 55.0)] {
        let location = generator.publish_market_update(&mut broker).unwrap();
        let record = broker.poll(consumer).unwrap().unwrap();
        assert_eq!(record.location, location);
        assert_eq!(record.key.as_deref(), Some(symbol.as_bytes()));
        assert_eq!(quote(&record), (symbol.into(), price));
        assert_eq!(record.produced_at, 17);
        assert_eq!(record.visible_at, 17);
    }
    assert!(broker.poll(consumer).unwrap().is_none());
    assert_eq!(broker.now(), 17);
    assert_eq!(generator.prices(), [50.0, 55.0]);
}

#[test]
fn custom_stocks_topics_and_trade_parameters_are_used() {
    let config = LetfGeneratorConfig {
        stocks: [
            StockConfig::new("MSFT", 200.0),
            StockConfig::new("GOOG", 150.0),
        ],
        market_topic: "test.market".into(),
        positions_topic: "test.positions".into(),
        beta: -3.0,
        max_trade_amount: 5.0,
        first_trade_id: 100,
        ..LetfGeneratorConfig::default()
    };
    let (mut broker, mut generator) = setup(config.clone());
    assert_eq!(generator.config(), &config);
    for _ in 0..2 {
        generator.publish_market_update(&mut broker).unwrap();
        generator.publish_trade(&mut broker).unwrap();
    }
    let quotes = broker.records("test.market", 0).unwrap();
    let positions = broker.records("test.positions", 0).unwrap();
    for (index, (symbol, price, id)) in [("MSFT", 200.0, "100"), ("GOOG", 150.0, "105")]
        .into_iter()
        .enumerate()
    {
        assert_eq!(quote(&quotes[index]), (symbol.into(), price));
        let trade = trade(&positions[index]);
        assert_eq!(trade.stock, symbol);
        assert_eq!(trade.trade_id, id);
        assert_eq!(positions[index].key.as_deref(), Some(id.as_bytes()));
        assert_eq!(trade.stock_value, Some(price));
        assert_eq!(trade.beta, -3.0);
        assert!(trade.amount > 0.0 && trade.amount < 5.0);
    }
}

#[test]
fn zero_volatility_keeps_prices_constant_and_high_volatility_respects_the_floor() {
    for volatility in [0.0, 1000.0] {
        let config = LetfGeneratorConfig {
            volatility,
            ..LetfGeneratorConfig::default()
        };
        let (mut broker, mut generator) = setup(config);
        for _ in 0..2000 {
            generator.publish_market_update(&mut broker).unwrap();
        }
        let mut hit_floor = false;
        for (index, record) in broker
            .records("letf.mkt_raw", 0)
            .unwrap()
            .iter()
            .enumerate()
        {
            let (symbol, price) = quote(record);
            assert_eq!(symbol, if index % 2 == 0 { "AAPL" } else { "NVDA" });
            assert!(price.is_finite() && price >= 10.0);
            hit_floor |= price == 10.0;
            if volatility == 0.0 {
                assert_eq!(price, if index % 2 == 0 { 50.0 } else { 55.0 });
            }
        }
        if volatility > 0.0 {
            assert!(
                hit_floor,
                "the deterministic high-volatility path should exercise clipping"
            );
        }
        assert_eq!(broker.now(), 0);
    }
}

fn run(seed: u64) -> (Broker, LetfMarketGenerator) {
    let (mut broker, mut generator) = setup(LetfGeneratorConfig {
        seed,
        ..LetfGeneratorConfig::default()
    });
    for _ in 0..100 {
        for _ in 0..2 {
            generator.publish_market_update(&mut broker).unwrap();
            generator.publish_trade(&mut broker).unwrap();
        }
        broker.advance(1).unwrap();
    }
    (broker, generator)
}

#[test]
fn the_same_seed_and_schedule_replay_identically() {
    let first = run(42);
    assert_eq!(first, run(42));
    assert_ne!(
        first.0.records("letf.mkt_raw", 0).unwrap(),
        run(43).0.records("letf.mkt_raw", 0).unwrap()
    );
    assert_ne!(
        first.0.records("letf.positions", 0).unwrap(),
        run(43).0.records("letf.positions", 0).unwrap()
    );
}

#[test]
fn quote_paths_are_independent_of_trade_publication_frequency() {
    let (mut quiet_broker, mut quiet) = setup(LetfGeneratorConfig::default());
    let (mut busy_broker, mut busy) = setup(LetfGeneratorConfig::default());
    for _ in 0..100 {
        quiet.publish_market_update(&mut quiet_broker).unwrap();
        busy.publish_market_update(&mut busy_broker).unwrap();
        for _ in 0..7 {
            busy.publish_trade(&mut busy_broker).unwrap();
        }
    }
    assert_eq!(quiet.prices(), busy.prices());
    assert_eq!(
        quiet_broker.records("letf.mkt_raw", 0).unwrap(),
        busy_broker.records("letf.mkt_raw", 0).unwrap()
    );
}

#[test]
fn failed_market_sends_do_not_skip_prices_or_consume_rng() {
    for online in [true, false] {
        let (mut broker, mut generator) = setup(LetfGeneratorConfig::default());
        // Test a failure during the random walk, beyond the initial quotes.
        for _ in 0..2 {
            generator.publish_market_update(&mut broker).unwrap();
        }
        let mut expected_broker = broker.clone();
        let mut expected = generator.clone();
        expected
            .publish_market_update(&mut expected_broker)
            .unwrap();
        let checkpoint = generator.clone();
        if online {
            broker
                .inject_send_fault("letf.mkt_raw", SendFault::Reject)
                .unwrap();
        } else {
            broker.set_online(false);
        }
        assert!(matches!(
            generator.publish_market_update(&mut broker),
            Err(GeneratorError::Broker(_))
        ));
        assert_eq!(generator, checkpoint);
        broker.set_online(true);
        generator.publish_market_update(&mut broker).unwrap();
        assert_eq!(generator, expected);
        assert_eq!(broker, expected_broker);
    }
}

#[test]
fn a_lost_market_ack_can_duplicate_bytes_without_advancing_the_path_twice() {
    let (mut broker, mut generator) = setup(LetfGeneratorConfig::default());
    for _ in 0..2 {
        generator.publish_market_update(&mut broker).unwrap();
    }
    let mut expected = generator.clone();
    expected.publish_market_update(&mut broker.clone()).unwrap();
    broker
        .inject_send_fault("letf.mkt_raw", SendFault::LoseAck)
        .unwrap();
    assert!(matches!(
        generator.publish_market_update(&mut broker),
        Err(GeneratorError::Broker(BrokerError::AcknowledgementLost))
    ));
    generator.publish_market_update(&mut broker).unwrap();
    assert_eq!(generator, expected);
    let records = broker.records("letf.mkt_raw", 0).unwrap();
    assert_eq!(records.len(), 4);
    assert_eq!(records[2].key, records[3].key);
    assert_eq!(records[2].payload, records[3].payload);
}

#[test]
fn rejected_trades_keep_their_basis_and_amount_when_quotes_advance_before_retry() {
    let (mut broker, mut generator) = setup(LetfGeneratorConfig::default());
    broker
        .inject_send_fault("letf.positions", SendFault::Reject)
        .unwrap();
    assert!(matches!(
        generator.publish_trade(&mut broker),
        Err(GeneratorError::Broker(BrokerError::SendRejected))
    ));
    for _ in 0..6 {
        generator.publish_market_update(&mut broker).unwrap();
    }
    assert_ne!(generator.prices()[0], 50.0);
    generator.publish_trade(&mut broker).unwrap();
    let first = trade(&broker.records("letf.positions", 0).unwrap()[0]);
    assert_eq!(first.trade_id, "5");
    assert_eq!(first.stock, "AAPL");
    assert_eq!(first.stock_value, Some(50.0));
    let (mut reference_broker, mut reference) = setup(LetfGeneratorConfig::default());
    reference.publish_trade(&mut reference_broker).unwrap();
    assert_eq!(
        broker.records("letf.positions", 0).unwrap()[0].payload,
        reference_broker.records("letf.positions", 0).unwrap()[0].payload
    );
    generator.publish_trade(&mut broker).unwrap();
    let second = trade(&broker.records("letf.positions", 0).unwrap()[1]);
    assert_eq!(second.trade_id, "10");
    assert_eq!(second.stock, "NVDA");
    assert_eq!(second.stock_value, Some(generator.prices()[1]));
}

#[test]
fn checkpointing_preserves_pending_trades_and_future_market_paths() {
    let (mut broker, mut generator) = setup(LetfGeneratorConfig::default());
    broker
        .inject_send_fault("letf.positions", SendFault::LoseAck)
        .unwrap();
    assert!(matches!(
        generator.publish_trade(&mut broker),
        Err(GeneratorError::Broker(BrokerError::AcknowledgementLost))
    ));
    let mut restored_broker = broker.clone();
    let mut restored = generator.clone();
    for (broker, generator) in [
        (&mut broker, &mut generator),
        (&mut restored_broker, &mut restored),
    ] {
        for _ in 0..20 {
            generator.publish_market_update(broker).unwrap();
            generator.publish_trade(broker).unwrap();
            broker.advance(5).unwrap();
        }
        let records = broker.records("letf.positions", 0).unwrap();
        assert_eq!(records[0].payload, records[1].payload);
        assert_eq!(trade(&records[2]).trade_id, "10");
    }
    assert_eq!(generator, restored);
    assert_eq!(broker, restored_broker);
}

#[test]
fn delayed_quotes_follow_broker_virtual_time() {
    let (mut broker, mut generator) = setup(LetfGeneratorConfig::default());
    let consumer = broker
        .subscribe(ConsumerConfig {
            reset: OffsetReset::Earliest,
            ..ConsumerConfig::new("letf.mkt_raw", "market-ingress")
        })
        .unwrap();
    broker
        .inject_send_fault("letf.mkt_raw", SendFault::Delay(10))
        .unwrap();
    for _ in 0..2 {
        generator.publish_market_update(&mut broker).unwrap();
    }
    assert!(broker.poll(consumer).unwrap().is_none());
    broker.advance(10).unwrap();
    for symbol in ["AAPL", "NVDA"] {
        assert_eq!(quote(&broker.poll(consumer).unwrap().unwrap()).0, symbol);
    }
}

#[tokio::test]
async fn generated_quotes_and_positions_can_price_both_stocks_with_the_real_trade_type() {
    let (mut broker, mut generator) = setup(LetfGeneratorConfig::default());
    let market = Arc::new(LETFMarketType::new("generated-market".into()));
    let quotes = broker
        .subscribe(ConsumerConfig::new("letf.mkt_raw", "market-ingress"))
        .unwrap();
    let positions = broker
        .subscribe(ConsumerConfig::new("letf.positions", "trade-ingress"))
        .unwrap();
    for round in 0..100 {
        for _ in 0..2 {
            generator.publish_market_update(&mut broker).unwrap();
            let record = broker.poll(quotes).unwrap().unwrap();
            let (key, value): (LETFMarketTypes, f64) =
                serde_json::from_slice(record.payload.as_deref().unwrap()).unwrap();
            market.insert(key, value).await;
        }
        for stock in ["AAPL", "NVDA"] {
            generator.publish_trade(&mut broker).unwrap();
            let record = broker.poll(positions).unwrap().unwrap();
            let trade = trade(&record);
            assert_eq!(trade.stock, stock);
            assert_eq!(
                trade.trade_id,
                (5 + (round * 2 + if stock == "AAPL" { 0 } else { 1 }) * 5).to_string()
            );
            // Capturing the current stock as basis makes a new LETF start at par.
            assert_eq!(trade.price(market.clone()).await, Some(0.0));
            assert!(!trade.pv01(market.clone()).await.is_empty());
        }
        broker.advance(1).unwrap();
    }
    assert_eq!(broker.records("letf.mkt_raw", 0).unwrap().len(), 200);
    assert_eq!(broker.records("letf.positions", 0).unwrap().len(), 200);
}

#[test]
fn invalid_configs_are_rejected_before_a_generator_is_created() {
    let valid = LetfGeneratorConfig::default();
    let mut invalid = Vec::new();
    for floor in [0.0, -1.0, f64::NAN, f64::INFINITY] {
        invalid.push(LetfGeneratorConfig {
            price_floor: floor,
            ..valid.clone()
        });
    }
    for volatility in [-1.0, f64::NAN, f64::INFINITY] {
        invalid.push(LetfGeneratorConfig {
            volatility,
            ..valid.clone()
        });
    }
    for limit in [0.0, -1.0, f64::NAN, f64::INFINITY] {
        invalid.push(LetfGeneratorConfig {
            max_trade_amount: limit,
            ..valid.clone()
        });
    }
    for price in [9.0, f64::NAN, f64::INFINITY] {
        invalid.push(LetfGeneratorConfig {
            stocks: [
                StockConfig::new("AAPL", price),
                StockConfig::new("NVDA", 55.0),
            ],
            ..valid.clone()
        });
    }
    invalid.extend([
        LetfGeneratorConfig {
            market_topic: " ".into(),
            ..valid.clone()
        },
        LetfGeneratorConfig {
            positions_topic: "".into(),
            ..valid.clone()
        },
        LetfGeneratorConfig {
            market_topic: valid.positions_topic.clone(),
            ..valid.clone()
        },
        LetfGeneratorConfig {
            stocks: [
                StockConfig::new("AAPL", 50.0),
                StockConfig::new("AAPL", 55.0),
            ],
            ..valid.clone()
        },
        LetfGeneratorConfig {
            stocks: [StockConfig::new("", 50.0), StockConfig::new("NVDA", 55.0)],
            ..valid.clone()
        },
        LetfGeneratorConfig {
            beta: f64::NAN,
            ..valid
        },
    ]);
    for config in invalid {
        assert!(
            matches!(
                LetfMarketGenerator::new(config.clone()),
                Err(GeneratorError::InvalidConfig(_))
            ),
            "accepted {config:?}"
        );
    }
}

#[test]
fn overflow_and_missing_topics_return_errors_without_publishing() {
    let (mut broker, mut generator) = setup(LetfGeneratorConfig {
        first_trade_id: u64::MAX,
        ..LetfGeneratorConfig::default()
    });
    let before = generator.clone();
    assert!(matches!(
        generator.publish_trade(&mut broker),
        Err(GeneratorError::TradeIdOverflow)
    ));
    assert_eq!(generator, before);
    assert!(broker.records("letf.positions", 0).unwrap().is_empty());
    let mut empty_broker = Broker::new();
    assert!(matches!(
        generator.publish_market_update(&mut empty_broker),
        Err(GeneratorError::Broker(BrokerError::UnknownTopic(_)))
    ));
    assert_eq!(generator, before);
}
