//! Run with: cargo test --lib dst::server_example -- --nocapture
//!
//! This runs the production New -> Current actors, batch pricer, admission
//! permits, snapshot adoption, and publication retry policy. Only Kafka ingress
//! and the PortfolioPublisher transport are replaced. Focused examples below
//! show snapshot adoption in SingleBuffer and local pricing in DoubleBuffer.
//! See dst/README.md for inputs, expected values and individual run commands.
//!
//! Time is frozen on a single-thread Tokio runtime. The harness serializes input
//! steps and waits for completions without sleeping, keeping the runtime runnable
//! to prevent Tokio's automatic clock advancement. One broker tick = one ms here.
//! Stable market names and sorted result maps remove UUIDs and HashMap wire order.
//! Diagnostics (which read UTC), HTTP, post-processors and run_all are excluded.
//! This is a deterministic scenario, not a general deterministic actor executor.

use super::*;
use crate::all_markets::AllMarkets;
use crate::market::MarketTypeT;
use crate::markets::letf_market::{LETFMarketType, LETFMarketTypes};
use crate::portfolio::PmPortfolio;
use crate::pricer::PricingMetric;
use crate::processor_bulk::PricingStyle;
use crate::processor_curr::{PortfolioPublisher, RTOperatingMode, SharedPublisher};
use crate::processor_flow::{Endpoint, Processor, Role};
use crate::processor_msg::{
    PNStateDistr, ProcessorMessage, ProcessorMiddleMessageStates, TradeEvent,
};
use crate::throttle::ThrottleConfig;
use crate::trade::BaseTrade;
use crate::trades::trade_letf::{LETFTrade, TradeTypes};
use ractor::{async_trait, Actor};
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::Semaphore;
use tokio::task::JoinHandle;
use tokio::time::Instant;

const MARKET: &str = "letf.mkt_raw";
const POSITIONS: &str = "letf.positions";
const RESULTS: &str = "letf.risk";

/// Same metric-key/JSON-value format as KafkaPublisher, with stable key ordering.
struct SimPublisher(Arc<Mutex<Broker>>);

#[async_trait]
impl PortfolioPublisher for SimPublisher {
    async fn publish(&self, portfolio: PmPortfolio) -> Result<(), String> {
        let ordered: BTreeMap<_, BTreeMap<_, _>> = portfolio
            .iter()
            .map(|(metric, values)| {
                (
                    metric.to_string(),
                    values.iter().map(|(k, v)| (k.clone(), *v)).collect(),
                )
            })
            .collect();
        for (metric, values) in ordered {
            let payload = serde_json::to_vec(&values).map_err(|e| e.to_string())?;
            self.0
                .lock()
                .unwrap()
                .send(SendRecord::new(RESULTS, payload).key(metric.into_bytes()))
                .map_err(|e| e.to_string())?;
        }
        Ok(())
    }
}

/// Test harness handle for one real production processor actor.
///
/// Keeps ingress controls, the actor task and message counters together so the
/// simulation can order inputs, observe progress and explicitly shut down the
/// actor. Determinism relies on the caller's paused single-thread runtime and
/// ordered schedule; this wrapper does not implement an actor executor.
struct SimActor {
    /// Actor mailbox plus shared trade admission, snapshot admission and latest
    /// market slot. Tests use the same capacity controls as production ingress.
    endpoint: Endpoint<TradeTypes, LETFMarketType>,
    /// Actor lifetime task, awaited by `stop`; dropping the handle alone does
    /// not stop the running actor.
    task: JoinHandle<()>,
    /// Cumulative message-handler entry counts shared with the processor.
    /// These observe protocol activity, not necessarily successful work.
    counts: Arc<PNStateDistr>,
}

impl SimActor {
    /// Spawn a processor with default throttle limits, one incoming snapshot
    /// permit, an empty latest-market slot and its own market registry.
    ///
    /// `name` labels the processor; `role` selects its scheduling responsibilities.
    /// New forwards portfolio snapshots through `below`, while a terminal Current
    /// publishes through `publisher`. `operating_mode` controls whether Current
    /// prices incoming trades locally or relies on upstream coverage.
    ///
    /// Use sequential pricing and disable the diagnostic reporter, which reads
    /// wall-clock time. Enable PV and PV01, then wait at fixed virtual time for
    /// the metric message to be handled. No market or trade is supplied here.
    /// Requires a paused single-thread Tokio runtime; startup/send errors panic.
    async fn start(
        name: &str,
        role: Role,
        below: Option<Endpoint<TradeTypes, LETFMarketType>>,
        publisher: Option<SharedPublisher>,
        operating_mode: RTOperatingMode,
    ) -> Self {
        let config = ThrottleConfig::default();
        let admission = Arc::new(Semaphore::new(config.capacity));
        let snapshots = Arc::new(Semaphore::new(1));
        let market_slot = Arc::new(Mutex::new(None));
        let counts = Arc::new(PNStateDistr::new());
        let processor = Processor {
            processor_name: name.into(),
            role,
            below,
            publisher,
            operating_mode,
            all_markets: Arc::new(AllMarkets::new()),
            reporter: None,
            state_distr: counts.clone(),
            pricing_mode: PricingStyle::Sequential,
            config,
            admission: admission.clone(),
            snapshots: snapshots.clone(),
            market_slot: market_slot.clone(),
        };
        let (actor, task) = Actor::spawn(None, processor, ()).await.unwrap();
        actor
            .send_message(ProcessorMessage::Metric(vec![
                PricingMetric::PV,
                PricingMetric::PV01,
            ]))
            .unwrap();
        let actor = Self {
            endpoint: Endpoint {
                actor,
                admission,
                snapshots,
                market_slot,
            },
            task,
            counts,
        };
        until(|| actor.count(ProcessorMiddleMessageStates::Metric) == 1).await;
        actor
    }

    /// Read the cumulative number of handler entries for this message variant.
    /// Counting occurs before message validation and state changes, so rejected
    /// snapshots and obsolete completions also count. Under this test's
    /// single-thread schedule, a handler runs without yielding after incrementing
    /// the counter; worker and publication completion need their own barriers.
    fn count(&self, message: ProcessorMiddleMessageStates) -> u64 {
        *self.counts.get(&message).unwrap()
    }

    /// Enqueue a scheduling check without advancing virtual time or waiting for
    /// handling. Used after a clock advance or releasing snapshot capacity;
    /// normal pacing and retry deadlines still apply. Panics if the mailbox closed.
    fn wake(&self) {
        self.endpoint
            .actor
            .send_message(ProcessorMessage::Wake)
            .unwrap();
    }

    /// Request actor shutdown and wait for its task to exit at fixed virtual
    /// time. Shutdown closes admission and cancels outstanding workers/timers;
    /// it does not drain pending trades or publications. Panics on stalled
    /// shutdown or a failed actor task. Dropping `SimActor` alone does not call this.
    async fn stop(self) {
        self.endpoint.actor.stop(None);
        until(|| self.task.is_finished()).await;
        self.task.await.unwrap();
    }
}

/// A bounded progress check, not a sleep: virtual time must stay frozen while
/// the actors and their workers finish the current input step.
async fn until(mut ready: impl FnMut() -> bool) {
    let now = Instant::now();
    for _ in 0..10_000 {
        assert_eq!(Instant::now(), now, "unexpected automatic clock advance");
        if ready() {
            return;
        }
        tokio::task::yield_now().await;
    }
    panic!("simulation made no progress at fixed virtual time");
}

struct Simulation {
    broker: Arc<Mutex<Broker>>,
    generator: LetfMarketGenerator,
    quotes: ConsumerId,
    positions: ConsumerId,
    market: LETFMarketType,
    trades: BTreeMap<String, LETFTrade>,
    deliveries: u64,
    new: SimActor,
    current: SimActor,
}

impl Simulation {
    /// Create a seeded New -> Current pipeline with Current in single-buffer
    /// mode, so it adopts New's results instead of pricing incoming trades locally.
    /// Call from a single-thread Tokio runtime with its test clock paused.
    async fn new(seed: u64) -> Self {
        Self::with_mode(seed, RTOperatingMode::SingleBuffer).await
    }

    /// Create the broker, ingress consumers, seeded generator and real actors.
    /// `mode` selects Current's buffering policy; New always supplies upstream
    /// snapshots. Both actors start with PV and PV01 enabled, sequential pricing
    /// and no diagnostic reporter. No quotes or positions are published here.
    async fn with_mode(seed: u64, mode: RTOperatingMode) -> Self {
        let mut broker = Broker::new();
        for topic in [MARKET, POSITIONS, RESULTS] {
            broker.create_topic(topic, 1).unwrap();
        }
        let quotes = broker.subscribe(consumer(MARKET)).unwrap();
        let positions = broker.subscribe(consumer(POSITIONS)).unwrap();
        let broker = Arc::new(Mutex::new(broker));
        let current = SimActor::start(
            "dst-current",
            Role::Current,
            None,
            Some(Arc::new(SimPublisher(broker.clone()))),
            mode,
        )
        .await;
        let new = SimActor::start(
            "dst-new",
            Role::New,
            Some(current.endpoint.clone()),
            None,
            RTOperatingMode::SingleBuffer,
        )
        .await;
        Self {
            broker,
            generator: LetfMarketGenerator::new(LetfGeneratorConfig {
                seed,
                ..Default::default()
            })
            .unwrap(),
            quotes,
            positions,
            market: LETFMarketType::new("dst-market-0".into()),
            trades: BTreeMap::new(),
            deliveries: 0,
            new,
            current,
        }
    }

    /// Append `count` seeded quote updates, alternating between the generator's
    /// two stocks. This neither delivers them to New nor advances virtual time;
    /// call `deliver_quotes` once the records are visible. Send failures panic.
    fn generate_quotes(&mut self, count: usize) {
        for _ in 0..count {
            self.generator
                .publish_market_update(&mut self.broker.lock().unwrap())
                .unwrap();
        }
    }

    /// Drain currently visible quotes, apply and commit each update, and offer
    /// each complete market snapshot to New without yielding between records.
    /// Endpoint's one-slot mailbox coalesces the burst before New handles it.
    ///
    /// Wait for a market notification to be handled and enqueue a bootstrap Wake,
    /// without advancing time. This does not wait for pricing or publication;
    /// use `publication` for that boundary. Panics if no quote is visible.
    async fn deliver_quotes(&mut self) {
        let before = self.new.count(ProcessorMiddleMessageStates::NewMarket);
        let mut delivered = 0;
        loop {
            let record = self.broker.lock().unwrap().poll(self.quotes).unwrap();
            let Some(record) = record else { break };
            let update: (LETFMarketTypes, f64) =
                serde_json::from_slice(record.payload.as_deref().unwrap()).unwrap();
            // Deliberately synchronous: do not yield between burst snapshots.
            self.market.market.insert(update.0, update.1);
            self.market.market_name = format!("dst-market-{}", record.location.offset + 1);
            self.ack(self.quotes, &record);
            self.new
                .endpoint
                .market(Arc::new(self.market.clone()))
                .unwrap();
            delivered += 1;
        }
        assert!(delivered > 0, "no visible quote to deliver");
        until(|| self.new.count(ProcessorMiddleMessageStates::NewMarket) > before).await;
        // Bootstrap has no trades: New needs a further pump to forward its empty
        // initial portfolio. A scheduled Wake would do the same on the next tick.
        self.new.wake();
    }

    /// Publish one seeded LETF position, then admit the next visible position
    /// record through `admit_trade`. Intended for schedules with no older queued
    /// positions; it does not wait for the resulting portfolio publication.
    async fn generate_and_admit_trade(&mut self) {
        self.generator
            .publish_trade(&mut self.broker.lock().unwrap())
            .unwrap();
        self.admit_trade().await;
    }

    /// Consume one visible LETF position and fan out the same immutable event to
    /// New, then Current, acquiring their real admission permits. The partition
    /// offset supplies its version; the oracle retains the latest value per ID
    /// while `deliveries` counts replacements and duplicate payloads separately.
    ///
    /// Commit only after both actors admit the event, then wait for both trade
    /// handlers. Pricing, snapshot adoption and publication may still be pending.
    /// Requires available admission capacity to avoid an unscheduled clock advance;
    /// panics on missing/invalid input or transport/admission errors.
    async fn admit_trade(&mut self) {
        let record = self
            .broker
            .lock()
            .unwrap()
            .poll(self.positions)
            .unwrap()
            .unwrap();
        let value: TradeTypes = serde_json::from_slice(record.payload.as_deref().unwrap()).unwrap();
        let TradeTypes::LETF(trade) = &value else {
            panic!("expected LETF")
        };
        self.trades.insert(trade.trade_id.clone(), trade.clone());
        self.deliveries += 1;
        let event = Arc::new(TradeEvent {
            id: value.id(),
            version: record.location.offset + 1,
            value,
            received: Instant::now(),
        });
        // Match TradeProducer: upstream first; acknowledge only after every
        // processor has admitted the same immutable event.
        for target in [&self.new, &self.current] {
            target.endpoint.send_trade(event.clone()).await.unwrap();
        }
        self.ack(self.positions, &record);
        until(|| {
            [&self.new, &self.current]
                .iter()
                .all(|a| a.count(ProcessorMiddleMessageStates::NewTrade) == self.deliveries)
        })
        .await;
    }

    /// Store and immediately commit the offset following this consumed record.
    /// Call only after the ingress step has applied or admitted the record; this
    /// acknowledges ingress, not successful pricing or result publication.
    fn ack(&self, consumer: ConsumerId, record: &Record) {
        let mut broker = self.broker.lock().unwrap();
        broker
            .store_offset(
                consumer,
                record.location.partition,
                record.location.offset + 1,
            )
            .unwrap();
        broker.commit(consumer).unwrap();
    }

    /// Advance both the broker clock and paused Tokio clock by the same amount
    /// (one broker tick per millisecond). Wake each actor and wait for wake
    /// handling so pacing and retry eligibility are checked at the selected time.
    /// Worker and publication completion require separate waits.
    async fn advance(&self, milliseconds: u64) {
        self.broker.lock().unwrap().advance(milliseconds).unwrap();
        tokio::time::advance(Duration::from_millis(milliseconds)).await;
        // Explicitly pump at the selected instant, regardless of timer granularity.
        for actor in [&self.new, &self.current] {
            let before = actor.count(ProcessorMiddleMessageStates::Wake);
            actor.wake();
            until(|| actor.count(ProcessorMiddleMessageStates::Wake) > before).await;
        }
    }

    /// At fixed virtual time, wait for Current's cumulative `PublishDone` count
    /// to equal `number`. Failed attempts and empty bootstrap portfolios count
    /// too; this is not a count of successful broker appends. Panics if the actor
    /// overshoots or cannot reach the count without another scheduled input/tick.
    async fn publication(&self, number: u64) {
        until(|| {
            self.current
                .count(ProcessorMiddleMessageStates::PublishDone)
                >= number
        })
        .await;
        assert_eq!(
            self.current
                .count(ProcessorMiddleMessageStates::PublishDone),
            number
        );
    }

    /// Check the latest successful PV/PV01 record pair against an independent
    /// formula using the latest position per ID and the applied market. Compare
    /// keys exactly and finite values with relative/absolute tolerance of 1e-12
    /// for JSON rounding, then verify both actors returned all admission permits.
    /// Call after the expected portfolio has finished publishing and processing;
    /// requires a complete metric pair, quoted stocks and position basis prices.
    async fn check_results(&self) {
        let mut pv = BTreeMap::new();
        let mut pv01 = BTreeMap::new();
        for trade in self.trades.values() {
            let spot = self
                .market
                .get(&LETFMarketTypes::Stock(trade.stock.clone()))
                .await
                .unwrap();
            let basis = trade.stock_value.unwrap();
            pv.insert(
                trade.trade_id.clone(),
                trade.beta * trade.amount * (spot / basis - 1.0),
            );
            *pv01.entry(trade.stock.clone()).or_insert(0.0) += trade.beta * trade.amount / basis;
        }
        let broker = self.broker.lock().unwrap();
        let records = broker.records(RESULTS, 0).unwrap();
        for (record, (metric, expected)) in records[records.len() - 2..]
            .iter()
            .zip([("PV", pv), ("PV01", pv01)])
        {
            assert_eq!(record.key.as_deref(), Some(metric.as_bytes()));
            let actual: BTreeMap<String, f64> =
                serde_json::from_slice(record.payload.as_deref().unwrap()).unwrap();
            assert_eq!(
                actual.keys().collect::<Vec<_>>(),
                expected.keys().collect::<Vec<_>>()
            );
            for (key, expected) in expected {
                let actual = actual[&key];
                // JSON decoding can round by a ULP. The replay assertion below
                // still requires exact wire bytes, without a numeric tolerance.
                assert!(
                    actual.is_finite()
                        && (actual - expected).abs() <= 1e-12 * expected.abs().max(1.0),
                    "{metric}[{key}]: got {actual}, expected {expected}"
                );
            }
        }
        for actor in [&self.new, &self.current] {
            assert_eq!(
                actor.endpoint.admission.available_permits(),
                ThrottleConfig::default().capacity
            );
        }
    }

    /// Append an explicit AAPL quote without consuming the generator's RNG or
    /// changing its price state. Does not apply the quote or advance time; call
    /// `deliver_quotes` when ready. Broker send failures panic.
    fn quote(&self, price: f64) {
        let payload = serde_json::to_vec(&(LETFMarketTypes::Stock("AAPL".into()), price)).unwrap();
        self.broker
            .lock()
            .unwrap()
            .send(SendRecord::new(MARKET, payload).key(b"AAPL"))
            .unwrap();
    }

    /// Publish and admit a fixed AAPL LETF fixture: ID `5`, the supplied quantity,
    /// beta 2 and basis 50. Repeated calls replace the same economic position;
    /// each consumed record gets a newer version. Requires no older position
    /// backlog; returns after admission/handling, before publication completes.
    async fn position(&mut self, amount: f64) {
        let value = TradeTypes::LETF(LETFTrade {
            trade_id: "5".into(),
            stock: "AAPL".into(),
            amount,
            beta: 2.0,
            stock_value: Some(50.0),
        });
        let payload = serde_json::to_vec(&value).unwrap();
        self.broker
            .lock()
            .unwrap()
            .send(SendRecord::new(POSITIONS, payload).key(b"5"))
            .unwrap();
        self.admit_trade().await;
    }

    /// Clone the complete partition-zero results log in append order, including
    /// records not yet visible to consumers. Does not poll, commit or advance time.
    fn results(&self) -> Vec<Record> {
        self.broker
            .lock()
            .unwrap()
            .records(RESULTS, 0)
            .unwrap()
            .to_vec()
    }

    /// Assert that the latest complete PV/PV01 pair contains only trade `5` and
    /// AAPL exposure, matching the supplied values within absolute tolerance
    /// 1e-12. Intended for the fixed single-position fixture after publication;
    /// unlike `check_results`, this does not inspect admission permits.
    fn assert_values(&self, pv: f64, pv01: f64) {
        let records = self.results();
        for (record, (metric, key, expected)) in records[records.len() - 2..]
            .iter()
            .zip([("PV", "5", pv), ("PV01", "AAPL", pv01)])
        {
            assert_eq!(record.key.as_deref(), Some(metric.as_bytes()));
            let values: BTreeMap<String, f64> =
                serde_json::from_slice(record.payload.as_deref().unwrap()).unwrap();
            assert_eq!(
                values.len(),
                1,
                "{metric} must contain exactly one contribution"
            );
            assert!(
                (values[key] - expected).abs() < 1e-12,
                "{metric}: {values:?}, expected {expected}"
            );
        }
    }

    /// Consume the harness and stop New, then Current, waiting for their actor
    /// tasks to exit at fixed virtual time. This is shutdown, not a drain: wait
    /// for any expected results before calling it. Actor shutdown cancels workers
    /// and timers; dropping the remaining harness fields releases broker state.
    async fn stop(self) {
        self.new.stop().await;
        self.current.stop().await;
    }
}

fn consumer(topic: &str) -> ConsumerConfig {
    ConsumerConfig {
        reset: OffsetReset::Earliest,
        auto_store: false,
        ..ConsumerConfig::new(topic, format!("dst-{topic}"))
    }
}

/// Before a market exists, both actors retain the trade and its admission
/// permit. At spot 55, New computes 2*10*(55/50-1) = 2 and exposure 20/50 = 0.4.
/// Current's receipt of that snapshot, with zero local pricing completions,
/// demonstrates SingleBuffer adoption rather than duplicate calculation.
#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn trades_wait_for_market_then_current_adopts_new_results() {
    let mut sim = Simulation::new(42).await;
    sim.position(10.0).await;
    assert!(sim.results().is_empty());
    for actor in [&sim.new, &sim.current] {
        assert_eq!(actor.count(ProcessorMiddleMessageStates::PricingDone), 0);
        assert_eq!(
            actor.endpoint.admission.available_permits(),
            ThrottleConfig::default().capacity - 1
        );
    }
    sim.quote(55.0);
    sim.deliver_quotes().await;
    sim.publication(1).await;
    sim.assert_values(2.0, 0.4);
    sim.check_results().await;
    assert_eq!(sim.new.count(ProcessorMiddleMessageStates::PricingDone), 1);
    assert_eq!(
        sim.current
            .count(ProcessorMiddleMessageStates::NewTradePortfolio),
        1
    );
    assert_eq!(
        sim.current.count(ProcessorMiddleMessageStates::PricingDone),
        0
    );
    println!("market wait: no output before quotes; New prices PV=2, PV01=0.4; Current adopts without repricing");
    sim.stop().await;
}

/// A replacement uses the same trade ID and a newer ingress version. Resending
/// its identical wire payload is another version, not another economic position.
/// Quantity 10 -> 20 changes PV 2 -> 4 and exposure 0.4 -> 0.8, never 6 or 1.2.
#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn trade_replacement_and_duplicate_delivery_do_not_double_count() {
    let mut sim = Simulation::new(42).await;
    sim.quote(55.0);
    sim.deliver_quotes().await;
    sim.publication(1).await;
    for (publication, amount, pv, exposure) in [
        (2, 10.0, 2.0, 0.4),
        (3, 20.0, 4.0, 0.8),
        (4, 20.0, 4.0, 0.8),
    ] {
        sim.position(amount).await;
        sim.publication(publication).await;
        sim.assert_values(pv, exposure);
        sim.check_results().await;
    }
    let broker = sim.broker.lock().unwrap();
    let positions = broker.records(POSITIONS, 0).unwrap();
    assert_eq!(positions.len(), 3);
    assert_eq!(positions[1].payload, positions[2].payload);
    assert_eq!(broker.position(sim.positions, 0).unwrap(), 3);
    assert_eq!(sim.deliveries, 3);
    assert_eq!(sim.trades.len(), 1);
    drop(broker);
    assert_eq!(sim.new.count(ProcessorMiddleMessageStates::PricingDone), 3);
    assert_eq!(
        sim.current
            .count(ProcessorMiddleMessageStates::NewTradePortfolio),
        4
    );
    assert_eq!(
        sim.current.count(ProcessorMiddleMessageStates::PricingDone),
        0
    );
    println!("replacement: quantity 10 -> 20 -> 20; PV 2 -> 4 -> 4; PV01 0.4 -> 0.8 -> 0.8; one trade ID");
    sim.stop().await;
}

/// Both quote records survive in the broker. Offering their snapshots without
/// yielding replaces New's one-slot input, so only spot 60 reaches pricing and
/// Current publishes PV 4, with no intermediate spot-55 PV 2 publication.
#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn quote_burst_coalesces_before_new_reprices_and_current_adopts() {
    let mut sim = Simulation::new(42).await;
    sim.quote(50.0);
    sim.deliver_quotes().await;
    sim.publication(1).await;
    sim.position(10.0).await;
    sim.publication(2).await;
    sim.assert_values(0.0, 0.4);
    let before = sim.results().len();
    let notifications = sim.new.count(ProcessorMiddleMessageStates::NewMarket);
    let pricing = sim.new.count(ProcessorMiddleMessageStates::PricingDone);
    let snapshots = sim
        .current
        .count(ProcessorMiddleMessageStates::NewTradePortfolio);
    sim.quote(55.0);
    sim.quote(60.0);
    sim.deliver_quotes().await;
    sim.publication(3).await;
    sim.assert_values(4.0, 0.4);
    sim.check_results().await;
    assert_eq!(
        sim.new.count(ProcessorMiddleMessageStates::NewMarket),
        notifications + 1
    );
    assert_eq!(
        sim.new.count(ProcessorMiddleMessageStates::PricingDone),
        pricing + 1
    );
    assert_eq!(
        sim.current
            .count(ProcessorMiddleMessageStates::NewTradePortfolio),
        snapshots + 1
    );
    assert_eq!(
        sim.current.count(ProcessorMiddleMessageStates::PricingDone),
        0
    );
    assert_eq!(sim.results().len(), before + 2);
    assert_eq!(
        sim.broker.lock().unwrap().records(MARKET, 0).unwrap().len(),
        3
    );
    println!(
        "quote burst: raw spots 55, 60 retained; one New refresh; Current receives PV=4, PV01=0.4"
    );
    sim.stop().await;
}

/// Hold the existing snapshot semaphore, not the actor or a fake pricing result.
/// DoubleBuffer Current can price a new trade on its previously accepted market
/// while New's calculated snapshot waits. Releasing the gate lets New catch up;
/// a later market refresh then proves that Current adopts New's updated price.
#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn double_buffer_current_prices_while_new_snapshot_waits_then_adopts() {
    let mut sim = Simulation::with_mode(42, RTOperatingMode::DoubleBuffer).await;
    sim.quote(50.0);
    sim.deliver_quotes().await;
    sim.publication(1).await;
    let snapshots = sim
        .current
        .count(ProcessorMiddleMessageStates::NewTradePortfolio);
    let gate = sim
        .current
        .endpoint
        .snapshots
        .clone()
        .try_acquire_owned()
        .unwrap();
    sim.position(10.0).await;
    sim.publication(2).await;
    until(|| sim.new.count(ProcessorMiddleMessageStates::PricingDone) == 1).await;
    assert_eq!(
        sim.current.count(ProcessorMiddleMessageStates::PricingDone),
        1
    );
    assert_eq!(
        sim.current
            .count(ProcessorMiddleMessageStates::NewTradePortfolio),
        snapshots
    );
    sim.assert_values(0.0, 0.4);
    sim.check_results().await;
    drop(gate);
    sim.new.wake();
    sim.publication(3).await;
    assert_eq!(
        sim.current
            .count(ProcessorMiddleMessageStates::NewTradePortfolio),
        snapshots + 1
    );
    sim.assert_values(0.0, 0.4);
    sim.check_results().await;
    sim.quote(60.0);
    sim.deliver_quotes().await;
    sim.publication(4).await;
    sim.assert_values(4.0, 0.4);
    sim.check_results().await;
    assert_eq!(
        sim.current
            .count(ProcessorMiddleMessageStates::NewTradePortfolio),
        snapshots + 2
    );
    assert_eq!(sim.new.count(ProcessorMiddleMessageStates::PricingDone), 2);
    assert_eq!(
        sim.current.count(ProcessorMiddleMessageStates::PricingDone),
        1
    );
    println!("double buffer: Current locally prices PV=0 while New delivery waits; adoption preserves PV=0; New refresh at 60 yields PV=4");
    sim.stop().await;
}

async fn run(seed: u64) -> Broker {
    let mut sim = Simulation::new(seed).await;
    sim.generate_quotes(2); // AAPL=50, NVDA=55.
    sim.deliver_quotes().await;
    sim.publication(1).await; // Empty bootstrap snapshot; no metric records yet.
    for publication in 2..=3 {
        sim.generate_and_admit_trade().await;
        sim.publication(publication).await;
        sim.check_results().await; // New positions start at zero PV.
    }

    // The next AAPL quote is acknowledged now but invisible for ten ticks.
    sim.broker
        .lock()
        .unwrap()
        .inject_send_fault(MARKET, SendFault::Delay(10))
        .unwrap();
    sim.generate_quotes(1);
    sim.advance(9).await;
    assert!(sim
        .broker
        .lock()
        .unwrap()
        .poll(sim.quotes)
        .unwrap()
        .is_none());
    assert_eq!(
        sim.current.count(ProcessorMiddleMessageStates::PublishDone),
        3
    );
    sim.advance(1).await;

    // Exercise the production Current actor's retry, not a harness resend.
    let published = sim
        .broker
        .lock()
        .unwrap()
        .records(RESULTS, 0)
        .unwrap()
        .len();
    sim.broker
        .lock()
        .unwrap()
        .inject_send_fault(RESULTS, SendFault::Reject)
        .unwrap();
    sim.deliver_quotes().await;
    sim.publication(4).await; // Failed send; latest portfolio must be retained.
    assert_eq!(
        sim.broker
            .lock()
            .unwrap()
            .records(RESULTS, 0)
            .unwrap()
            .len(),
        published
    );
    sim.advance(199).await;
    assert_eq!(
        sim.current.count(ProcessorMiddleMessageStates::PublishDone),
        4
    );
    sim.advance(1).await; // First retry backoff is 200 ms.
    sim.publication(5).await;
    sim.check_results().await;

    for publication in 6..=10 {
        sim.advance(10).await;
        sim.generate_quotes(2);
        sim.deliver_quotes().await;
        sim.publication(publication).await;
        sim.check_results().await;
    }

    sim.new.stop().await;
    sim.current.stop().await;
    let mut broker = sim.broker.lock().unwrap();
    // A restarted ingress group must resume after the two admitted positions.
    broker.close(sim.positions).unwrap();
    let restarted = broker.subscribe(consumer(POSITIONS)).unwrap();
    assert_eq!(broker.position(restarted, 0).unwrap(), 2);
    assert!(broker.poll(restarted).unwrap().is_none());
    broker.close(restarted).unwrap();
    broker.close(sim.quotes).unwrap();
    assert_eq!(broker.records(MARKET, 0).unwrap().len(), 13);
    assert_eq!(broker.records(RESULTS, 0).unwrap().len(), 16);
    broker.clone()
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn real_server_pipeline_replays_with_delayed_quotes_and_a_publication_retry() {
    let first = run(42).await;
    assert_eq!(
        first,
        run(42).await,
        "same seed and schedule must replay byte for byte"
    );
    let different = run(43).await;
    assert_ne!(
        first.records(RESULTS, 0).unwrap(),
        different.records(RESULTS, 0).unwrap()
    );
    for record in first.records(RESULTS, 0).unwrap() {
        println!(
            "tick={:3} metric={} {}",
            record.produced_at,
            std::str::from_utf8(record.key.as_deref().unwrap()).unwrap(),
            std::str::from_utf8(record.payload.as_deref().unwrap()).unwrap(),
        );
    }
    println!(
        "seed=42 replay identical; seed=43 differs; delay, retry and committed offsets verified"
    );
}
