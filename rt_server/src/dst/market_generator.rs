//! Seeded, two-stock version of the Python LETF market and trade producers.

use super::{Broker, BrokerError, Location, SendRecord};
use crate::markets::letf_market::LETFMarketTypes;
use crate::trades::trade_letf::{LETFTrade, TradeTypes};
use std::fmt;

#[derive(Clone, Debug, PartialEq)]
pub struct StockConfig {
    pub symbol: String,
    pub initial_price: f64,
}

impl StockConfig {
    pub fn new(symbol: impl Into<String>, initial_price: f64) -> Self {
        Self {
            symbol: symbol.into(),
            initial_price,
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct LetfGeneratorConfig {
    pub stocks: [StockConfig; 2],
    pub market_topic: String,
    pub positions_topic: String,
    pub seed: u64,
    pub price_floor: f64,
    /// Standard deviation of each additive price move (in price units).
    pub volatility: f64,
    pub beta: f64,
    /// Trade quantities are sampled uniformly between zero and this limit.
    pub max_trade_amount: f64,
    /// Numeric IDs advance by five, leaving room for the trade's hedge legs.
    pub first_trade_id: u64,
}

impl Default for LetfGeneratorConfig {
    fn default() -> Self {
        Self {
            stocks: [
                StockConfig::new("AAPL", 50.0),
                StockConfig::new("NVDA", 55.0),
            ],
            market_topic: "letf.mkt_raw".into(),
            positions_topic: "letf.positions".into(),
            seed: 0,
            price_floor: 10.0,
            volatility: 1.0,
            beta: 2.0,
            max_trade_amount: 100.0,
            first_trade_id: 5,
        }
    }
}

#[derive(Debug)]
pub enum GeneratorError {
    InvalidConfig(&'static str),
    NonFinitePrice,
    TradeIdOverflow,
    Serialization(serde_json::Error),
    Broker(BrokerError),
}

impl fmt::Display for GeneratorError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidConfig(reason) => {
                write!(f, "invalid LETF generator configuration: {reason}")
            }
            Self::NonFinitePrice => write!(f, "generated stock price is not finite"),
            Self::TradeIdOverflow => write!(f, "LETF generator trade ID overflow"),
            Self::Serialization(error) => {
                write!(f, "could not serialize generated message: {error}")
            }
            Self::Broker(error) => write!(f, "could not publish generated message: {error}"),
        }
    }
}

impl std::error::Error for GeneratorError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Serialization(error) => Some(error),
            Self::Broker(error) => Some(error),
            _ => None,
        }
    }
}

impl From<BrokerError> for GeneratorError {
    fn from(error: BrokerError) -> Self {
        Self::Broker(error)
    }
}

impl From<serde_json::Error> for GeneratorError {
    fn from(error: serde_json::Error) -> Self {
        Self::Serialization(error)
    }
}

/// Publishes stock quotes and optional LETF positions for exactly two stocks.
///
/// Each call publishes one message. Quotes and trades independently alternate
/// between the configured stocks, ensuring both participate even in short runs.
/// The first quote for each stock is its initial price; subsequent quotes follow
/// an additive random walk. Trade basis prices capture the latest acknowledged
/// quote (or the initial price before any quote has been published).
///
/// No tasks or timers run in the background. The caller creates topics and
/// chooses operation order, load, and clock advances. Separate RNG streams keep
/// the quote path unchanged when trade publication frequency changes. Clone this
/// generator together with the broker to checkpoint a run.
#[derive(Clone, Debug, PartialEq)]
pub struct LetfMarketGenerator {
    config: LetfGeneratorConfig,
    prices: [f64; 2],
    initialized: [bool; 2],
    next_market_stock: usize,
    next_trade_stock: usize,
    next_trade_id: u64,
    market_rng: SeededRng,
    trade_rng: SeededRng,
    pending_trade: Option<PendingTrade>,
}

#[derive(Clone, Debug, PartialEq)]
struct PendingTrade {
    record: SendRecord,
    next_id: u64,
    next_rng: SeededRng,
}

impl LetfMarketGenerator {
    pub fn new(config: LetfGeneratorConfig) -> Result<Self, GeneratorError> {
        if config.market_topic.trim().is_empty() || config.positions_topic.trim().is_empty() {
            return Err(GeneratorError::InvalidConfig("topics must not be blank"));
        }
        if config.market_topic == config.positions_topic {
            return Err(GeneratorError::InvalidConfig(
                "market and positions topics must differ",
            ));
        }
        if config
            .stocks
            .iter()
            .any(|stock| stock.symbol.trim().is_empty())
            || config.stocks[0].symbol == config.stocks[1].symbol
        {
            return Err(GeneratorError::InvalidConfig(
                "two distinct, nonblank stock symbols are required",
            ));
        }
        if !config.price_floor.is_finite() || config.price_floor <= 0.0 {
            return Err(GeneratorError::InvalidConfig(
                "price floor must be finite and positive",
            ));
        }
        if config.stocks.iter().any(|stock| {
            !stock.initial_price.is_finite() || stock.initial_price < config.price_floor
        }) {
            return Err(GeneratorError::InvalidConfig(
                "initial prices must be finite and at least the price floor",
            ));
        }
        if !config.volatility.is_finite() || config.volatility < 0.0 {
            return Err(GeneratorError::InvalidConfig(
                "volatility must be finite and nonnegative",
            ));
        }
        if !config.beta.is_finite() {
            return Err(GeneratorError::InvalidConfig("beta must be finite"));
        }
        if !config.max_trade_amount.is_finite() || config.max_trade_amount <= 0.0 {
            return Err(GeneratorError::InvalidConfig(
                "maximum trade amount must be finite and positive",
            ));
        }
        Ok(Self {
            prices: [
                config.stocks[0].initial_price,
                config.stocks[1].initial_price,
            ],
            initialized: [false; 2],
            next_market_stock: 0,
            next_trade_stock: 0,
            next_trade_id: config.first_trade_id,
            market_rng: SeededRng(config.seed),
            trade_rng: SeededRng(config.seed ^ 0xd1b54a32d192ed03),
            pending_trade: None,
            config,
        })
    }

    pub fn config(&self) -> &LetfGeneratorConfig {
        &self.config
    }

    /// Prices in configured stock order, without consuming RNG or virtual time.
    pub fn prices(&self) -> [f64; 2] {
        self.prices
    }

    /// Send `[ {"Stock": symbol}, price ]`, matching the Rust ingress tuple and
    /// Python `LETFMarketProducer`. The broker key is the stock symbol.
    ///
    /// State advances only on acknowledgement. Retrying any failed call resends
    /// identical bytes; after LoseAck this can duplicate an appended record.
    pub fn publish_market_update(
        &mut self,
        broker: &mut Broker,
    ) -> Result<Location, GeneratorError> {
        let stock = self.next_market_stock;
        let mut rng = self.market_rng;
        let price = if self.initialized[stock] {
            let proposed = self.prices[stock] + self.config.volatility * rng.normal();
            if !proposed.is_finite() {
                return Err(GeneratorError::NonFinitePrice);
            }
            proposed.max(self.config.price_floor)
        } else {
            self.prices[stock]
        };
        let symbol = &self.config.stocks[stock].symbol;
        let payload = serde_json::to_vec(&(LETFMarketTypes::Stock(symbol.clone()), price))?;
        let location = broker
            .send(SendRecord::new(&self.config.market_topic, payload).key(symbol.as_bytes()))?;
        self.prices[stock] = price;
        self.initialized[stock] = true;
        self.next_market_stock = (stock + 1) % 2;
        self.market_rng = rng;
        Ok(location)
    }

    /// Send an externally tagged `TradeTypes::LETF` position to the positions
    /// topic, keyed by numeric trade ID. Basis uses this stock's current price,
    /// rather than the Python producer's hard-coded 30.0.
    ///
    /// A failed send leaves IDs, stock selection, and RNG unchanged. Its exact
    /// bytes are retained for retry, even if quotes advance in the meantime.
    pub fn publish_trade(&mut self, broker: &mut Broker) -> Result<Location, GeneratorError> {
        if self.pending_trade.is_none() {
            let next_id = self
                .next_trade_id
                .checked_add(5)
                .ok_or(GeneratorError::TradeIdOverflow)?;
            let stock = self.next_trade_stock;
            let mut rng = self.trade_rng;
            let trade_id = self.next_trade_id.to_string();
            let trade = TradeTypes::LETF(LETFTrade {
                trade_id: trade_id.clone(),
                stock: self.config.stocks[stock].symbol.clone(),
                amount: rng.uniform() * self.config.max_trade_amount,
                beta: self.config.beta,
                stock_value: Some(self.prices[stock]),
            });
            let payload = serde_json::to_vec(&trade)?;
            self.pending_trade = Some(PendingTrade {
                record: SendRecord::new(&self.config.positions_topic, payload)
                    .key(trade_id.as_bytes()),
                next_id,
                next_rng: rng,
            });
        }
        let pending = self.pending_trade.as_ref().unwrap();
        let location = broker.send(pending.record.clone())?;
        self.next_trade_id = pending.next_id;
        self.next_trade_stock = (self.next_trade_stock + 1) % 2;
        self.trade_rng = pending.next_rng;
        self.pending_trade = None;
        Ok(location)
    }
}

/// SplitMix64 with fixed constants; no dependency on OS entropy or thread RNG.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct SeededRng(u64);

impl SeededRng {
    fn uniform(&mut self) -> f64 {
        self.0 = self.0.wrapping_add(0x9e3779b97f4a7c15);
        let mut bits = self.0;
        bits = (bits ^ (bits >> 30)).wrapping_mul(0xbf58476d1ce4e5b9);
        bits = (bits ^ (bits >> 27)).wrapping_mul(0x94d049bb133111eb);
        bits ^= bits >> 31;
        // 52 bits and a half-step keep the result strictly inside (0, 1).
        ((bits >> 12) as f64 + 0.5) / 4_503_599_627_370_496.0
    }

    fn normal(&mut self) -> f64 {
        // Sum-of-12-uniforms approximation: mean 0, variance 1, bounded ±6.
        // Avoids platform-dependent log/cos used by Box-Muller. This preserves
        // Python's unit-scale walk behavior, not NumPy's exact distribution/path.
        (0..12).map(|_| self.uniform()).sum::<f64>() - 6.0
    }
}

#[cfg(test)]
#[path = "market_generator_tests.rs"]
mod tests;
