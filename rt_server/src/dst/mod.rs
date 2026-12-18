//! Deterministic substitutes for external services used by simulation tests.
//!
//! The harness owns a [`Broker`] and explicitly orders every operation and clock
//! advance. No broker operation starts tasks, sleeps, reads a clock, or uses RNG.
//! See `dst/README.md` for the modeled Kafka semantics and integration boundary.

mod broker;
mod market_generator;

#[cfg(test)]
mod server_example;

pub use broker::{
    Broker, BrokerError, ConsumerConfig, ConsumerId, Location, OffsetReset, Record, SendFault,
    SendRecord, Tick,
};
pub use market_generator::{GeneratorError, LetfGeneratorConfig, LetfMarketGenerator, StockConfig};
