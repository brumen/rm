# Deterministic Kafka substitute

`rt_server::dst::Broker` replaces Kafka's message storage and delivery inside a
simulation. It is a synchronous, in-memory model with no sockets, tasks, sleeps,
wall clock, random IDs, or external dependencies. The harness owns the broker,
orders operations, and advances virtual time. Repeating that schedule reproduces
deliveries, faults, offsets, and the complete broker state. Clone the broker to
checkpoint a simulation, including queued faults.

This is the first DST component. The production entry point still uses Kafka.
This model does not implement the Kafka wire protocol and cannot be supplied as
a bootstrap address to `rdkafka`. A subsequent step can introduce transport
interfaces for ingress and publication and drive those interfaces from the DST
harness. The server also has real clocks, UUIDs, actor scheduling, and pricing
I/O to control before a complete server run is deterministic.

## Example: trade admission and restart

```rust
use rt_server::dst::{Broker, ConsumerConfig, OffsetReset, SendRecord};

let mut broker = Broker::new();
broker.create_topic("positions", 1)?;
let config = ConsumerConfig {
    reset: OffsetReset::Earliest,
    auto_store: false,
    ..ConsumerConfig::new("positions", "trade-ingress")
};
let consumer = broker.subscribe(config.clone())?;
let trade = br#"{"LETF":{"trade_id":"t1","stock":"AAPL","amount":1.0,"beta":3.0,"stock_value":2.0}}"#;
broker.send(SendRecord::new("positions", trade).key(b"t1"))?;

let record = broker.poll(consumer)?.unwrap();
// Deliver the immutable trade to every processor; only after all admit it:
broker.store_offset(consumer, record.location.partition, record.location.offset + 1)?;
// Explicitly schedule Kafka's periodic auto-commit equivalent:
broker.commit(consumer)?;

broker.close(consumer)?;
let restarted = broker.subscribe(config)?;
assert!(broker.poll(restarted)?.is_none());
# Ok::<(), rt_server::dst::BrokerError>(())
```

## Modeled behavior

- Explicit topics and partition counts; immutable append logs, zero-based
  partition offsets, optional binary keys/payloads, tombstones, and empty values.
  Use the same topics/bytes for trades, market updates, setup requests, and
  results. Nothing parses, normalizes, or drops malformed inputs.
- Independent listener groups, as used by `portfolio_sender.rs`. Name groups
  explicitly instead of generating UUIDs. One consumer per (topic, group) is
  supported; an additional member returns `GroupActive`.
- Configurable earliest/latest reset. Defaults match production: latest and
  auto-store enabled. Existing committed offsets override the reset policy.
  A latest consumer starts at the append-log end, including delayed records.
- Fetch position, locally stored offsets, and committed group offsets are
  separate. Stored/committed values identify the **next** offset. Trade listeners
  disable auto-store and store after admission, matching `trade_sender.rs`.
  Auto-store happens on successful polling; commits always require `commit()`.
  Restart drops local positions/stores and resumes from commits or reset policy.
- `poll()` returns one record or `None` immediately. Stop polling while actor
  admission is full: the broker retains the backlog. Pause/resume is also
  available. `lag()` counts unfetched records, including delayed records.
- Explicit partition routing, fixed FNV-1a key hashing, and unkeyed round robin.
  Consumer polls also use round robin across partitions. Records within each
  partition retain append order; no Kafka-wide ordering guarantee is implied.
- `seek()` replays retained records and clears that partition's local stored
  offset. Commits on other partitions are preserved. Offset validation prevents
  storing beyond the consumer's fetched prefix.
- `records()` inspects complete logs (including invisible records and during
  outages), allowing assertions on all published results.

## Faults and virtual time

`inject_send_fault(topic, fault)` queues FIFO faults for valid sends to that topic:

| Fault | Append | Send result | Consumer effect |
| --- | --- | --- | --- |
| `Reject` | No | `SendRejected` | No new record |
| `LoseAck` | Yes | `AcknowledgementLost` | Normal delivery; retry may duplicate |
| `Delay(ticks)` | Yes | Success | Hidden until virtual time reaches the delay |

Delay models consumer visibility, not an asynchronously pending producer ACK.
Later records in the same partition wait behind a delayed record; other
partitions continue. Time starts at zero and changes only through `advance()`;
ticks have no fixed real-world duration. Overflow returns an error.

`inject_receive_failure(consumer)` makes its next online poll fail without moving
offsets. `set_online(false)` makes sends, subscriptions, polls, and commits
fail without changing message state or consuming queued faults. Recovery retains
all logs and offsets. Clock advancement, topic setup, fault injection, inspection,
offset storage, pause, seek, and close are local harness operations and remain
available offline. Stored offsets still need a successful online commit to
survive consumer restart.

## Boundaries

This deliberately models the semantics needed by this server rather than all of
Kafka: no replication, retention, compaction, transactions, multi-member group
rebalancing, automatic background commits, or producer-session deduplication.
The key partitioner is stable but does not match librdkafka's default partitioner;
specify a partition when reproducing a captured Kafka stream. `LoseAck` models
application retries, not librdkafka's internal idempotent retry protocol. Logs grow
with the workload; use a new broker for each simulation. The caller must order
access through the harness; concurrent access via a mutex alone does not make
the order deterministic.

## Run the broker tests

From `rt_server`:

```sh
cargo test --lib dst::
```

The broker uses only the standard library, so it can also be tested on its own
without building the generator, server, or native Kafka dependencies, from
`rt_server/src`:

```sh
rustc --edition=2021 --test dst/broker.rs -o /tmp/rt-server-dst-tests
/tmp/rt-server-dst-tests
```

Tests cover a 10,000-record backlog with independent listeners, restart and
admission offsets, partition routing/order, byte preservation, failure recovery,
virtual time, validation, and identical replay from a fresh run or checkpoint.

## Two-stock market and trade generator

`LetfMarketGenerator` is the DST counterpart of
`services/letf/letf_market_service.py` and the LETF position generator in
`services/letf/trade_service.py`. Defaults are AAPL at 50 and NVDA at 55, a price
floor of 10, unit price volatility, beta 2, quantities between 0 and 100, and
numeric trade IDs 5, 10, 15, etc. Configure the two stocks, topics, seed, and
simulation parameters through `LetfGeneratorConfig`.

```rust
use rt_server::dst::{Broker, LetfGeneratorConfig, LetfMarketGenerator};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let config = LetfGeneratorConfig { seed: 42, ..Default::default() };
    let mut broker = Broker::new();
    broker.create_topic(&config.market_topic, 1)?;
    broker.create_topic(&config.positions_topic, 1)?;
    // Subscribe the harness's consumers here, before the first publication.
    let mut generator = LetfMarketGenerator::new(config)?;

    for _ in 0..100 {
        // One call publishes one stock; two calls update both AAPL and NVDA.
        generator.publish_market_update(&mut broker)?;
        generator.publish_market_update(&mut broker)?;
        // Optional: generate a LETF position for each stock on these quotes.
        generator.publish_trade(&mut broker)?;
        generator.publish_trade(&mut broker)?;
        broker.advance(1)?;
    }
    assert_eq!(broker.records("letf.mkt_raw", 0)?.len(), 200);
    assert_eq!(broker.records("letf.positions", 0)?.len(), 200);
    Ok(())
}
```

Quotes go to `letf.mkt_raw` as JSON tuples such as `[{"Stock":"AAPL"},50.0]`,
keyed by symbol. Positions go to `letf.positions` as the existing
`{"LETF":{...}}` JSON representation, keyed by trade ID. Trade basis captures the
stock's latest acknowledged quote, or its initial price before the first quote,
instead of the Python producer's hard-coded 30. This makes new positions start
with zero PV when priced on their creation quotes. No perpetual-swap quotes or
positions are emitted.

Both streams alternate between the two stocks. The first two quote calls publish
the initial prices; each later call moves that stock's price and applies the
floor. The fixed SplitMix64 RNG uses a sum of twelve uniforms for mean-zero,
unit-variance, approximately normal moves (bounded by ±6 before scaling).
It reproduces a seeded simulation, **not NumPy's exact Gaussian paths**. Separate
RNG streams ensure that changing trade frequency does not change the stock price
path. No dependencies have been added; serialization uses the server's existing
Rust market/trade types and `serde_json`.

The generator never advances time, starts threads, or sleeps. Call its methods
and `broker.advance()` in the order chosen by the harness. Topics must already
exist. Each operation publishes a single message, so a harness can inject faults
between the two stock updates. A delay acknowledges immediately and uses the
broker's visibility clock; acknowledgement does not mean a consumer has applied
the quote yet.

Failed sends do not advance RNG, stock selection, or trade IDs. A failed trade's
exact bytes and basis remain pending even if quotes change before retry.
`LoseAck` may therefore produce duplicate identical payloads when retried, as
expected for an uncertain application send. The generator does not retry or
discard errors automatically. Clone **both** the generator and broker to retain
pending messages, RNG, prices, faults, and virtual time in a checkpoint.

Run all DST tests with `cargo test --lib dst::`, or just the generator tests with
`cargo test --lib dst::market_generator::tests`. Tests cover both stock streams,
configuration, seeded replay, checkpoints, the floor, failed sends, delayed
delivery, and pricing generated messages with the real LETF trade implementation.
