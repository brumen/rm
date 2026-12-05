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

The broker uses only the standard library, so it can also be tested without
building the server or native Kafka dependencies, from `rt_server/src`:

```sh
rustc --edition=2021 --test dst/mod.rs -o /tmp/rt-server-dst-tests
/tmp/rt-server-dst-tests
```

Tests cover a 10,000-record backlog with independent listeners, restart and
admission offsets, partition routing/order, byte preservation, failure recovery,
virtual time, validation, and identical replay from a fresh run or checkpoint.
