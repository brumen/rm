use std::collections::{BTreeMap, VecDeque};
use std::fmt;

/// Virtual time in harness-defined units, starting at zero.
pub type Tick = u64;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Location {
    pub topic: String,
    pub partition: usize,
    /// Zero-based record offset within this partition.
    pub offset: u64,
}

/// Owned wire bytes, including missing payloads and invalid UTF-8.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SendRecord {
    pub topic: String,
    /// None uses stable key hashing, or round robin for an absent key.
    pub partition: Option<usize>,
    pub key: Option<Vec<u8>>,
    pub payload: Option<Vec<u8>>,
}

impl SendRecord {
    pub fn new(topic: impl Into<String>, payload: impl Into<Vec<u8>>) -> Self {
        Self {
            topic: topic.into(),
            partition: None,
            key: None,
            payload: Some(payload.into()),
        }
    }

    pub fn key(mut self, key: impl Into<Vec<u8>>) -> Self {
        self.key = Some(key.into());
        self
    }

    pub fn partition(mut self, partition: usize) -> Self {
        self.partition = Some(partition);
        self
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Record {
    pub location: Location,
    pub key: Option<Vec<u8>>,
    pub payload: Option<Vec<u8>>,
    pub produced_at: Tick,
    /// A delayed head blocks later records in its partition, preserving order.
    pub visible_at: Tick,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OffsetReset {
    Earliest,
    Latest,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ConsumerConfig {
    pub topic: String,
    /// Supply stable names, rather than the production UUID group IDs.
    pub group: String,
    pub reset: OffsetReset,
    pub auto_store: bool,
}

impl ConsumerConfig {
    /// Match the production consumer defaults. Trade ingress should set
    /// `auto_store = false` and store only after all processors admit the event.
    pub fn new(topic: impl Into<String>, group: impl Into<String>) -> Self {
        Self {
            topic: topic.into(),
            group: group.into(),
            reset: OffsetReset::Latest,
            auto_store: true,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct ConsumerId(u64);

/// FIFO faults scoped to a topic's next valid send while the broker is online.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SendFault {
    /// Return an error without appending or advancing partition routing.
    Reject,
    /// Append successfully but report failure. An application retry may duplicate.
    LoseAck,
    /// Acknowledge the append now but delay consumer visibility by these ticks.
    Delay(Tick),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum BrokerError {
    Offline,
    InvalidName,
    InvalidPartitionCount,
    TopicExists(String),
    UnknownTopic(String),
    InvalidPartition { topic: String, partition: usize },
    UnknownConsumer(ConsumerId),
    GroupActive { topic: String, group: String },
    InvalidOffset { requested: u64, maximum: u64 },
    SendRejected,
    AcknowledgementLost,
    ReceiveFailed,
    TimeOverflow,
    ConsumerIdOverflow,
}

impl fmt::Display for BrokerError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "simulation broker: {self:?}")
    }
}

impl std::error::Error for BrokerError {}

#[derive(Clone, Debug, PartialEq, Eq)]
struct Topic {
    partitions: Vec<Vec<Record>>,
    next_partition: usize,
    faults: VecDeque<SendFault>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct Consumer {
    config: ConsumerConfig,
    positions: Vec<u64>,
    stored: Vec<Option<u64>>,
    next_partition: usize,
    paused: bool,
    receive_failures: VecDeque<()>,
}

/// In-memory Kafka model driven exclusively by an ordered harness schedule.
///
/// Each (topic, group) has one active consumer, sufficient for the server's
/// independent listeners. Committed offsets survive close/re-subscribe; stored
/// offsets and fetch positions do not. Commits are always explicit, including
/// when auto-store is enabled. Logs are retained for the lifetime of the model.
/// Clone the broker to checkpoint all state, including pending faults and time.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Broker {
    now: Tick,
    online: bool,
    next_consumer: u64,
    topics: BTreeMap<String, Topic>,
    consumers: BTreeMap<ConsumerId, Consumer>,
    committed: BTreeMap<(String, String), Vec<Option<u64>>>,
}

impl Default for Broker {
    fn default() -> Self {
        Self {
            now: 0,
            online: true,
            next_consumer: 0,
            topics: BTreeMap::new(),
            consumers: BTreeMap::new(),
            committed: BTreeMap::new(),
        }
    }
}

impl Broker {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn now(&self) -> Tick {
        self.now
    }

    pub fn advance(&mut self, ticks: Tick) -> Result<(), BrokerError> {
        self.now = self
            .now
            .checked_add(ticks)
            .ok_or(BrokerError::TimeOverflow)?;
        Ok(())
    }

    /// An outage retains logs, offsets, and queued faults. Inspection, local
    /// pause/close, and virtual clock operations remain available while offline.
    pub fn set_online(&mut self, online: bool) {
        self.online = online;
    }

    pub fn create_topic(
        &mut self,
        name: impl Into<String>,
        partitions: usize,
    ) -> Result<(), BrokerError> {
        let name = name.into();
        if name.is_empty() {
            return Err(BrokerError::InvalidName);
        }
        if partitions == 0 {
            return Err(BrokerError::InvalidPartitionCount);
        }
        if self.topics.contains_key(&name) {
            return Err(BrokerError::TopicExists(name));
        }
        self.topics.insert(
            name,
            Topic {
                partitions: vec![Vec::new(); partitions],
                next_partition: 0,
                faults: VecDeque::new(),
            },
        );
        Ok(())
    }

    pub fn inject_send_fault(&mut self, topic: &str, fault: SendFault) -> Result<(), BrokerError> {
        self.topic_mut(topic)?.faults.push_back(fault);
        Ok(())
    }

    pub fn send(&mut self, input: SendRecord) -> Result<Location, BrokerError> {
        self.require_online()?;
        let unkeyed = input.partition.is_none() && input.key.is_none();
        let now = self.now;
        let topic = self.topic_mut(&input.topic)?;
        let partition = input.partition.unwrap_or_else(|| match &input.key {
            Some(key) => (stable_hash(key) % topic.partitions.len() as u64) as usize,
            None => topic.next_partition,
        });
        let log =
            topic
                .partitions
                .get_mut(partition)
                .ok_or_else(|| BrokerError::InvalidPartition {
                    topic: input.topic.clone(),
                    partition,
                })?;
        let fault = topic.faults.front().copied();
        let delay = match fault {
            Some(SendFault::Delay(ticks)) => ticks,
            _ => 0,
        };
        let visible_at = now
            .checked_add(delay)
            .ok_or(BrokerError::TimeOverflow)?
            .max(log.last().map_or(0, |record| record.visible_at));
        topic.faults.pop_front();
        if fault == Some(SendFault::Reject) {
            return Err(BrokerError::SendRejected);
        }
        let location = Location {
            topic: input.topic,
            partition,
            offset: log.len() as u64,
        };
        log.push(Record {
            location: location.clone(),
            key: input.key,
            payload: input.payload,
            produced_at: now,
            visible_at,
        });
        if unkeyed {
            topic.next_partition = (partition + 1) % topic.partitions.len();
        }
        if fault == Some(SendFault::LoseAck) {
            Err(BrokerError::AcknowledgementLost)
        } else {
            Ok(location)
        }
    }

    pub fn subscribe(&mut self, config: ConsumerConfig) -> Result<ConsumerId, BrokerError> {
        self.require_online()?;
        if config.group.is_empty() {
            return Err(BrokerError::InvalidName);
        }
        let topic = self.topic(&config.topic)?;
        if self.consumers.values().any(|consumer| {
            consumer.config.topic == config.topic && consumer.config.group == config.group
        }) {
            return Err(BrokerError::GroupActive {
                topic: config.topic,
                group: config.group,
            });
        }
        let committed = self
            .committed
            .get(&(config.topic.clone(), config.group.clone()));
        let positions = topic
            .partitions
            .iter()
            .enumerate()
            .map(|(partition, log)| {
                committed
                    .and_then(|offsets| offsets[partition])
                    .unwrap_or(match config.reset {
                        OffsetReset::Earliest => 0,
                        OffsetReset::Latest => log.len() as u64,
                    })
            })
            .collect();
        let stored = vec![None; topic.partitions.len()];
        let id = ConsumerId(self.next_consumer);
        self.next_consumer = self
            .next_consumer
            .checked_add(1)
            .ok_or(BrokerError::ConsumerIdOverflow)?;
        self.consumers.insert(
            id,
            Consumer {
                config,
                positions,
                stored,
                next_partition: 0,
                paused: false,
                receive_failures: VecDeque::new(),
            },
        );
        Ok(id)
    }

    /// Nonblocking receive. None means empty, paused, or awaiting virtual time;
    /// it never advances time or commits. Partition polling is round robin.
    pub fn poll(&mut self, id: ConsumerId) -> Result<Option<Record>, BrokerError> {
        self.require_online()?;
        let consumer = self
            .consumers
            .get_mut(&id)
            .ok_or(BrokerError::UnknownConsumer(id))?;
        if consumer.receive_failures.pop_front().is_some() {
            return Err(BrokerError::ReceiveFailed);
        }
        if consumer.paused {
            return Ok(None);
        }
        let topic = &self.topics[&consumer.config.topic];
        for delta in 0..topic.partitions.len() {
            let partition = (consumer.next_partition + delta) % topic.partitions.len();
            let position = consumer.positions[partition];
            if let Some(record) = topic.partitions[partition].get(position as usize) {
                if record.visible_at > self.now {
                    continue;
                }
                consumer.positions[partition] = position + 1;
                if consumer.config.auto_store {
                    consumer.stored[partition] = Some(position + 1);
                }
                consumer.next_partition = (partition + 1) % topic.partitions.len();
                return Ok(Some(record.clone()));
            }
        }
        Ok(None)
    }

    pub fn inject_receive_failure(&mut self, id: ConsumerId) -> Result<(), BrokerError> {
        self.consumer_mut(id)?.receive_failures.push_back(());
        Ok(())
    }

    pub fn set_paused(&mut self, id: ConsumerId, paused: bool) -> Result<(), BrokerError> {
        self.consumer_mut(id)?.paused = paused;
        Ok(())
    }

    /// Store the next offset to consume after restart, not the delivered offset.
    /// The harness must call commit separately to persist it for the group.
    /// This changes local consumer state and works during a broker outage.
    /// Reject offsets beyond the fetched prefix to catch premature admission ACKs.
    pub fn store_offset(
        &mut self,
        id: ConsumerId,
        partition: usize,
        next_offset: u64,
    ) -> Result<(), BrokerError> {
        let consumer = self.consumer_mut(id)?;
        let position =
            *consumer
                .positions
                .get(partition)
                .ok_or_else(|| BrokerError::InvalidPartition {
                    topic: consumer.config.topic.clone(),
                    partition,
                })?;
        if next_offset > position {
            return Err(BrokerError::InvalidOffset {
                requested: next_offset,
                maximum: position,
            });
        }
        consumer.stored[partition] = Some(next_offset);
        Ok(())
    }

    pub fn commit(&mut self, id: ConsumerId) -> Result<(), BrokerError> {
        self.require_online()?;
        let consumer = self.consumer(id)?;
        let key = (consumer.config.topic.clone(), consumer.config.group.clone());
        let stored = consumer.stored.clone();
        let offsets = self
            .committed
            .entry(key)
            .or_insert(vec![None; stored.len()]);
        for (offset, stored) in offsets.iter_mut().zip(stored) {
            if stored.is_some() {
                *offset = stored;
            }
        }
        Ok(())
    }

    /// Seek within the retained log. Clear this partition's uncommitted store
    /// so a later commit cannot accidentally acknowledge a previous fetch range.
    pub fn seek(
        &mut self,
        id: ConsumerId,
        partition: usize,
        offset: u64,
    ) -> Result<(), BrokerError> {
        let topic = &self.consumer(id)?.config.topic;
        let maximum = self.records(topic, partition)?.len() as u64;
        if offset > maximum {
            return Err(BrokerError::InvalidOffset {
                requested: offset,
                maximum,
            });
        }
        let consumer = self.consumer_mut(id)?;
        consumer.positions[partition] = offset;
        consumer.stored[partition] = None;
        Ok(())
    }

    /// Simulate consumer termination. Unstored/uncommitted deliveries replay
    /// when the same group subscribes again, subject to its reset policy.
    pub fn close(&mut self, id: ConsumerId) -> Result<(), BrokerError> {
        self.consumers
            .remove(&id)
            .map(|_| ())
            .ok_or(BrokerError::UnknownConsumer(id))
    }

    pub fn position(&self, id: ConsumerId, partition: usize) -> Result<u64, BrokerError> {
        let consumer = self.consumer(id)?;
        self.records(&consumer.config.topic, partition)?;
        Ok(consumer.positions[partition])
    }

    pub fn stored_offset(
        &self,
        id: ConsumerId,
        partition: usize,
    ) -> Result<Option<u64>, BrokerError> {
        let consumer = self.consumer(id)?;
        self.records(&consumer.config.topic, partition)?;
        Ok(consumer.stored[partition])
    }

    pub fn committed_offset(
        &self,
        topic: &str,
        group: &str,
        partition: usize,
    ) -> Result<Option<u64>, BrokerError> {
        self.records(topic, partition)?;
        Ok(self
            .committed
            .get(&(topic.into(), group.into()))
            .and_then(|offsets| offsets[partition]))
    }

    /// Unfetched records, including records not yet visible. If ingress stops
    /// polling while admission is full, the log retains this backlog.
    pub fn lag(&self, id: ConsumerId, partition: usize) -> Result<u64, BrokerError> {
        let consumer = self.consumer(id)?;
        let end = self.records(&consumer.config.topic, partition)?.len() as u64;
        Ok(end - consumer.positions[partition])
    }

    /// Inspect the complete append log, including delayed records, even offline.
    pub fn records(&self, topic: &str, partition: usize) -> Result<&[Record], BrokerError> {
        self.topic(topic)?
            .partitions
            .get(partition)
            .map(Vec::as_slice)
            .ok_or_else(|| BrokerError::InvalidPartition {
                topic: topic.into(),
                partition,
            })
    }

    fn require_online(&self) -> Result<(), BrokerError> {
        if self.online {
            Ok(())
        } else {
            Err(BrokerError::Offline)
        }
    }

    fn topic(&self, topic: &str) -> Result<&Topic, BrokerError> {
        self.topics
            .get(topic)
            .ok_or_else(|| BrokerError::UnknownTopic(topic.into()))
    }

    fn topic_mut(&mut self, topic: &str) -> Result<&mut Topic, BrokerError> {
        self.topics
            .get_mut(topic)
            .ok_or_else(|| BrokerError::UnknownTopic(topic.into()))
    }

    fn consumer(&self, id: ConsumerId) -> Result<&Consumer, BrokerError> {
        self.consumers
            .get(&id)
            .ok_or(BrokerError::UnknownConsumer(id))
    }

    fn consumer_mut(&mut self, id: ConsumerId) -> Result<&mut Consumer, BrokerError> {
        self.consumers
            .get_mut(&id)
            .ok_or(BrokerError::UnknownConsumer(id))
    }
}

// Fixed FNV-1a, deliberately independent of std's randomized HashMap hasher.
// This is a simulation routing policy, not librdkafka's partitioner algorithm.
fn stable_hash(bytes: &[u8]) -> u64 {
    bytes.iter().fold(0xcbf29ce484222325, |hash, byte| {
        (hash ^ u64::from(*byte)).wrapping_mul(0x100000001b3)
    })
}

#[cfg(test)]
#[path = "tests.rs"]
mod tests;
