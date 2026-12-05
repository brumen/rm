use super::*;

fn config(topic: &str, group: &str) -> ConsumerConfig {
    ConsumerConfig {
        reset: OffsetReset::Earliest,
        auto_store: false,
        ..ConsumerConfig::new(topic, group)
    }
}

fn broker(partitions: usize) -> Broker {
    let mut broker = Broker::new();
    broker.create_topic("trades", partitions).unwrap();
    broker
}

fn send(broker: &mut Broker, value: u64) -> Location {
    broker
        .send(SendRecord::new("trades", value.to_le_bytes()))
        .unwrap()
}

fn receive(broker: &mut Broker, consumer: ConsumerId) -> Record {
    broker.poll(consumer).unwrap().expect("expected a delivery")
}

#[test]
fn load_backlog_is_retained_and_each_listener_gets_the_complete_stream() {
    let mut broker = broker(1);
    let incoming = broker.subscribe(config("trades", "incoming")).unwrap();
    let current = broker.subscribe(config("trades", "current")).unwrap();
    broker.set_paused(current, true).unwrap();
    for value in 0..10_000 {
        assert_eq!(send(&mut broker, value).offset, value);
        assert_eq!(receive(&mut broker, incoming).location.offset, value);
    }
    // No polling while an actor's admission is full: backlog stays in the log.
    assert_eq!(broker.lag(current, 0).unwrap(), 10_000);
    assert_eq!(broker.poll(current).unwrap(), None);
    assert_eq!(broker.position(current, 0).unwrap(), 0);
    broker.set_paused(current, false).unwrap();
    for value in 0u64..10_000 {
        let record = receive(&mut broker, current);
        assert_eq!(record.location.offset, value);
        assert_eq!(record.payload.unwrap(), value.to_le_bytes());
    }
    assert_eq!(broker.lag(current, 0).unwrap(), 0);
    assert_eq!(broker.poll(current).unwrap(), None);
    assert_eq!(broker.records("trades", 0).unwrap().len(), 10_000);
    assert_eq!(broker.now(), 0);
}

#[test]
fn trade_restart_replays_everything_after_the_committed_admission_prefix() {
    let mut broker = broker(1);
    let config = config("trades", "trade-ingress");
    let consumer = broker.subscribe(config.clone()).unwrap();
    for value in 0..4 {
        send(&mut broker, value);
    }
    let first = receive(&mut broker, consumer);
    assert_eq!(first.location.offset, 0);
    assert_eq!(broker.stored_offset(consumer, 0).unwrap(), None);
    broker.store_offset(consumer, 0, 1).unwrap();
    broker.commit(consumer).unwrap();
    // Event 1 was admitted but its offset was only stored locally. Event 2 was
    // fetched but its admission was interrupted. Both must replay after a crash.
    receive(&mut broker, consumer);
    broker.store_offset(consumer, 0, 2).unwrap();
    receive(&mut broker, consumer);
    assert_eq!(broker.position(consumer, 0).unwrap(), 3);
    assert_eq!(
        broker
            .committed_offset("trades", "trade-ingress", 0)
            .unwrap(),
        Some(1)
    );
    broker.close(consumer).unwrap();
    // A committed offset takes priority over Latest on restart.
    let restarted = broker
        .subscribe(ConsumerConfig {
            reset: OffsetReset::Latest,
            ..config
        })
        .unwrap();
    assert_eq!(broker.stored_offset(restarted, 0).unwrap(), None);
    for expected in 1..4 {
        assert_eq!(receive(&mut broker, restarted).location.offset, expected);
    }
    assert_eq!(
        broker.poll(consumer),
        Err(BrokerError::UnknownConsumer(consumer))
    );
}

#[test]
fn auto_store_does_not_commit_until_the_harness_schedules_it() {
    let mut broker = broker(1);
    let config = ConsumerConfig {
        auto_store: true,
        ..config("trades", "markets")
    };
    let consumer = broker.subscribe(config.clone()).unwrap();
    send(&mut broker, 7);
    receive(&mut broker, consumer);
    assert_eq!(broker.stored_offset(consumer, 0).unwrap(), Some(1));
    assert_eq!(
        broker.committed_offset("trades", "markets", 0).unwrap(),
        None
    );
    broker.close(consumer).unwrap();
    let consumer = broker.subscribe(config.clone()).unwrap();
    assert_eq!(receive(&mut broker, consumer).location.offset, 0);
    broker.commit(consumer).unwrap();
    broker.close(consumer).unwrap();
    let consumer = broker.subscribe(config).unwrap();
    assert_eq!(broker.poll(consumer).unwrap(), None);
}

#[test]
fn latest_and_earliest_are_explicit_and_groups_are_independent() {
    let mut broker = broker(2);
    send(&mut broker, 0);
    send(&mut broker, 1);
    let latest = broker
        .subscribe(ConsumerConfig::new("trades", "latest"))
        .unwrap();
    let earliest = broker.subscribe(config("trades", "earliest")).unwrap();
    assert_eq!(broker.poll(latest).unwrap(), None);
    assert_eq!(receive(&mut broker, earliest).location.partition, 0);
    assert_eq!(receive(&mut broker, earliest).location.partition, 1);
    send(&mut broker, 2);
    let record = receive(&mut broker, latest);
    assert_eq!(record, receive(&mut broker, earliest));
    assert_eq!(record.location.offset, 1);
    assert_eq!(
        broker.subscribe(config("trades", "latest")),
        Err(BrokerError::GroupActive {
            topic: "trades".into(),
            group: "latest".into(),
        })
    );
}

#[test]
fn delay_preserves_partition_order_without_blocking_other_partitions() {
    let mut broker = broker(2);
    let consumer = broker.subscribe(config("trades", "incoming")).unwrap();
    broker
        .inject_send_fault("trades", SendFault::Delay(10))
        .unwrap();
    broker
        .send(SendRecord::new("trades", b"slow").partition(0))
        .unwrap();
    broker
        .send(SendRecord::new("trades", b"behind-slow").partition(0))
        .unwrap();
    broker
        .send(SendRecord::new("trades", b"other-partition").partition(1))
        .unwrap();
    assert_eq!(
        receive(&mut broker, consumer).payload.unwrap(),
        b"other-partition"
    );
    assert_eq!(broker.poll(consumer).unwrap(), None);
    broker.advance(9).unwrap();
    assert_eq!(broker.poll(consumer).unwrap(), None);
    broker.advance(1).unwrap();
    for offset in 0..2 {
        let record = receive(&mut broker, consumer);
        assert_eq!(record.location.partition, 0);
        assert_eq!(record.location.offset, offset);
        assert_eq!(record.visible_at, 10);
    }
    assert_eq!(broker.now(), 10);
}

#[test]
fn send_failures_distinguish_rejection_from_uncertain_delivery() {
    let mut broker = broker(1);
    broker
        .inject_send_fault("trades", SendFault::Reject)
        .unwrap();
    broker
        .inject_send_fault("trades", SendFault::LoseAck)
        .unwrap();
    let input = SendRecord::new("trades", b"trade-update").key(b"trade-1");
    assert_eq!(broker.send(input.clone()), Err(BrokerError::SendRejected));
    assert!(broker.records("trades", 0).unwrap().is_empty());
    assert_eq!(
        broker.send(input.clone()),
        Err(BrokerError::AcknowledgementLost)
    );
    // A new application send after an uncertain ACK is not automatically deduped.
    assert_eq!(broker.send(input).unwrap().offset, 1);
    let records = broker.records("trades", 0).unwrap();
    assert_eq!(records.len(), 2);
    assert_eq!(records[0].key, records[1].key);
    assert_eq!(records[0].payload, records[1].payload);
}

#[test]
fn outage_and_receive_errors_do_not_consume_records_or_faults() {
    let mut broker = broker(1);
    let consumer = broker.subscribe(config("trades", "incoming")).unwrap();
    send(&mut broker, 0);
    broker.inject_receive_failure(consumer).unwrap();
    broker
        .inject_send_fault("trades", SendFault::Reject)
        .unwrap();
    broker.set_online(false);
    assert_eq!(broker.poll(consumer), Err(BrokerError::Offline));
    assert_eq!(
        broker.send(SendRecord::new("trades", b"x")),
        Err(BrokerError::Offline)
    );
    assert_eq!(
        broker.subscribe(config("trades", "another")),
        Err(BrokerError::Offline)
    );
    broker.store_offset(consumer, 0, 0).unwrap();
    assert_eq!(broker.commit(consumer), Err(BrokerError::Offline));
    assert_eq!(broker.position(consumer, 0).unwrap(), 0);
    assert_eq!(broker.records("trades", 0).unwrap().len(), 1);
    broker.advance(100).unwrap();
    broker.set_online(true);
    assert_eq!(broker.poll(consumer), Err(BrokerError::ReceiveFailed));
    assert_eq!(
        broker.send(SendRecord::new("trades", b"x")),
        Err(BrokerError::SendRejected)
    );
    assert_eq!(receive(&mut broker, consumer).location.offset, 0);
    assert_eq!(broker.poll(consumer).unwrap(), None);
}

#[test]
fn admitted_offsets_can_be_stored_locally_during_a_broker_outage() {
    let mut broker = broker(1);
    let consumer = broker.subscribe(config("trades", "incoming")).unwrap();
    send(&mut broker, 0);
    receive(&mut broker, consumer);
    broker.set_online(false);
    // Admission finishes after the network fails. The offset stays local until
    // recovery allows the separately scheduled commit to persist it.
    broker.store_offset(consumer, 0, 1).unwrap();
    assert_eq!(broker.stored_offset(consumer, 0).unwrap(), Some(1));
    assert_eq!(broker.commit(consumer), Err(BrokerError::Offline));
    assert_eq!(
        broker.committed_offset("trades", "incoming", 0).unwrap(),
        None
    );
    broker.set_online(true);
    broker.commit(consumer).unwrap();
    broker.close(consumer).unwrap();
    let consumer = broker.subscribe(config("trades", "incoming")).unwrap();
    assert_eq!(broker.poll(consumer).unwrap(), None);
}

#[test]
fn stable_routing_and_partition_offsets_are_reproducible() {
    let mut broker = broker(3);
    // Fixed fixtures for FNV-1a. Explicit/keyed sends don't advance round robin.
    assert_eq!(
        broker
            .send(SendRecord::new("trades", b"x").key(b"AAPL"))
            .unwrap()
            .partition,
        1
    );
    assert_eq!(
        broker
            .send(SendRecord::new("trades", b"y").key(b"AAPL"))
            .unwrap()
            .partition,
        1
    );
    broker
        .inject_send_fault("trades", SendFault::Reject)
        .unwrap();
    assert_eq!(
        broker.send(SendRecord::new("trades", b"rejected")),
        Err(BrokerError::SendRejected)
    );
    for partition in [0, 1, 2, 0, 1, 2] {
        assert_eq!(send(&mut broker, 1).partition, partition);
    }
    let consumer = broker.subscribe(config("trades", "incoming")).unwrap();
    let mut next_offsets = [0; 3];
    for partition in [0, 1, 2, 0, 1, 2, 1, 1] {
        let record = receive(&mut broker, consumer);
        assert_eq!(record.location.partition, partition);
        assert_eq!(record.location.offset, next_offsets[partition]);
        next_offsets[partition] += 1;
    }
    assert_eq!(broker.poll(consumer).unwrap(), None);
}

#[test]
fn all_wire_bytes_are_preserved_across_topics() {
    let mut broker = broker(1);
    for topic in ["market", "setup", "results"] {
        broker.create_topic(topic, 1).unwrap();
    }
    // Same group name on a different topic is independent in this model.
    let markets = broker.subscribe(config("market", "listener")).unwrap();
    let setup = broker.subscribe(config("setup", "listener")).unwrap();
    let results = broker.subscribe(config("results", "listener")).unwrap();
    let market = SendRecord::new("market", b"231.5").key(b"AAPL");
    let metrics = SendRecord::new("setup", br#"{"Metrics":["PV","PV01"]}"#);
    let result = SendRecord::new("results", br#"{"trade-1":42.0}"#).key(b"PV");
    for (input, consumer) in [(market, markets), (metrics, setup), (result, results)] {
        broker.send(input.clone()).unwrap();
        let received = receive(&mut broker, consumer);
        assert_eq!(received.key, input.key);
        assert_eq!(received.payload, input.payload);
        assert_eq!(received.location.topic, input.topic);
    }
    let consumer = broker.subscribe(config("trades", "listener")).unwrap();
    for payload in [None, Some(vec![]), Some(vec![0xff, 0x00, 0x80])] {
        broker
            .send(SendRecord {
                topic: "trades".into(),
                partition: None,
                key: Some(vec![0xff]),
                payload: payload.clone(),
            })
            .unwrap();
        let received = receive(&mut broker, consumer);
        assert_eq!(received.payload, payload);
        assert_eq!(received.key, Some(vec![0xff]));
    }
}

#[test]
fn seek_replays_and_clears_stale_uncommitted_offsets() {
    let mut broker = broker(1);
    let consumer = broker.subscribe(config("trades", "incoming")).unwrap();
    for value in 0..3 {
        send(&mut broker, value);
        receive(&mut broker, consumer);
    }
    broker.store_offset(consumer, 0, 3).unwrap();
    broker.seek(consumer, 0, 1).unwrap();
    broker.commit(consumer).unwrap();
    assert_eq!(
        broker.committed_offset("trades", "incoming", 0).unwrap(),
        None
    );
    assert_eq!(receive(&mut broker, consumer).location.offset, 1);
    assert_eq!(
        broker.store_offset(consumer, 0, 3),
        Err(BrokerError::InvalidOffset {
            requested: 3,
            maximum: 2,
        })
    );
    broker.store_offset(consumer, 0, 2).unwrap();
    broker.commit(consumer).unwrap();
    assert_eq!(
        broker.committed_offset("trades", "incoming", 0).unwrap(),
        Some(2)
    );
}

#[test]
fn partial_partition_commits_preserve_other_partition_offsets() {
    let mut broker = broker(2);
    let config = config("trades", "incoming");
    let consumer = broker.subscribe(config.clone()).unwrap();
    for value in 0..4 {
        send(&mut broker, value);
    }
    for _ in 0..4 {
        receive(&mut broker, consumer);
    }
    broker.store_offset(consumer, 0, 1).unwrap();
    broker.commit(consumer).unwrap();
    broker.seek(consumer, 0, 0).unwrap();
    broker.store_offset(consumer, 1, 2).unwrap();
    broker.commit(consumer).unwrap();
    assert_eq!(
        broker.committed_offset("trades", "incoming", 0).unwrap(),
        Some(1)
    );
    assert_eq!(
        broker.committed_offset("trades", "incoming", 1).unwrap(),
        Some(2)
    );
    broker.close(consumer).unwrap();
    let consumer = broker.subscribe(config).unwrap();
    let record = receive(&mut broker, consumer);
    assert_eq!(record.location.partition, 0);
    assert_eq!(record.location.offset, 1);
    assert_eq!(broker.poll(consumer).unwrap(), None);
}

#[test]
fn invalid_operations_leave_the_checkpoint_unchanged() {
    let mut broker = broker(1);
    let consumer = broker.subscribe(config("trades", "incoming")).unwrap();
    broker
        .inject_send_fault("trades", SendFault::LoseAck)
        .unwrap();
    let checkpoint = broker.clone();
    assert!(matches!(
        broker.send(SendRecord::new("absent", b"x")),
        Err(BrokerError::UnknownTopic(_))
    ));
    assert!(matches!(
        broker.send(SendRecord::new("trades", b"x").partition(1)),
        Err(BrokerError::InvalidPartition { .. })
    ));
    assert!(matches!(
        broker.seek(consumer, 1, 0),
        Err(BrokerError::InvalidPartition { .. })
    ));
    assert!(matches!(
        broker.seek(consumer, 0, 1),
        Err(BrokerError::InvalidOffset { .. })
    ));
    assert!(matches!(
        broker.store_offset(consumer, 0, 1),
        Err(BrokerError::InvalidOffset { .. })
    ));
    assert!(matches!(
        broker.create_topic("trades", 1),
        Err(BrokerError::TopicExists(_))
    ));
    assert_eq!(broker.create_topic("", 1), Err(BrokerError::InvalidName));
    assert_eq!(
        broker.create_topic("new", 0),
        Err(BrokerError::InvalidPartitionCount)
    );
    assert_eq!(broker, checkpoint);
}

#[test]
fn virtual_time_overflow_is_reported_without_losing_pending_work() {
    let mut broker = broker(1);
    broker.advance(Tick::MAX).unwrap();
    let checkpoint = broker.clone();
    assert_eq!(broker.advance(1), Err(BrokerError::TimeOverflow));
    assert_eq!(broker, checkpoint);
    broker
        .inject_send_fault("trades", SendFault::Delay(1))
        .unwrap();
    let checkpoint = broker.clone();
    assert_eq!(
        broker.send(SendRecord::new("trades", b"x")),
        Err(BrokerError::TimeOverflow)
    );
    assert_eq!(broker, checkpoint);
}

#[test]
fn replay_and_checkpoint_restore_produce_identical_deliveries_and_state() {
    fn run_tail(mut broker: Broker, consumer: ConsumerId) -> (Broker, Vec<Record>) {
        let mut trace = Vec::new();
        for value in 0..300 {
            // The test schedule determines all failures and interleavings.
            if value % 17 == 0 {
                broker
                    .inject_send_fault("trades", SendFault::Delay(3))
                    .unwrap();
            }
            send(&mut broker, value);
            if value % 11 == 0 {
                broker.inject_receive_failure(consumer).unwrap();
                assert_eq!(broker.poll(consumer), Err(BrokerError::ReceiveFailed));
            }
            broker.advance(1).unwrap();
            if let Some(record) = broker.poll(consumer).unwrap() {
                trace.push(record);
            }
        }
        broker.advance(3).unwrap();
        while let Some(record) = broker.poll(consumer).unwrap() {
            broker
                .store_offset(
                    consumer,
                    record.location.partition,
                    record.location.offset + 1,
                )
                .unwrap();
            trace.push(record);
        }
        broker.commit(consumer).unwrap();
        (broker, trace)
    }
    fn checkpoint() -> (Broker, ConsumerId) {
        let mut broker = broker(3);
        let consumer = broker.subscribe(config("trades", "incoming")).unwrap();
        broker
            .inject_send_fault("trades", SendFault::Delay(2))
            .unwrap();
        (broker, consumer)
    }
    let (broker, consumer) = checkpoint();
    let first = run_tail(broker.clone(), consumer);
    let from_checkpoint = run_tail(broker, consumer);
    let (fresh, consumer) = checkpoint();
    let from_start = run_tail(fresh, consumer);
    assert_eq!(first.1.len(), 300);
    assert_eq!(first, from_checkpoint);
    assert_eq!(first, from_start);
}
