//! The `DynamoDB` lease store against a real table, gated behind `KINESIS_TEST_ENDPOINT`.
//!
//! [`DynamoLeaseStore`] is what lets several instances of a service share a stream's shards, and
//! every one of its operations is a conditional write. A condition that does not hold means two
//! instances believe they own one shard, which is the one failure mode this store exists to
//! prevent - and no in-process store can stand in for it, because the condition is the database's
//! to evaluate. The end of the file drives a real subscription through it, so the table is
//! checked where it is actually used.
//!
//! Start one with `just brokers-up`, then:
//! `KINESIS_TEST_ENDPOINT=http://127.0.0.1:4566 cargo test --all-features -- --test-threads=1`.

#![cfg(feature = "dynamodb-lease")]

use crate::Raw;
use ruststream::runtime::PublishExt;
use std::collections::HashMap;
use std::pin::pin;
use std::sync::Arc;
use std::time::Duration;

use aws_config::{BehaviorVersion, Region, SdkConfig};
use aws_sdk_dynamodb::client::Waiters;
use aws_sdk_dynamodb::types::{
    AttributeDefinition, AttributeValue, BillingMode, KeySchemaElement, KeyType,
    ScalarAttributeType,
};
use aws_sdk_kinesis::client::Waiters as _;
use aws_sdk_kinesis::primitives::Blob;
use futures::StreamExt;

use ruststream::{
    AckError, Broker, ConnectedBroker, IncomingMessage, Settle, StartAt, Subscriber,
    SubscriptionSource,
};
use ruststream_kinesis::{
    ConnectedKinesisBroker, DynamoLeaseStore, KinesisBroker, KinesisPosition, KinesisStream,
    LeaseKey, LeaseStore, SEQUENCE_HEADER, SHARD_END, SHARD_HEADER,
};

use crate::live;

const RECV_TIMEOUT: Duration = Duration::from_secs(30);
/// Long enough that nothing under test expires on its own.
const TTL: Duration = Duration::from_mins(1);

/// The stack's endpoint, or `None` to skip the live checks below. Under `RUSTSTREAM_REQUIRE_LIVE`
/// a missing endpoint is a failure instead, so a job that started a stack cannot report `ok`
/// without having reached it.
fn test_endpoint() -> Option<String> {
    live::url("KINESIS_TEST_ENDPOINT")
}

/// The AWS configuration both the broker and the lease store are built from, pointed at the
/// stack: one stack answers for both services.
pub(crate) async fn config(endpoint: &str) -> SdkConfig {
    aws_config::defaults(BehaviorVersion::latest())
        .endpoint_url(endpoint)
        .region(Region::new("us-east-1"))
        .test_credentials()
        .load()
        .await
}

/// Per-test unique names, so runs do not observe each other's leftovers.
fn unique(name: &str) -> String {
    format!("ls-{name}-{}", std::process::id())
}

/// Creates the lease table the store documents - a string partition key named `lease_key` and
/// nothing else - and waits until it is usable.
pub(crate) async fn provision_table(config: &SdkConfig, table: &str) -> aws_sdk_dynamodb::Client {
    let client = aws_sdk_dynamodb::Client::new(config);
    client
        .create_table()
        .table_name(table)
        .billing_mode(BillingMode::PayPerRequest)
        .attribute_definitions(
            AttributeDefinition::builder()
                .attribute_name("lease_key")
                .attribute_type(ScalarAttributeType::S)
                .build()
                .expect("the attribute definition is complete"),
        )
        .key_schema(
            KeySchemaElement::builder()
                .attribute_name("lease_key")
                .key_type(KeyType::Hash)
                .build()
                .expect("the key schema is complete"),
        )
        .send()
        .await
        .expect("the stack creates the table");
    client
        .wait_until_table_exists()
        .table_name(table)
        .wait(Duration::from_mins(1))
        .await
        .expect("the table becomes usable");
    client
}

/// The item the store keeps under `key`, read straight out of the table.
async fn item(
    client: &aws_sdk_dynamodb::Client,
    table: &str,
    key: &str,
) -> HashMap<String, AttributeValue> {
    client
        .get_item()
        .table_name(table)
        .key("lease_key", AttributeValue::S(key.to_owned()))
        .consistent_read(true)
        .send()
        .await
        .expect("the stack answers the item")
        .item()
        .cloned()
        .unwrap_or_default()
}

/// The string attribute `name` of the item, or `None` when the item does not carry it.
fn text(item: &HashMap<String, AttributeValue>, name: &str) -> Option<String> {
    item.get(name)
        .and_then(|value| value.as_s().ok())
        .map(ToOwned::to_owned)
}

/// A live lease is one owner's, and a lapsed one is anybody's. Both halves are the database's
/// answer, not the store's: the condition is evaluated where the item lives, which is the whole
/// reason this store exists next to the in-process one.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_lease_is_exclusive_while_it_lives_and_stealable_once_it_lapses() {
    let Some(endpoint) = test_endpoint() else {
        return;
    };
    let config = config(&endpoint).await;
    let table = unique("exclusive");
    let client = provision_table(&config, &table).await;
    let store = DynamoLeaseStore::new(&config, &table);
    let shard_a = LeaseKey::new("orders", "shard-a");
    let shard_b = LeaseKey::new("orders", "shard-b");

    assert!(
        store
            .acquire(&shard_a, "owner-a", TTL)
            .await
            .expect("acquire"),
        "an unowned shard is taken",
    );
    assert!(
        !store
            .acquire(&shard_a, "owner-b", TTL)
            .await
            .expect("acquire"),
        "a live lease is refused to a second owner",
    );
    assert!(
        store.renew(&shard_a, "owner-a", TTL).await.expect("renew"),
        "the owner heartbeats its own lease",
    );
    assert!(
        !store.renew(&shard_a, "owner-b", TTL).await.expect("renew"),
        "a lease that is not yours cannot be heartbeated",
    );
    assert_eq!(
        text(
            &item(&client, &table, "orders:shard-a").await,
            "lease_owner"
        ),
        Some("owner-a".to_owned()),
        "the table must name the owner that holds the shard",
    );

    // A lease taken for no time at all has lapsed by the time the next call reaches the table.
    assert!(
        store
            .acquire(&shard_b, "owner-a", Duration::ZERO)
            .await
            .expect("acquire"),
        "an unowned shard is taken",
    );
    assert!(
        store
            .acquire(&shard_b, "owner-b", TTL)
            .await
            .expect("steal"),
        "a lapsed lease is stealable",
    );
    assert!(
        !store.renew(&shard_b, "owner-a", TTL).await.expect("renew"),
        "the fenced owner must not be able to heartbeat",
    );
    assert!(
        !store
            .checkpoint(&shard_b, "owner-a", "42")
            .await
            .expect("checkpoint"),
        "the fenced owner must not be able to record progress",
    );
    let stolen = item(&client, &table, "orders:shard-b").await;
    assert_eq!(
        text(&stolen, "lease_owner"),
        Some("owner-b".to_owned()),
        "the table must name the owner that stole the shard",
    );
    assert!(
        !stolen.contains_key("checkpoint"),
        "a refused checkpoint must leave no progress behind",
    );
}

/// Progress is the shard's, not the lease holder's: a checkpoint outlives the release, and the
/// next owner resumes from it. Writing one without the lease is refused.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_checkpoint_is_conditional_on_the_lease_and_outlives_the_release() {
    let Some(endpoint) = test_endpoint() else {
        return;
    };
    let config = config(&endpoint).await;
    let table = unique("checkpoint");
    let client = provision_table(&config, &table).await;
    let store = DynamoLeaseStore::new(&config, &table);
    let shard_a = LeaseKey::new("orders", "shard-a");

    assert!(
        store
            .acquire(&shard_a, "owner-a", TTL)
            .await
            .expect("acquire"),
        "an unowned shard is taken",
    );
    assert!(
        store
            .checkpoint(&shard_a, "owner-a", "seq-1")
            .await
            .expect("checkpoint"),
        "the owner records progress",
    );
    store
        .release(&shard_a, "owner-a")
        .await
        .expect("the owner hands the shard back");

    let released = item(&client, &table, "orders:shard-a").await;
    assert!(
        !released.contains_key("lease_owner"),
        "a released lease leaves no owner in the table",
    );
    assert_eq!(
        text(&released, "checkpoint"),
        Some("seq-1".to_owned()),
        "progress belongs to the shard and outlives the lease",
    );
    assert_eq!(
        store
            .read(&shard_a)
            .await
            .expect("read")
            .checkpoint
            .as_deref(),
        Some("seq-1"),
    );

    assert!(
        !store
            .checkpoint(&shard_a, "owner-b", "seq-2")
            .await
            .expect("checkpoint"),
        "a checkpoint without the lease is refused",
    );
    assert_eq!(
        store
            .read(&shard_a)
            .await
            .expect("read")
            .checkpoint
            .as_deref(),
        Some("seq-1"),
        "a refused checkpoint must not move the shard's progress",
    );

    assert!(
        store
            .acquire(&shard_a, "owner-b", TTL)
            .await
            .expect("acquire"),
        "a released shard is taken by the next owner",
    );
    assert!(
        store
            .checkpoint(&shard_a, "owner-b", "seq-2")
            .await
            .expect("checkpoint"),
        "the new owner records progress",
    );
    assert_eq!(
        text(&item(&client, &table, "orders:shard-a").await, "checkpoint"),
        Some("seq-2".to_owned()),
    );
}

/// The store where it is used: a subscription over a real shard, checkpointing into a real table.
/// The acknowledged record's own sequence number has to be what the table holds, and the record
/// left unsettled has to leave it there.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_subscription_records_its_progress_in_the_table() {
    let Some(endpoint) = test_endpoint() else {
        return;
    };
    let config = config(&endpoint).await;
    let table = unique("progress");
    let client = provision_table(&config, &table).await;
    let store = Arc::new(DynamoLeaseStore::new(&config, &table));

    let connected: ConnectedKinesisBroker = KinesisBroker::from_config(config.clone())
        .lease_store(store as Arc<dyn LeaseStore>)
        .owner_id("instance-a")
        .connect()
        .await
        .expect("broker connects");

    let streams = live::Streams::default();
    let stream_name = streams.own(unique("progress"));
    let mut subscriber = StartAt::new(
        KinesisStream::new(stream_name.as_str())
            .create_if_missing(1)
            .poll_interval(Duration::from_millis(200)),
        KinesisPosition::horizon(),
    )
    .subscribe(&connected)
    .await
    .expect("subscription opens");

    let publisher = connected.publisher();
    for payload in [b"settled".as_slice(), b"left".as_slice()] {
        publisher
            .message(&Raw(payload.to_vec()))
            .to(&stream_name)
            .publish()
            .await
            .expect("publish succeeds");
    }

    let mut stream = pin!(subscriber.stream());
    let settled = tokio::time::timeout(RECV_TIMEOUT, stream.next())
        .await
        .expect("delivery arrives")
        .expect("stream is open")
        .expect("delivery is ok");
    assert_eq!(settled.payload(), b"settled");
    let shard = settled
        .headers()
        .get_str(SHARD_HEADER)
        .expect("every delivery names its shard")
        .to_owned();
    let sequence = settled
        .headers()
        .get_str(SEQUENCE_HEADER)
        .expect("every delivery names its sequence number")
        .to_owned();
    settled.ack().await.expect("ack succeeds");
    // One row per stream and shard, keyed `stream:shard`.
    let row = format!("{stream_name}:{shard}");

    // The write is the ack's own, so the table answers as soon as the checkpoint lands.
    let deadline = tokio::time::Instant::now() + RECV_TIMEOUT;
    while tokio::time::Instant::now() < deadline {
        if text(&item(&client, &table, &row).await, "checkpoint").as_deref() == Some(&sequence) {
            break;
        }
    }
    assert_eq!(
        text(&item(&client, &table, &row).await, "checkpoint"),
        Some(sequence.clone()),
        "the table must hold the sequence number of the record that was acknowledged",
    );

    let left = tokio::time::timeout(RECV_TIMEOUT, stream.next())
        .await
        .expect("delivery arrives")
        .expect("stream is open")
        .expect("delivery is ok");
    assert_eq!(left.payload(), b"left");
    assert!(
        matches!(left.nack(true).await, Err(AckError::Unsupported)),
        "a shard cannot requeue one record",
    );
    assert_eq!(
        text(&item(&client, &table, &row).await, "checkpoint"),
        Some(sequence),
        "a record left unhandled must not move the shard's progress",
    );

    connected.shutdown().await.expect("shutdown succeeds");
}

/// Where a reading opened is the shard's, like its checkpoint: only the lease holder writes it, and
/// it outlives the release, so the next owner finds it. A row written before the field existed
/// reads as a shard with no recorded opening.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn where_a_reading_opened_is_conditional_on_the_lease_and_outlives_the_release() {
    let Some(endpoint) = test_endpoint() else {
        return;
    };
    let config = config(&endpoint).await;
    let table = unique("opened");
    let client = provision_table(&config, &table).await;
    let store = DynamoLeaseStore::new(&config, &table);
    let shard_a = LeaseKey::new("orders", "shard-a");

    // A row as 0.7.1 writes it: a lease, and no opening.
    assert!(
        store
            .acquire(&shard_a, "owner-a", TTL)
            .await
            .expect("acquire")
    );
    assert_eq!(
        store.read(&shard_a).await.expect("read").opened_at,
        None,
        "a row without the attribute has no recorded opening",
    );

    assert!(
        store
            .record_opened_at(&shard_a, "owner-a", "seq-1")
            .await
            .expect("record"),
        "the holder records where its reading opened",
    );
    assert!(
        !store
            .record_opened_at(&shard_a, "owner-b", "seq-9")
            .await
            .expect("record"),
        "an owner without the lease is refused",
    );
    store
        .release(&shard_a, "owner-a")
        .await
        .expect("the owner hands the shard back");
    assert_eq!(
        text(&item(&client, &table, "orders:shard-a").await, "opened_at"),
        Some("seq-1".to_owned()),
        "the opening belongs to the shard and outlives the lease",
    );
    let state = store.read(&shard_a).await.expect("read");
    assert_eq!(state.opened_at.as_deref(), Some("seq-1"));
    assert_eq!(state.checkpoint, None);
}

/// Every stream's first shard has the same id, so a table serving two streams must hold two rows
/// for it: one stream's lease, progress and finished mark never reach the other's.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_same_shard_id_on_two_streams_is_two_rows() {
    let Some(endpoint) = test_endpoint() else {
        return;
    };
    let config = config(&endpoint).await;
    let table = unique("streams");
    let client = provision_table(&config, &table).await;
    let store = DynamoLeaseStore::new(&config, &table);
    let orders = LeaseKey::new("orders", "shardId-000000000000");
    let refunds = LeaseKey::new("refunds", "shardId-000000000000");

    assert!(
        store
            .acquire(&orders, "owner-a", TTL)
            .await
            .expect("acquire")
    );
    assert!(
        store
            .acquire(&refunds, "owner-b", TTL)
            .await
            .expect("acquire"),
        "a lease on one stream must not hold the same shard id on another",
    );
    assert!(
        store
            .checkpoint(&orders, "owner-a", "seq-1")
            .await
            .expect("checkpoint")
    );
    assert!(
        store
            .checkpoint(&refunds, "owner-b", SHARD_END)
            .await
            .expect("checkpoint")
    );
    assert_eq!(
        store
            .read(&orders)
            .await
            .expect("read")
            .checkpoint
            .as_deref(),
        Some("seq-1"),
        "a shard finished on one stream must keep the other stream's progress",
    );
    assert_eq!(
        text(
            &item(&client, &table, "refunds:shardId-000000000000").await,
            "lease_owner"
        ),
        Some("owner-b".to_owned()),
        "each stream's shard is a row of its own, keyed `stream:shard`",
    );
}

/// Writes a row the way earlier versions of the crate did: keyed by the bare shard id, holding a
/// checkpoint and no lease.
async fn put_bare_row(client: &aws_sdk_dynamodb::Client, table: &str, shard: &str, seq: &str) {
    client
        .put_item()
        .table_name(table)
        .item("lease_key", AttributeValue::S(shard.to_owned()))
        .item("checkpoint", AttributeValue::S(seq.to_owned()))
        .send()
        .await
        .expect("the stack stores the row");
}

/// A row an earlier version keyed by the bare shard id does not say which stream it belongs to.
/// The store reads it for the stream the operator names and copies it under that stream's key,
/// ignores it for every other stream, and refuses it while no stream is named. Progress written
/// under the new key wins over it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_bare_row_serves_only_the_stream_it_is_declared_for() {
    let Some(endpoint) = test_endpoint() else {
        return;
    };
    let config = config(&endpoint).await;
    let table = unique("legacy");
    let client = provision_table(&config, &table).await;
    put_bare_row(&client, &table, "shard-a", "seq-old").await;
    let orders = LeaseKey::new("orders", "shard-a");
    let refunds = LeaseKey::new("refunds", "shard-a");

    let undeclared = DynamoLeaseStore::new(&config, &table);
    let refused = undeclared
        .read(&orders)
        .await
        .expect_err("a bare row with no stream named for it is refused")
        .to_string();
    for name in [table.as_str(), "shard-a", "orders", "legacy_stream"] {
        assert!(
            refused.contains(name),
            "the refusal must name `{name}`: {refused}",
        );
    }

    let store = DynamoLeaseStore::new(&config, &table).legacy_stream("orders");
    assert_eq!(
        store.read(&refunds).await.expect("read").checkpoint,
        None,
        "a bare row declared for one stream must not become another's progress",
    );
    assert_eq!(
        store
            .read(&orders)
            .await
            .expect("read")
            .checkpoint
            .as_deref(),
        Some("seq-old"),
        "the declared stream resumes from the bare row",
    );
    assert_eq!(
        text(&item(&client, &table, "orders:shard-a").await, "checkpoint"),
        Some("seq-old".to_owned()),
        "the first read copies the bare row's progress under the stream's own key",
    );
    assert_eq!(
        undeclared
            .read(&orders)
            .await
            .expect("a copied row needs no declaration")
            .checkpoint
            .as_deref(),
        Some("seq-old"),
    );

    assert!(
        store
            .acquire(&orders, "owner-a", TTL)
            .await
            .expect("acquire")
    );
    assert!(
        store
            .checkpoint(&orders, "owner-a", "seq-new")
            .await
            .expect("checkpoint")
    );
    assert_eq!(
        store
            .read(&orders)
            .await
            .expect("read")
            .checkpoint
            .as_deref(),
        Some("seq-new"),
        "progress under the stream's own key wins over the bare row",
    );
    assert_eq!(
        text(&item(&client, &table, "shard-a").await, "checkpoint"),
        Some("seq-old".to_owned()),
        "the bare row is left as it was, for the operator to delete",
    );
}

/// The upgrade where it is met: a table an earlier version wrote holds the stream's progress
/// under the bare shard id, and the upgraded service resumes right after that record instead of
/// starting over or at the tip.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_table_from_an_earlier_version_resumes_from_its_bare_row() {
    let Some(endpoint) = test_endpoint() else {
        return;
    };
    let config = config(&endpoint).await;
    let table = unique("upgrade");
    let client = provision_table(&config, &table).await;
    let streams = live::Streams::default();
    let stream_name = streams.own(unique("upgrade"));

    let kinesis = aws_sdk_kinesis::Client::new(&config);
    kinesis
        .create_stream()
        .stream_name(&stream_name)
        .shard_count(1)
        .send()
        .await
        .expect("the stack creates the stream");
    kinesis
        .wait_until_stream_exists()
        .stream_name(&stream_name)
        .wait(Duration::from_mins(1))
        .await
        .expect("the stream becomes usable");
    let mut written = Vec::new();
    for payload in ["handled", "pending"] {
        let output = kinesis
            .put_record()
            .stream_name(&stream_name)
            .partition_key("key")
            .data(Blob::new(payload.as_bytes()))
            .send()
            .await
            .expect("the stack stores the record");
        written.push((
            output.shard_id().to_owned(),
            output.sequence_number().to_owned(),
        ));
    }
    let (shard, handled) = written[0].clone();
    // The earlier version checkpointed the first record under the bare shard id.
    put_bare_row(&client, &table, &shard, &handled).await;

    let store =
        Arc::new(DynamoLeaseStore::new(&config, &table).legacy_stream(stream_name.as_str()));
    let connected: ConnectedKinesisBroker = KinesisBroker::from_config(config.clone())
        .lease_store(store as Arc<dyn LeaseStore>)
        .owner_id("instance-a")
        .connect()
        .await
        .expect("broker connects");
    let mut subscriber = KinesisStream::new(stream_name.as_str())
        .poll_interval(Duration::from_millis(200))
        .subscribe(&connected)
        .await
        .expect("subscription opens");
    let mut stream = pin!(subscriber.stream());
    let resumed = tokio::time::timeout(RECV_TIMEOUT, stream.next())
        .await
        .expect("delivery arrives")
        .expect("stream is open")
        .expect("delivery is ok");
    assert_eq!(
        resumed.payload(),
        b"pending",
        "the upgraded service resumes right after the record the earlier version checkpointed",
    );
    let sequence = resumed
        .headers()
        .get_str(SEQUENCE_HEADER)
        .expect("every delivery names its sequence number")
        .to_owned();
    resumed.ack().await.expect("ack succeeds");
    assert_eq!(
        text(
            &item(&client, &table, &format!("{stream_name}:{shard}")).await,
            "checkpoint"
        ),
        Some(sequence),
        "progress after the upgrade is written under the stream's own key",
    );

    connected.shutdown().await.expect("shutdown succeeds");
}

/// Two instances of a service that reads from the tip, on one lease table: the first reads a
/// record and stops before it checkpoints, and the second, already running, takes the shard over.
/// The records the first one read and never settled are delivered by the second, not skipped by a
/// reader that opens at the tip again.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_takeover_without_a_checkpoint_resumes_where_the_previous_owner_started_reading() {
    let Some(endpoint) = test_endpoint() else {
        return;
    };
    let config = config(&endpoint).await;
    let table = unique("takeover");
    let client = provision_table(&config, &table).await;
    let streams = live::Streams::default();
    let stream_name = streams.own(unique("takeover"));
    let instance = async |owner: &str| -> ConnectedKinesisBroker {
        KinesisBroker::from_config(config.clone())
            .lease_store(Arc::new(DynamoLeaseStore::new(&config, &table)) as Arc<dyn LeaseStore>)
            .owner_id(owner)
            .connect()
            .await
            .expect("broker connects")
    };
    let from_the_tip = || {
        StartAt::new(
            KinesisStream::new(stream_name.as_str())
                .create_if_missing(1)
                .poll_interval(Duration::from_millis(200)),
            KinesisPosition::latest(),
        )
    };

    let first = instance("instance-a").await;
    let mut first_subscriber = from_the_tip()
        .subscribe(&first)
        .await
        .expect("subscription opens");
    // The second instance starts while the first holds the shard, so it reads nothing yet.
    let second = instance("instance-b").await;
    let mut second_subscriber = from_the_tip()
        .subscribe(&second)
        .await
        .expect("subscription opens");

    let publisher = first.publisher();
    for payload in [b"read".as_slice(), b"unread".as_slice()] {
        publisher
            .message(&Raw(payload.to_vec()))
            .to(&stream_name)
            .publish()
            .await
            .expect("publish succeeds");
    }
    let row = {
        let mut stream = pin!(first_subscriber.stream());
        let read = tokio::time::timeout(RECV_TIMEOUT, stream.next())
            .await
            .expect("delivery arrives")
            .expect("stream is open")
            .expect("delivery is ok");
        assert_eq!(read.payload(), b"read");
        let shard = read
            .headers()
            .get_str(SHARD_HEADER)
            .expect("every delivery names its shard")
            .to_owned();
        format!("{stream_name}:{shard}")
    };
    // The first instance stops here: it read a record, and checkpointed nothing.
    drop(first_subscriber);
    first.shutdown().await.expect("shutdown succeeds");
    let deadline = tokio::time::Instant::now() + RECV_TIMEOUT;
    while item(&client, &table, &row)
        .await
        .contains_key("lease_owner")
    {
        assert!(
            tokio::time::Instant::now() < deadline,
            "the stopped instance must release its lease",
        );
    }
    assert!(
        !item(&client, &table, &row).await.contains_key("checkpoint"),
        "the first instance must leave no checkpoint behind",
    );

    second
        .publisher()
        .message(&Raw(b"after".to_vec()))
        .to(&stream_name)
        .publish()
        .await
        .expect("publish succeeds");
    // The second instance takes the free shard at its next listing, within ten seconds.
    let mut stream = pin!(second_subscriber.stream());
    let mut received = Vec::new();
    while received.last().map(String::as_str) != Some("after") {
        let Ok(delivery) = tokio::time::timeout(RECV_TIMEOUT, stream.next()).await else {
            break;
        };
        let delivery = delivery.expect("stream is open").expect("delivery is ok");
        received.push(String::from_utf8_lossy(delivery.payload()).into_owned());
        delivery.ack().await.expect("ack succeeds");
    }
    assert_eq!(
        received,
        ["read", "unread", "after"],
        "the new owner resumes at the first record the previous owner read",
    );

    second.shutdown().await.expect("shutdown succeeds");
}
