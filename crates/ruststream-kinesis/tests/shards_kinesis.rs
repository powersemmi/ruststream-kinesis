//! The shard set of a real stream, gated behind `KINESIS_TEST_ENDPOINT`.
//!
//! This is what the crate adds on top of the SDK and what no in-process transport has: a stream
//! is cut into shards, the service picks a record's shard from its partition key, and the set
//! changes under a running subscription when the stream is resharded. A stream connected in process
//! has one shard, so every claim here needs a stack.
//!
//! Start one with `just brokers-up`, then:
//! `KINESIS_TEST_ENDPOINT=http://127.0.0.1:4566 cargo test --all-features -- --test-threads=1`.

use std::collections::{HashMap, HashSet};
use std::pin::pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use aws_config::{BehaviorVersion, Region};
use aws_sdk_kinesis::client::Waiters;
use aws_sdk_kinesis::primitives::Blob;
use aws_sdk_kinesis::types::{PutRecordsRequestEntry, Shard};
use futures::StreamExt;
use futures::future::BoxFuture;
use tokio::sync::Notify;

use ruststream::{
    Broker, ConnectedBroker, HeaderMap, IncomingMessage, OutgoingMessage, Publisher, Settle,
    StartAt, Subscriber, SubscriptionSource,
};
use ruststream_kinesis::{
    ConnectedKinesisBroker, KinesisBroker, KinesisPosition, KinesisPublisher, KinesisStream,
    LeaseError, LeaseKey, LeaseState, LeaseStore, MemoryLeaseStore, PARTITION_KEY_HEADER,
    SHARD_END, SHARD_HEADER,
};

use crate::live;

const RECV_TIMEOUT: Duration = Duration::from_mins(1);
/// Records published under one key, and distinct keys published beside them. Sixteen keys over
/// two shards cover both: the service hashes the key, so which shard each one takes is fixed.
const PINNED: usize = 8;
const SPREAD: usize = 16;
/// Records published while two subscriptions contend for the one shard that holds them.
const RECORDS: usize = 4;
/// How long the contended stream is watched after the last record, for a copy that should not
/// exist.
const QUIET: Duration = Duration::from_secs(2);
/// How long the lease of an instance that died stays live before another may take it. Short, so
/// the takeover lands on the coordinator's next pass rather than one after it.
const DEAD_LEASE: Duration = Duration::from_secs(2);
/// Longer than the ten seconds between two listings of the shards.
const PAST_A_LISTING: Duration = Duration::from_secs(12);

/// The stack's endpoint, or `None` to skip the live checks below. Under `RUSTSTREAM_REQUIRE_LIVE`
/// a missing endpoint is a failure instead, so a job that started a stack cannot report `ok`
/// without having reached it.
fn test_endpoint() -> Option<String> {
    live::url("KINESIS_TEST_ENDPOINT")
}

fn broker(endpoint: &str) -> KinesisBroker {
    KinesisBroker::new()
        .endpoint(endpoint)
        .test_credentials()
        .region("us-east-1")
}

async fn connect(endpoint: &str) -> ConnectedKinesisBroker {
    broker(endpoint).connect().await.expect("broker connects")
}

/// Connects with a lease store the test keeps a handle on, so it can read back what the readers
/// recorded about the shards they finished.
async fn connect_with(endpoint: &str, leases: &Arc<MemoryLeaseStore>) -> ConnectedKinesisBroker {
    broker(endpoint)
        .lease_store(Arc::clone(leases) as Arc<dyn LeaseStore>)
        .connect()
        .await
        .expect("broker connects")
}

/// Per-test unique stream, so runs do not observe each other's leftovers.
fn unique(name: &str) -> String {
    format!("sh-{name}-{}", std::process::id())
}

/// A client onto the same stack, for the shard set itself: what the service provisioned, which
/// shards a split produced, and which of them are closed.
async fn observer(endpoint: &str) -> aws_sdk_kinesis::Client {
    let config = aws_config::defaults(BehaviorVersion::latest())
        .endpoint_url(endpoint)
        .region(Region::new("us-east-1"))
        .test_credentials()
        .load()
        .await;
    aws_sdk_kinesis::Client::new(&config)
}

/// The stream's shards as the service reports them.
async fn shards_of(client: &aws_sdk_kinesis::Client, stream: &str) -> Vec<Shard> {
    client
        .list_shards()
        .stream_name(stream)
        .send()
        .await
        .expect("the stack lists the shards")
        .shards()
        .to_vec()
}

/// Whether the service has closed this shard: a split or a merge ends its sequence range.
fn is_closed(shard: &Shard) -> bool {
    shard
        .sequence_number_range()
        .and_then(|range| range.ending_sequence_number())
        .is_some()
}

/// Publishes one record under `key`, the portable spelling of the partition key: the record's own
/// field carries it, and the service picks the shard from it.
async fn publish_keyed(publisher: &KinesisPublisher, stream: &str, key: &str, payload: &str) {
    let mut headers = HeaderMap::new();
    headers.insert(PARTITION_KEY_HEADER, key.to_owned());
    publisher
        .publish(
            OutgoingMessage::new(stream, payload.as_bytes()).with_headers(headers),
            None,
        )
        .await
        .expect("publish succeeds");
}

/// The descriptor with a short pause between reads, so a live test is not paced by the service's
/// one-second recommendation.
fn source(stream: &str) -> KinesisStream {
    KinesisStream::new(stream).poll_interval(Duration::from_millis(200))
}

/// The same descriptor, creating the stream with `shards` and opened at the trim horizon, so
/// every record the test publishes is read whether or not the reader was up when it landed.
fn from_horizon(stream: &str, shards: i32) -> StartAt<KinesisStream, KinesisPosition> {
    StartAt::new(
        source(stream).create_if_missing(shards),
        KinesisPosition::horizon(),
    )
}

/// Splits `parent` down the middle of its own hash key range and waits until the stream is usable
/// again, then holds the service to what a split means: the parent closed, and two children
/// naming it.
async fn split_in_half(client: &aws_sdk_kinesis::Client, stream: &str, parent: &str) {
    let shards = shards_of(client, stream).await;
    let range = shards
        .iter()
        .find(|shard| shard.shard_id() == parent)
        .and_then(Shard::hash_key_range)
        .expect("the parent shard reports its hash key range");
    let low: u128 = range
        .starting_hash_key()
        .parse()
        .expect("a hash key is a 128-bit decimal");
    let high: u128 = range
        .ending_hash_key()
        .parse()
        .expect("a hash key is a 128-bit decimal");
    client
        .split_shard()
        .stream_name(stream)
        .shard_to_split(parent)
        .new_starting_hash_key((low + (high - low) / 2).to_string())
        .send()
        .await
        .expect("the stack splits the shard");
    client
        .wait_until_stream_exists()
        .stream_name(stream)
        .wait(Duration::from_mins(1))
        .await
        .expect("the stream becomes usable again");

    let after = shards_of(client, stream).await;
    assert_eq!(
        after.len(),
        3,
        "a split leaves the closed parent and its two children",
    );
    assert_eq!(
        after
            .iter()
            .filter(|shard| shard.parent_shard_id() == Some(parent))
            .count(),
        2,
        "both children must name the parent",
    );
    assert!(
        after
            .iter()
            .any(|shard| shard.shard_id() == parent && is_closed(shard)),
        "the parent must be closed once it is split",
    );
}

/// `create_if_missing(n)` is the one descriptor setting that changes the service's own state, and
/// the shard count it provisions is the service's answer, not the descriptor's. The second mount
/// is the other half: an existing stream is left as it is, whatever the descriptor would have
/// asked for.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn create_if_missing_provisions_the_shard_count_it_names() {
    let Some(endpoint) = test_endpoint() else {
        return;
    };
    let client = observer(&endpoint).await;
    let connected = connect(&endpoint).await;
    let streams = live::Streams::default();
    let stream_name = streams.own(unique("provision"));

    let subscriber = source(&stream_name)
        .create_if_missing(3)
        .subscribe(&connected)
        .await
        .expect("subscription opens and creates the stream");
    let provisioned = shards_of(&client, &stream_name).await;
    assert_eq!(
        provisioned.len(),
        3,
        "the service must hold the shards the descriptor named",
    );
    drop(subscriber);

    let second = source(&stream_name)
        .create_if_missing(1)
        .subscribe(&connected)
        .await
        .expect("subscription opens on the existing stream");
    let unchanged = shards_of(&client, &stream_name).await;
    assert_eq!(
        unchanged.len(),
        3,
        "a stream that exists is used as it is, not reshaped to the descriptor's count",
    );
    drop(second);

    connected.shutdown().await.expect("shutdown succeeds");
}

/// The partition key is the shard a record lands on, and the service picks that shard, not the
/// crate. One key means one shard - which is what buys per-key ordering and costs one shard's
/// throughput - and distinct keys spread over the stream.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_partition_key_pins_its_records_to_one_shard_and_distinct_keys_spread() {
    let Some(endpoint) = test_endpoint() else {
        return;
    };
    let connected = connect(&endpoint).await;
    let streams = live::Streams::default();
    let stream_name = streams.own(unique("routing"));

    let mut subscriber = from_horizon(&stream_name, 2)
        .subscribe(&connected)
        .await
        .expect("subscription opens");

    let publisher = connected.publisher();
    for index in 0..PINNED {
        publish_keyed(
            &publisher,
            &stream_name,
            "tenant-acme",
            &format!("pinned-{index}"),
        )
        .await;
    }
    for index in 0..SPREAD {
        let name = format!("spread-{index}");
        publish_keyed(&publisher, &stream_name, &name, &name).await;
    }

    // Two shards deliver into one channel, so the arrival order across them is the readers' and
    // the assertion is about the grouping rather than the sequence.
    let mut by_payload: HashMap<String, String> = HashMap::new();
    let mut stream = pin!(subscriber.stream());
    for _ in 0..(PINNED + SPREAD) {
        let message = tokio::time::timeout(RECV_TIMEOUT, stream.next())
            .await
            .expect("delivery arrives")
            .expect("stream is open")
            .expect("delivery is ok");
        let shard = message
            .headers()
            .get_str(SHARD_HEADER)
            .expect("every delivery names its shard")
            .to_owned();
        let payload = String::from_utf8(message.payload().to_vec()).expect("the payload is text");
        by_payload.insert(payload, shard);
        message.ack().await.expect("ack succeeds");
    }

    let pinned: HashSet<&String> = (0..PINNED)
        .map(|index| {
            by_payload
                .get(&format!("pinned-{index}"))
                .expect("every pinned record arrives")
        })
        .collect();
    assert_eq!(
        pinned.len(),
        1,
        "records under one key must share one shard, got {pinned:?}",
    );
    let spread: HashSet<&String> = (0..SPREAD)
        .map(|index| {
            by_payload
                .get(&format!("spread-{index}"))
                .expect("every spread record arrives")
        })
        .collect();
    assert_eq!(
        spread.len(),
        2,
        "distinct keys must reach both shards of the stream, got {spread:?}",
    );

    connected.shutdown().await.expect("shutdown succeeds");
}

/// A split is the moment the shard set changes under a running subscription. The crate's promise
/// is that the children start only once the parent is fully consumed, which is what keeps a key's
/// records in order across the split, and the parent is then marked finished for good.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_split_hands_the_stream_to_the_children_once_the_parent_is_consumed() {
    let Some(endpoint) = test_endpoint() else {
        return;
    };
    let client = observer(&endpoint).await;
    let leases = Arc::new(MemoryLeaseStore::new());
    let connected = connect_with(&endpoint, &leases).await;
    let streams = live::Streams::default();
    let stream_name = streams.own(unique("split"));

    let mut subscriber = from_horizon(&stream_name, 1)
        .subscribe(&connected)
        .await
        .expect("subscription opens");
    let publisher = connected.publisher();
    publisher
        .publish(
            OutgoingMessage::new(&stream_name, b"before-the-split".as_slice()),
            None,
        )
        .await
        .expect("publish succeeds");

    let mut stream = pin!(subscriber.stream());
    let before = tokio::time::timeout(RECV_TIMEOUT, stream.next())
        .await
        .expect("delivery arrives")
        .expect("stream is open")
        .expect("delivery is ok");
    assert_eq!(before.payload(), b"before-the-split");
    let parent = before
        .headers()
        .get_str(SHARD_HEADER)
        .expect("every delivery names its shard")
        .to_owned();
    before.ack().await.expect("ack succeeds");

    split_in_half(&client, &stream_name, &parent).await;

    // Two keys, so the records reach both halves of the key space the children took over.
    for (index, key) in ["spread-0", "spread-1"].into_iter().enumerate() {
        publish_keyed(&publisher, &stream_name, key, &format!("after-{index}")).await;
    }

    let mut seen: HashSet<String> = HashSet::new();
    for _ in 0..2 {
        let message = tokio::time::timeout(RECV_TIMEOUT, stream.next())
            .await
            .expect("the children deliver once the parent is consumed")
            .expect("stream is open")
            .expect("delivery is ok");
        let shard = message
            .headers()
            .get_str(SHARD_HEADER)
            .expect("every delivery names its shard")
            .to_owned();
        assert_ne!(
            shard, parent,
            "a record published after the split arrives on a child, not on the closed parent",
        );
        seen.insert(String::from_utf8(message.payload().to_vec()).expect("the payload is text"));
        message.ack().await.expect("ack succeeds");
    }
    assert_eq!(
        seen,
        HashSet::from(["after-0".to_owned(), "after-1".to_owned()]),
        "both children must deliver what landed on them",
    );

    // The parent is finished for good: that checkpoint is the signal its children were allowed to
    // start, and it is what keeps a restarted service from reading the parent again.
    let state = leases
        .read(&LeaseKey::new(stream_name.as_str(), parent.as_str()))
        .await
        .expect("the store answers the parent's state");
    assert_eq!(
        state.checkpoint.as_deref(),
        Some(SHARD_END),
        "a fully consumed shard is checkpointed as finished",
    );

    connected.shutdown().await.expect("shutdown succeeds");
}

/// A service that reads at the tip and splits its stream before the first record settled: the
/// parent has no checkpoint yet, and the children still wait for it. What is published to them
/// meanwhile arrives after it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_split_with_a_record_unsettled_keeps_order_and_loses_nothing_at_the_tip() {
    let Some(endpoint) = test_endpoint() else {
        return;
    };
    let client = observer(&endpoint).await;
    let connected = connect(&endpoint).await;
    let streams = live::Streams::default();
    let stream_name = streams.own(unique("split-unsettled"));

    let mut subscriber = source(&stream_name)
        .create_if_missing(1)
        .subscribe(&connected)
        .await
        .expect("subscription opens");
    let publisher = connected.publisher();
    publish_keyed(&publisher, &stream_name, "parent", "before-0").await;
    publish_keyed(&publisher, &stream_name, "parent", "before-1").await;

    let mut stream = pin!(subscriber.stream());
    let first = tokio::time::timeout(RECV_TIMEOUT, stream.next())
        .await
        .expect("delivery arrives")
        .expect("stream is open")
        .expect("delivery is ok");
    let parent = first
        .headers()
        .get_str(SHARD_HEADER)
        .expect("every delivery names its shard")
        .to_owned();
    split_in_half(&client, &stream_name, &parent).await;
    publish_keyed(&publisher, &stream_name, "spread-0", "after-0").await;
    publish_keyed(&publisher, &stream_name, "spread-1", "after-1").await;

    // A slow handler: nothing settles until the coordinator has listed the children.
    let mut held = vec![first];
    while let Ok(next) = tokio::time::timeout(PAST_A_LISTING, stream.next()).await {
        held.push(next.expect("stream is open").expect("delivery is ok"));
    }
    let mut seen = Vec::new();
    for message in held {
        seen.push(String::from_utf8_lossy(message.payload()).into_owned());
        message.ack().await.expect("ack succeeds");
    }
    assert_eq!(seen, ["before-0", "before-1"], "the children wait");

    seen.clear();
    for _ in 0..2 {
        seen.push(next_payload(&mut stream).await);
    }
    seen.sort();
    assert_eq!(seen, ["after-0", "after-1"]);

    connected.shutdown().await.expect("shutdown succeeds");
}

/// The same split of a shard that never got a record, listed before its reader has seen it end:
/// what is published to the children meanwhile is delivered.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_split_of_a_quiet_shard_loses_nothing_at_the_tip() {
    let Some(endpoint) = test_endpoint() else {
        return;
    };
    let client = observer(&endpoint).await;
    let connected = connect(&endpoint).await;
    let streams = live::Streams::default();
    let stream_name = streams.own(unique("split-quiet"));

    // The pause between reads is longer than the pause between listings, so the listing that
    // shows the children comes first.
    let mut subscriber = source(&stream_name)
        .poll_interval(PAST_A_LISTING * 2)
        .create_if_missing(1)
        .subscribe(&connected)
        .await
        .expect("subscription opens");
    let publisher = connected.publisher();
    let parent = shards_of(&client, &stream_name).await[0]
        .shard_id()
        .to_owned();
    let mut stream = pin!(subscriber.stream());

    split_in_half(&client, &stream_name, &parent).await;
    publish_keyed(&publisher, &stream_name, "spread-0", "after-0").await;
    publish_keyed(&publisher, &stream_name, "spread-1", "after-1").await;

    let mut seen = Vec::new();
    for _ in 0..2 {
        seen.push(next_payload(&mut stream).await);
    }
    seen.sort();
    assert_eq!(seen, ["after-0", "after-1"]);

    connected.shutdown().await.expect("shutdown succeeds");
}

/// The next delivery's payload, settled.
async fn next_payload<S, M>(stream: &mut S) -> String
where
    S: futures::Stream<Item = Result<M, ruststream_kinesis::KinesisError>> + Unpin,
    M: IncomingMessage + Settle,
{
    let message = tokio::time::timeout(RECV_TIMEOUT, stream.next())
        .await
        .expect("delivery arrives")
        .expect("stream is open")
        .expect("delivery is ok");
    let payload = String::from_utf8_lossy(message.payload()).into_owned();
    message.ack().await.expect("ack succeeds");
    payload
}

/// One instance reads a shard at a time. Two subscriptions over one stream, sharing the lease
/// store a deployment would share, and the records go to whichever took the lease - never to
/// both. This is the promise behind at-least-once delivery on a sharded log, and it lives in the
/// coordinator that takes leases, not in the store the other suite exercises.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn one_instance_reads_a_shard_and_the_other_waits() {
    let Some(endpoint) = test_endpoint() else {
        return;
    };
    // The store is shared, the owner ids are not: each broker mints its own.
    let leases = Arc::new(MemoryLeaseStore::new());
    let first = connect_with(&endpoint, &leases).await;
    let second = connect_with(&endpoint, &leases).await;
    let streams = live::Streams::default();
    let stream_name = streams.own(unique("exclusive"));

    let mut one = from_horizon(&stream_name, 1)
        .subscribe(&first)
        .await
        .expect("the first subscription opens");
    let mut other = from_horizon(&stream_name, 1)
        .subscribe(&second)
        .await
        .expect("the second subscription opens");

    let publisher = first.publisher();
    for index in 0..RECORDS {
        publish_keyed(
            &publisher,
            &stream_name,
            "tenant-acme",
            &format!("record-{index}"),
        )
        .await;
    }

    // Counting stops on a quiet window rather than on the fourth record, so a second reader
    // handing out its own copies is counted instead of being cut off by the loop.
    let mut to_one = 0_usize;
    let mut to_other = 0_usize;
    let mut one_stream = pin!(one.stream());
    let mut other_stream = pin!(other.stream());
    loop {
        let step = if to_one + to_other < RECORDS {
            RECV_TIMEOUT
        } else {
            QUIET
        };
        let next = tokio::time::timeout(step, async {
            tokio::select! {
                Some(Ok(message)) = one_stream.next() => {
                    message.ack().await.expect("ack succeeds");
                    Some(true)
                }
                Some(Ok(message)) = other_stream.next() => {
                    message.ack().await.expect("ack succeeds");
                    Some(false)
                }
                else => None,
            }
        })
        .await;
        match next {
            Ok(Some(true)) => to_one += 1,
            Ok(Some(false)) => to_other += 1,
            Ok(None) | Err(_) => break,
        }
    }

    assert!(
        (to_one, to_other) == (RECORDS, 0) || (to_one, to_other) == (0, RECORDS),
        "one shard is one instance's: got {to_one} and {to_other}",
    );

    first.shutdown().await.expect("shutdown succeeds");
    second.shutdown().await.expect("shutdown succeeds");
}

/// A merge is the other half of resharding, and the only one with two parents to wait for: the
/// crate gates a child on its parent and its adjacent parent alike, which is what keeps a key's
/// records in order when two shards become one.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_merge_gates_the_child_on_both_of_its_parents() {
    let Some(endpoint) = test_endpoint() else {
        return;
    };
    let client = observer(&endpoint).await;
    let leases = Arc::new(MemoryLeaseStore::new());
    let connected = connect_with(&endpoint, &leases).await;
    let streams = live::Streams::default();
    let stream_name = streams.own(unique("merge"));

    let mut subscriber = from_horizon(&stream_name, 2)
        .subscribe(&connected)
        .await
        .expect("subscription opens");
    let publisher = connected.publisher();
    for index in 0..SPREAD {
        let name = format!("spread-{index}");
        publish_keyed(&publisher, &stream_name, &name, &name).await;
    }

    let mut parents: HashSet<String> = HashSet::new();
    let mut stream = pin!(subscriber.stream());
    for _ in 0..SPREAD {
        let message = tokio::time::timeout(RECV_TIMEOUT, stream.next())
            .await
            .expect("delivery arrives")
            .expect("stream is open")
            .expect("delivery is ok");
        parents.insert(
            message
                .headers()
                .get_str(SHARD_HEADER)
                .expect("every delivery names its shard")
                .to_owned(),
        );
        message.ack().await.expect("ack succeeds");
    }
    assert_eq!(parents.len(), 2, "the records must cover both shards");

    let mut ordered: Vec<String> = parents.iter().cloned().collect();
    ordered.sort();
    client
        .merge_shards()
        .stream_name(&stream_name)
        .shard_to_merge(&ordered[0])
        .adjacent_shard_to_merge(&ordered[1])
        .send()
        .await
        .expect("the stack merges the shards");
    client
        .wait_until_stream_exists()
        .stream_name(&stream_name)
        .wait(Duration::from_mins(1))
        .await
        .expect("the stream becomes usable again");

    let merged = shards_of(&client, &stream_name).await;
    let child = merged
        .iter()
        .find(|shard| {
            shard.parent_shard_id() == Some(ordered[0].as_str())
                && shard.adjacent_parent_shard_id() == Some(ordered[1].as_str())
        })
        .expect("the merged child names both of its parents");
    let child_id = child.shard_id().to_owned();

    publish_keyed(&publisher, &stream_name, "spread-0", "after-the-merge").await;
    let delivered = tokio::time::timeout(RECV_TIMEOUT, stream.next())
        .await
        .expect("the child delivers once both parents are consumed")
        .expect("stream is open")
        .expect("delivery is ok");
    assert_eq!(delivered.payload(), b"after-the-merge");
    assert_eq!(
        delivered.headers().get_str(SHARD_HEADER),
        Some(child_id.as_str()),
        "a record published after the merge arrives on the child",
    );
    delivered.ack().await.expect("ack succeeds");

    for parent in &ordered {
        let state = leases
            .read(&LeaseKey::new(stream_name.as_str(), parent.as_str()))
            .await
            .expect("the store answers the parent's state");
        assert_eq!(
            state.checkpoint.as_deref(),
            Some(SHARD_END),
            "both parents must be finished before the child starts",
        );
    }

    connected.shutdown().await.expect("shutdown succeeds");
}

/// A shard taken over mid-run resumes from its checkpoint. The subscription opens at the tip, but
/// the position it opens at belongs to the shards it starts with: one whose lease another instance
/// held, and which this one takes over once that lease lapses, continues right after the last
/// record the other instance checkpointed. Opening it at the tip would skip what the other
/// instance left unread.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_shard_taken_over_mid_run_resumes_from_its_checkpoint() {
    let Some(endpoint) = test_endpoint() else {
        return;
    };
    let client = observer(&endpoint).await;
    let streams = live::Streams::default();
    let stream_name = streams.own(unique("takeover"));
    client
        .create_stream()
        .stream_name(&stream_name)
        .shard_count(1)
        .send()
        .await
        .expect("the stack creates the stream");
    client
        .wait_until_stream_exists()
        .stream_name(&stream_name)
        .wait(Duration::from_mins(1))
        .await
        .expect("the stream becomes usable");
    let mut written = Vec::new();
    for payload in ["handled", "left-unread"] {
        let output = client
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

    // The instance that held the shard checkpointed the first record and then died: its lease
    // lapses on its own.
    let leases = Arc::new(MemoryLeaseStore::new());
    let key = LeaseKey::new(stream_name.as_str(), shard.as_str());
    assert!(
        leases
            .acquire(&key, "dead-instance", DEAD_LEASE)
            .await
            .expect("acquire"),
        "the other instance takes the free shard",
    );
    assert!(
        leases
            .checkpoint(&key, "dead-instance", &handled)
            .await
            .expect("checkpoint"),
        "the other instance records its progress",
    );

    let connected = connect_with(&endpoint, &leases).await;
    let mut subscriber = StartAt::new(source(&stream_name), KinesisPosition::latest())
        .subscribe(&connected)
        .await
        .expect("subscription opens");
    let mut stream = pin!(subscriber.stream());
    let resumed = tokio::time::timeout(RECV_TIMEOUT, stream.next())
        .await
        .expect("the shard is taken over and delivers")
        .expect("stream is open")
        .expect("delivery is ok");
    assert_eq!(
        resumed.payload(),
        b"left-unread",
        "the shard continues right after the other instance's checkpoint",
    );
    resumed.ack().await.expect("ack succeeds");

    connected.shutdown().await.expect("shutdown succeeds");
}

/// A child shard that starts mid-run reads from its own beginning. The subscription opens at the
/// tip, reads its one shard, and the shard is split under it: the records that land on the
/// children before their readers start are part of the stream the subscription follows, so they
/// are delivered, not skipped as history.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_child_shard_started_mid_run_reads_what_landed_before_its_reader() {
    let Some(endpoint) = test_endpoint() else {
        return;
    };
    let client = observer(&endpoint).await;
    let leases = Arc::new(MemoryLeaseStore::new());
    let connected = connect_with(&endpoint, &leases).await;
    let streams = live::Streams::default();
    let stream_name = streams.own(unique("child-tip"));

    let mut subscriber = StartAt::new(
        source(&stream_name).create_if_missing(1),
        KinesisPosition::latest(),
    )
    .subscribe(&connected)
    .await
    .expect("subscription opens");
    let publisher = connected.publisher();
    publisher
        .publish(
            OutgoingMessage::new(&stream_name, b"before-the-split".as_slice()),
            None,
        )
        .await
        .expect("publish succeeds");

    let mut stream = pin!(subscriber.stream());
    let before = tokio::time::timeout(RECV_TIMEOUT, stream.next())
        .await
        .expect("delivery arrives")
        .expect("stream is open")
        .expect("delivery is ok");
    let parent = before
        .headers()
        .get_str(SHARD_HEADER)
        .expect("every delivery names its shard")
        .to_owned();
    before.ack().await.expect("ack succeeds");

    split_in_half(&client, &stream_name, &parent).await;
    // Published at once: the children's readers start only on a later pass of the coordinator,
    // once the parent is checkpointed as finished.
    for (index, key) in ["spread-0", "spread-1"].into_iter().enumerate() {
        publish_keyed(&publisher, &stream_name, key, &format!("after-{index}")).await;
    }

    let mut seen: HashSet<String> = HashSet::new();
    for _ in 0..2 {
        let message = tokio::time::timeout(RECV_TIMEOUT, stream.next())
            .await
            .expect("the children deliver what landed before their readers started")
            .expect("stream is open")
            .expect("delivery is ok");
        seen.insert(String::from_utf8(message.payload().to_vec()).expect("the payload is text"));
        message.ack().await.expect("ack succeeds");
    }
    assert_eq!(
        seen,
        HashSet::from(["after-0".to_owned(), "after-1".to_owned()]),
        "both children must deliver what landed on them",
    );

    connected.shutdown().await.expect("shutdown succeeds");
}

/// Records waiting behind a stalled consumer: more than the subscription holds between its
/// readers and its consumer, so the shard's reader is left waiting for room.
const BACKLOG: usize = 100;
/// Longer than the reader's renewal cadence, so a reader that renews while it waits is seen to.
const RENEWAL: Duration = Duration::from_secs(8);

/// The shared lease store an instance sees, with a switch that hands its shard to another: from
/// then on renewals answer as fenced and the shard cannot be taken again, so the coordinator's next
/// pass does not restart the reader. Every renewal is reported, so the test sees when the reader
/// renewed, not only that it eventually did.
#[derive(Default)]
struct Fenceable {
    leases: MemoryLeaseStore,
    fenced: AtomicBool,
    renewed: Notify,
    refused: Notify,
}

impl LeaseStore for Fenceable {
    fn acquire<'a>(
        &'a self,
        key: &'a LeaseKey,
        owner: &'a str,
        ttl: Duration,
    ) -> BoxFuture<'a, Result<bool, LeaseError>> {
        Box::pin(async move {
            if self.fenced.load(Ordering::Acquire) {
                return Ok(false);
            }
            self.leases.acquire(key, owner, ttl).await
        })
    }

    fn renew<'a>(
        &'a self,
        key: &'a LeaseKey,
        owner: &'a str,
        ttl: Duration,
    ) -> BoxFuture<'a, Result<bool, LeaseError>> {
        Box::pin(async move {
            if self.fenced.load(Ordering::Acquire) {
                self.refused.notify_one();
                return Ok(false);
            }
            let held = self.leases.renew(key, owner, ttl).await?;
            self.renewed.notify_one();
            Ok(held)
        })
    }

    fn checkpoint<'a>(
        &'a self,
        key: &'a LeaseKey,
        owner: &'a str,
        sequence: &'a str,
    ) -> BoxFuture<'a, Result<bool, LeaseError>> {
        self.leases.checkpoint(key, owner, sequence)
    }

    fn record_opened_at<'a>(
        &'a self,
        key: &'a LeaseKey,
        owner: &'a str,
        sequence: &'a str,
    ) -> BoxFuture<'a, Result<bool, LeaseError>> {
        self.leases.record_opened_at(key, owner, sequence)
    }

    fn read<'a>(&'a self, key: &'a LeaseKey) -> BoxFuture<'a, Result<LeaseState, LeaseError>> {
        self.leases.read(key)
    }

    fn release<'a>(
        &'a self,
        key: &'a LeaseKey,
        owner: &'a str,
    ) -> BoxFuture<'a, Result<(), LeaseError>> {
        self.leases.release(key, owner)
    }
}

/// A handler slower than the lease does not cost the instance its shard, and an instance that
/// loses the shard anyway stops at once. The reader keeps renewing while the consumer has no room
/// for its next record; without that, the lease lapses under a stalled handler and a second
/// instance reads the same shard beside the first. Once the store answers that the shard is
/// another's, what the reader had queued is not delivered, and a record still being handled is
/// not checkpointed: the new owner reads from the last checkpoint.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stalled_consumer_keeps_its_lease_and_a_lost_lease_stops_the_shard() {
    let Some(endpoint) = test_endpoint() else {
        return;
    };
    let client = observer(&endpoint).await;
    let streams = live::Streams::default();
    let stream_name = streams.own(unique("stalled"));
    client
        .create_stream()
        .stream_name(&stream_name)
        .shard_count(1)
        .send()
        .await
        .expect("the stack creates the stream");
    client
        .wait_until_stream_exists()
        .stream_name(&stream_name)
        .wait(Duration::from_mins(1))
        .await
        .expect("the stream becomes usable");
    // Written before the subscription opens, so the reader's first read returns the whole backlog
    // and it waits for room inside that one read.
    let entries = (0..BACKLOG)
        .map(|index| {
            PutRecordsRequestEntry::builder()
                .partition_key("key")
                .data(Blob::new(format!("record-{index}")))
                .build()
                .expect("the entry is complete")
        })
        .collect::<Vec<_>>();
    let written = client
        .put_records()
        .stream_name(&stream_name)
        .set_records(Some(entries))
        .send()
        .await
        .expect("the stack stores the records");
    assert_eq!(
        written.failed_record_count(),
        Some(0),
        "every record is stored"
    );
    let shard = written.records()[0]
        .shard_id()
        .expect("a stored record names its shard")
        .to_owned();

    let leases = Arc::new(Fenceable::default());
    let connected = broker(&endpoint)
        .lease_store(Arc::clone(&leases) as Arc<dyn LeaseStore>)
        .connect()
        .await
        .expect("broker connects");
    let mut subscriber = StartAt::new(source(&stream_name), KinesisPosition::horizon())
        .subscribe(&connected)
        .await
        .expect("subscription opens");
    let mut stream = pin!(subscriber.stream());
    let first = tokio::time::timeout(RECV_TIMEOUT, stream.next())
        .await
        .expect("the shard delivers")
        .expect("stream is open")
        .expect("delivery is ok");

    // The consumer stalls on its first record, and the reader has nowhere to put the rest.
    tokio::time::timeout(RENEWAL, leases.renewed.notified())
        .await
        .expect("the reader renews its lease while it waits for room");

    leases.fenced.store(true, Ordering::Release);
    tokio::time::timeout(RENEWAL, leases.refused.notified())
        .await
        .expect("the reader learns that the shard is another's while it waits for room");
    first.ack().await.expect("ack succeeds");
    assert_eq!(
        leases
            .read(&LeaseKey::new(stream_name.as_str(), shard.as_str()))
            .await
            .expect("read")
            .checkpoint,
        None,
        "a record handled after the shard was lost is not checkpointed",
    );
    assert!(
        tokio::time::timeout(QUIET, stream.next()).await.is_err(),
        "what the reader queued before it lost the shard is not delivered",
    );

    connected.shutdown().await.expect("shutdown succeeds");
}
