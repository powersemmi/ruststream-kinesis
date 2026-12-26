//! Where a subscription opens on a stream that was split before it started, gated behind
//! `KINESIS_TEST_ENDPOINT`.
//!
//! A split closes a shard and leaves it in the stream with its records. A start position that
//! reaches into history has to reach that shard too, and its records have to arrive before those
//! of its children, or one partition key is handled out of order.
//!
//! Every record here is put under one partition key, so the order they arrive in is the order they
//! were put in or the test fails.

// Every service here is driven on the test's own task.
#![allow(clippy::future_not_send)]

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use aws_config::{BehaviorVersion, Region};
use aws_sdk_kinesis::client::Waiters;
use aws_sdk_kinesis::primitives::Blob;
use aws_sdk_kinesis::types::ShardIteratorType;
#[cfg(feature = "dynamodb-lease")]
use ruststream_kinesis::DynamoLeaseStore;
use ruststream_kinesis::prelude::*;
use ruststream_kinesis::{
    KinesisContext, KinesisPosition, LeaseKey, LeaseStore, MemoryLeaseStore, SHARD_END,
};
use serde::{Deserialize, Serialize};
use tokio::sync::mpsc;
use tokio::time::{Instant, sleep, timeout};

#[cfg(feature = "dynamodb-lease")]
use crate::leases_kinesis;
use crate::live;
use crate::positions_kinesis::{arrival_millis, past_the_second_of};

/// A child starts on the coordinator's listing after its parent is finished, ten seconds apart,
/// and a fan-out reader waits five between subscriptions: two generations of splits fit.
const BOUND: Duration = Duration::from_secs(60);
/// How long past the last expected record a subscription is watched for one it should not deliver.
const QUIET: Duration = Duration::from_secs(2);
/// More than the subscription's channel holds, so a child read beside its parent gets in between
/// the parent's records.
const PARENT: u64 = 150;
pub(crate) const FIRST_SHARD: &str = "shardId-000000000000";
const KEY: &str = "order-7";

#[derive(Debug, Deserialize, Serialize, Outgoing, schemars::JsonSchema)]
pub(crate) struct Job {
    pub(crate) id: u64,
}

struct Recording {
    seen: mpsc::UnboundedSender<u64>,
    /// The delivery whose handler seeks the whole stream to the horizon, once.
    seek_on: Option<u64>,
    sought: AtomicBool,
}

impl Handle<Job, (), (), KinesisContext> for Recording {
    async fn handle(
        &self,
        job: &Job,
        _outs: &(),
        ctx: &mut Context<'_, KinesisContext>,
    ) -> Result<(), HandlerOutcome> {
        let _ = self.seen.send(job.id);
        if self.seek_on == Some(job.id) && !self.sought.swap(true, Ordering::Relaxed) {
            ctx.context(SeekHandle)
                .seek(KinesisPosition::horizon())
                .await
                .expect("the service takes the horizon");
        }
        Ok(())
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Reader {
    Polling,
    FanOut,
}

/// A stream of this run's own, deleted by the test that made it.
pub(crate) struct Stream {
    pub(crate) client: aws_sdk_kinesis::Client,
    pub(crate) name: String,
}

impl Stream {
    pub(crate) async fn create(endpoint: &str, name: &str) -> Self {
        let config = aws_config::defaults(BehaviorVersion::latest())
            .endpoint_url(endpoint)
            .region(Region::new("us-east-1"))
            .test_credentials()
            .load()
            .await;
        let client = aws_sdk_kinesis::Client::new(&config);
        let name = format!("split-{name}-{}", std::process::id());
        client
            .create_stream()
            .stream_name(&name)
            .shard_count(1)
            .send()
            .await
            .expect("the stack creates the stream");
        let stream = Self { client, name };
        stream.settled().await;
        stream
    }

    pub(crate) async fn settled(&self) {
        self.client
            .wait_until_stream_exists()
            .stream_name(&self.name)
            .wait(Duration::from_mins(1))
            .await
            .expect("the stream becomes usable");
    }

    pub(crate) async fn put(&self, ids: std::ops::Range<u64>) {
        for id in ids {
            self.client
                .put_record()
                .stream_name(&self.name)
                .partition_key(KEY)
                .data(Blob::new(serde_json::to_vec(&Job { id }).expect("encodes")))
                .send()
                .await
                .expect("the stack takes the record");
        }
    }

    /// Splits `shard` at the middle of the hash range starting at `from`, which closes it.
    pub(crate) async fn split(&self, shard: &str, at: u128) {
        self.client
            .split_shard()
            .stream_name(&self.name)
            .shard_to_split(shard)
            .new_starting_hash_key(at.to_string())
            .send()
            .await
            .expect("the stack splits the shard");
        self.settled().await;
    }

    async fn sequence_of_first_record(&self, shard: &str) -> String {
        let iterator = self
            .client
            .get_shard_iterator()
            .stream_name(&self.name)
            .shard_id(shard)
            .shard_iterator_type(ShardIteratorType::TrimHorizon)
            .send()
            .await
            .expect("the stack answers an iterator");
        self.client
            .get_records()
            .shard_iterator(iterator.shard_iterator().expect("an iterator"))
            .limit(1)
            .send()
            .await
            .expect("the stack answers a record")
            .records()[0]
            .sequence_number()
            .to_owned()
    }

    pub(crate) async fn delete(self) {
        self.client
            .delete_stream()
            .stream_name(&self.name)
            .enforce_consumer_deletion(true)
            .send()
            .await
            .expect("the stack deletes the stream");
    }
}

/// Runs a service over the stream from `position`, hands `after_start` the stream once the
/// service is up, and collects what the handler saw until `last` arrived and nothing followed it.
// One run of the service: what it opens on, where it starts, and what the test waits for.
#[allow(clippy::too_many_arguments)]
async fn handled(
    endpoint: &str,
    leases: &Arc<dyn LeaseStore>,
    reader: Reader,
    stream: &Stream,
    position: KinesisPosition,
    after_start: Option<std::ops::Range<u64>>,
    last: u64,
    seek_on: Option<u64>,
) -> Vec<u64> {
    let broker = KinesisBroker::new()
        .endpoint(endpoint)
        .test_credentials()
        .region("us-east-1")
        .lease_store(Arc::clone(leases));
    let (seen, mut events) = mpsc::unbounded_channel();
    let handler = Recording {
        seen,
        seek_on,
        sought: AtomicBool::new(false),
    };
    let info = AppInfo::new("split", "0.1.0");
    let app = match reader {
        Reader::Polling => RustStream::new(info).with_broker(broker, |b| {
            b.include(
                subscriber(KinesisStream::new(&stream.name), handler)
                    .build()
                    .start_at(position),
            )
        }),
        Reader::FanOut => RustStream::new(info).with_broker(broker, |b| {
            b.include(
                subscriber(
                    KinesisFanOut::new(&stream.name, ConsumerName::new("split")),
                    handler,
                )
                .build()
                .start_at(position),
            )
        }),
    };
    let running = app.start().await.expect("the service starts");
    if let Some(ids) = after_start {
        stream.put(ids).await;
    }
    let mut ids = Vec::new();
    let deadline = Instant::now() + BOUND;
    while !ids.contains(&last) {
        match tokio::time::timeout_at(deadline, events.recv()).await {
            Ok(Some(id)) => ids.push(id),
            _ => break,
        }
    }
    while let Ok(Some(id)) = timeout(QUIET, events.recv()).await {
        ids.push(id);
    }
    timeout(Duration::from_secs(15), running.shutdown())
        .await
        .expect("the service stops")
        .expect("the service stops cleanly");
    ids
}

/// Fails with what is missing and where the order first broke, not with two long lists.
fn assert_in_order(handled: &[u64], expected: std::ops::Range<u64>, parent: Option<&str>) {
    let expected: Vec<u64> = expected.collect();
    if handled == expected {
        return;
    }
    let missing = expected.iter().filter(|id| !handled.contains(id)).count();
    let at = handled
        .iter()
        .zip(&expected)
        .position(|(got, want)| got != want);
    panic!(
        "expected {:?}..={:?} in order; {} arrived, {missing} are missing, the order first breaks \
         at {:?} ({:?}); the parent's checkpoint is {parent:?}",
        expected.first(),
        expected.last(),
        handled.len(),
        at,
        at.map(|at| &handled[at..handled.len().min(at + 4)]),
    );
}

async fn checkpoint(leases: &Arc<dyn LeaseStore>, stream: &Stream) -> Option<String> {
    leases
        .read(&LeaseKey::new(stream.name.as_str(), FIRST_SHARD))
        .await
        .expect("the store answers")
        .checkpoint
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_start_at_the_horizon_reads_a_split_parent_before_its_children() {
    let Some(endpoint) = live::url("KINESIS_TEST_ENDPOINT") else {
        return;
    };
    let stream = Stream::create(&endpoint, "horizon").await;
    stream.put(0..PARENT).await;
    stream.split(FIRST_SHARD, u128::MAX / 2).await;
    stream.put(PARENT..PARENT + 5).await;
    let leases = Arc::new(MemoryLeaseStore::default()) as Arc<dyn LeaseStore>;

    let ids = handled(
        &endpoint,
        &leases,
        Reader::Polling,
        &stream,
        KinesisPosition::horizon(),
        None,
        PARENT + 4,
        None,
    )
    .await;

    let parent = checkpoint(&leases, &stream).await;
    stream.delete().await;
    assert_in_order(&ids, 0..PARENT + 5, parent.as_deref());
    assert_eq!(parent.as_deref(), Some(SHARD_END));
}

/// A child of the first split is split again: every generation waits for the one before it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_start_at_the_horizon_reads_two_generations_of_splits_in_order() {
    let Some(endpoint) = live::url("KINESIS_TEST_ENDPOINT") else {
        return;
    };
    let stream = Stream::create(&endpoint, "generations").await;
    stream.put(0..PARENT).await;
    stream.split(FIRST_SHARD, u128::MAX / 2).await;
    stream.put(PARENT..2 * PARENT).await;
    // The key hashes into one of the two children; both are split, so it has a grandchild.
    stream.split("shardId-000000000001", u128::MAX / 4).await;
    stream
        .split("shardId-000000000002", u128::MAX / 4 * 3)
        .await;
    stream.put(2 * PARENT..2 * PARENT + 5).await;
    let leases = Arc::new(MemoryLeaseStore::default()) as Arc<dyn LeaseStore>;

    let ids = handled(
        &endpoint,
        &leases,
        Reader::Polling,
        &stream,
        KinesisPosition::horizon(),
        None,
        2 * PARENT + 4,
        None,
    )
    .await;

    let parent = checkpoint(&leases, &stream).await;
    stream.delete().await;
    assert_in_order(&ids, 0..2 * PARENT + 5, parent.as_deref());
}

/// A service that starts at the horizon again, over the leases its last run left: the parent is
/// marked finished there, and is read again all the same. A start at the tip leaves it finished.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_restart_at_the_horizon_reads_the_finished_parent_again() {
    let Some(endpoint) = live::url("KINESIS_TEST_ENDPOINT") else {
        return;
    };
    let stream = Stream::create(&endpoint, "restart").await;
    stream.put(0..PARENT).await;
    stream.split(FIRST_SHARD, u128::MAX / 2).await;
    stream.put(PARENT..PARENT + 5).await;
    let leases = Arc::new(MemoryLeaseStore::default()) as Arc<dyn LeaseStore>;
    let run = async |position, after, last| {
        handled(
            &endpoint,
            &leases,
            Reader::Polling,
            &stream,
            position,
            after,
            last,
            None,
        )
        .await
    };

    let first = run(KinesisPosition::horizon(), None, PARENT + 4).await;
    let again = run(KinesisPosition::horizon(), None, PARENT + 4).await;
    let parent = checkpoint(&leases, &stream).await;
    let tip = run(
        KinesisPosition::latest(),
        Some(PARENT + 5..PARENT + 6),
        PARENT + 5,
    )
    .await;

    stream.delete().await;
    assert_in_order(&first, 0..PARENT + 5, parent.as_deref());
    assert_in_order(&again, 0..PARENT + 5, parent.as_deref());
    assert_in_order(&tip, PARENT + 5..PARENT + 6, parent.as_deref());
    assert_eq!(parent.as_deref(), Some(SHARD_END));
}

/// The last run stopped halfway through the parent, after an earlier one had checkpointed its
/// children: the next start at the horizon replays the parent and then each child from the
/// beginning, whatever the leases hold.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_start_at_the_horizon_replays_the_children_of_a_half_read_parent() {
    let Some(endpoint) = live::url("KINESIS_TEST_ENDPOINT") else {
        return;
    };
    let stream = Stream::create(&endpoint, "half-read").await;
    stream.put(0..PARENT).await;
    stream.split(FIRST_SHARD, u128::MAX / 2).await;
    stream.put(PARENT..PARENT + 5).await;
    let leases = Arc::new(MemoryLeaseStore::default()) as Arc<dyn LeaseStore>;
    let run = async || {
        handled(
            &endpoint,
            &leases,
            Reader::Polling,
            &stream,
            KinesisPosition::horizon(),
            None,
            PARENT + 4,
            None,
        )
        .await
    };
    let first = run().await;
    let key = LeaseKey::new(stream.name.as_str(), FIRST_SHARD);
    let half = stream.sequence_of_first_record(FIRST_SHARD).await;
    assert!(
        leases
            .acquire(&key, "the-last-run", Duration::from_millis(1))
            .await
            .expect("the store answers")
    );
    assert!(
        leases
            .checkpoint(&key, "the-last-run", &half)
            .await
            .expect("the store answers")
    );
    leases
        .release(&key, "the-last-run")
        .await
        .expect("the store answers");

    let again = run().await;

    stream.delete().await;
    assert_in_order(&first, 0..PARENT + 5, None);
    assert_in_order(&again, 0..PARENT + 5, Some(&half));
}

/// Lease rows that mark a split parent finished although its records were skipped, as a version
/// before this one left them. A start at the tip leaves them alone, and so does a seek from a
/// handler; a start at the horizon reads the parent again, on every start.
#[cfg(feature = "dynamodb-lease")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_parent_wrongly_marked_finished_comes_back_with_a_start_at_the_horizon() {
    let Some(endpoint) = live::url("KINESIS_TEST_ENDPOINT") else {
        return;
    };
    let stream = Stream::create(&endpoint, "marked").await;
    stream.put(0..PARENT).await;
    stream.split(FIRST_SHARD, u128::MAX / 2).await;
    stream.put(PARENT..PARENT + 5).await;
    let config = leases_kinesis::config(&endpoint).await;
    let table = format!("{}-leases", stream.name);
    leases_kinesis::provision_table(&config, &table).await;
    let leases = Arc::new(DynamoLeaseStore::new(&config, &table)) as Arc<dyn LeaseStore>;
    let key = LeaseKey::new(stream.name.as_str(), FIRST_SHARD);
    let lapsed = Duration::from_millis(1);
    assert!(
        leases
            .acquire(&key, "the-old-version", lapsed)
            .await
            .expect("acquire")
    );
    assert!(
        leases
            .checkpoint(&key, "the-old-version", SHARD_END)
            .await
            .expect("checkpoint")
    );
    leases
        .release(&key, "the-old-version")
        .await
        .expect("release");

    let sought = handled(
        &endpoint,
        &leases,
        Reader::Polling,
        &stream,
        KinesisPosition::latest(),
        Some(PARENT + 5..PARENT + 6),
        // The delivery that seeks: the replay follows it.
        PARENT + 5,
        Some(PARENT + 5),
    )
    .await;
    let started = handled(
        &endpoint,
        &leases,
        Reader::Polling,
        &stream,
        KinesisPosition::horizon(),
        None,
        PARENT + 5,
        None,
    )
    .await;
    let restarted = handled(
        &endpoint,
        &leases,
        Reader::Polling,
        &stream,
        KinesisPosition::horizon(),
        None,
        PARENT + 5,
        None,
    )
    .await;

    let parent = checkpoint(&leases, &stream).await;
    stream.delete().await;
    assert!(
        sought.contains(&PARENT) && sought.iter().all(|id| *id >= PARENT),
        "a seek moves the live children and leaves the finished parent: {sought:?}"
    );
    assert_in_order(&started, 0..PARENT + 6, parent.as_deref());
    assert_in_order(&restarted, 0..PARENT + 6, parent.as_deref());
}

/// The position falls inside the parent: what arrived before it stays unread, the rest of the
/// parent comes before the child.
async fn timestamp_inside_the_parent(name: &str) {
    let Some(endpoint) = live::url("KINESIS_TEST_ENDPOINT") else {
        return;
    };
    let stream = Stream::create(&endpoint, name).await;
    stream.put(0..5).await;
    let old = arrival_millis(&stream.client, &stream.name, 5).await;
    past_the_second_of(old[4]).await;
    stream.put(5..PARENT).await;
    let from = arrival_millis(&stream.client, &stream.name, 150).await[5];
    stream.split(FIRST_SHARD, u128::MAX / 2).await;
    stream.put(PARENT..PARENT + 5).await;
    let leases = Arc::new(MemoryLeaseStore::default()) as Arc<dyn LeaseStore>;
    let from = u64::try_from(from).expect("after the epoch");

    let ids = handled(
        &endpoint,
        &leases,
        Reader::Polling,
        &stream,
        KinesisPosition::timestamp(from),
        None,
        PARENT + 4,
        None,
    )
    .await;

    let parent = checkpoint(&leases, &stream).await;
    stream.delete().await;
    assert_in_order(&ids, 5..PARENT + 5, parent.as_deref());
    assert_eq!(parent.as_deref(), Some(SHARD_END));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_start_at_a_timestamp_reads_the_rest_of_a_split_parent_first() {
    timestamp_inside_the_parent("timestamp").await;
}

/// The position falls after everything the parent holds: the parent finishes with nothing to
/// deliver, and the children are not left waiting for it.
async fn timestamp_past_the_parent(name: &str) {
    let Some(endpoint) = live::url("KINESIS_TEST_ENDPOINT") else {
        return;
    };
    let stream = Stream::create(&endpoint, name).await;
    stream.put(0..5).await;
    let old = arrival_millis(&stream.client, &stream.name, 5).await;
    stream.split(FIRST_SHARD, u128::MAX / 2).await;
    past_the_second_of(old[4]).await;
    let from = u64::try_from((old[4] / 1000 + 1) * 1000).expect("after the epoch");
    // A slow clock on the stack's side would leave the parent's records after the position; the
    // wait above is what orders them.
    sleep(Duration::from_millis(10)).await;
    stream.put(5..10).await;
    let leases = Arc::new(MemoryLeaseStore::default()) as Arc<dyn LeaseStore>;

    let ids = handled(
        &endpoint,
        &leases,
        Reader::Polling,
        &stream,
        KinesisPosition::timestamp(from),
        None,
        9,
        None,
    )
    .await;

    let parent = checkpoint(&leases, &stream).await;
    stream.delete().await;
    assert_in_order(&ids, 5..10, parent.as_deref());
    assert_eq!(parent.as_deref(), Some(SHARD_END));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_start_past_a_split_parents_records_reaches_the_children() {
    timestamp_past_the_parent("past").await;
}

/// The tip skips a closed shard: neither it nor what its children already hold is delivered.
async fn latest(reader: Reader, name: &str) {
    let Some(endpoint) = live::url("KINESIS_TEST_ENDPOINT") else {
        return;
    };
    let stream = Stream::create(&endpoint, name).await;
    stream.put(0..5).await;
    stream.split(FIRST_SHARD, u128::MAX / 2).await;
    stream.put(5..10).await;
    let leases = Arc::new(MemoryLeaseStore::default()) as Arc<dyn LeaseStore>;

    let ids = handled(
        &endpoint,
        &leases,
        reader,
        &stream,
        KinesisPosition::latest(),
        Some(10..13),
        12,
        None,
    )
    .await;

    let parent = checkpoint(&leases, &stream).await;
    stream.delete().await;
    assert_in_order(&ids, 10..13, parent.as_deref());
    assert_eq!(parent.as_deref(), Some(SHARD_END));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_start_at_the_tip_skips_a_split_parent() {
    latest(Reader::Polling, "latest").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_fan_out_start_at_the_tip_skips_a_split_parent() {
    let Some(endpoint) = live::url("KINESIS_TEST_ENDPOINT") else {
        return;
    };
    let stream = Stream::create(&endpoint, "fan-latest").await;
    stream.put(0..5).await;
    stream.split(FIRST_SHARD, u128::MAX / 2).await;
    stream.put(5..10).await;

    let ids = handled(
        &endpoint,
        &(Arc::new(MemoryLeaseStore::default()) as Arc<dyn LeaseStore>),
        Reader::FanOut,
        &stream,
        KinesisPosition::latest(),
        Some(10..13),
        12,
        None,
    )
    .await;

    stream.delete().await;
    assert_in_order(&ids, 10..13, None);
}

/// The stack never ends a fan-out subscription to a closed shard, so the parent does not finish
/// there; what it shows is that the parent is read and its child waits for it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_fan_out_start_at_the_horizon_holds_the_child_while_the_parent_is_read() {
    let Some(endpoint) = live::url("KINESIS_TEST_ENDPOINT") else {
        return;
    };
    let stream = Stream::create(&endpoint, "fan-horizon").await;
    stream.put(0..PARENT).await;
    stream.split(FIRST_SHARD, u128::MAX / 2).await;
    stream.put(PARENT..PARENT + 5).await;

    // Never delivered here: `handled` watches past the parent's last record.
    let ids = handled(
        &endpoint,
        &(Arc::new(MemoryLeaseStore::default()) as Arc<dyn LeaseStore>),
        Reader::FanOut,
        &stream,
        KinesisPosition::horizon(),
        None,
        PARENT - 1,
        None,
    )
    .await;

    stream.delete().await;
    assert_in_order(&ids, 0..PARENT, None);
}
