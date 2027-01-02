//! End-to-end checks against a local stack, gated behind `KINESIS_TEST_ENDPOINT`.
//!
//! What lives here is what only a server can answer: the wire the crate writes and reads back,
//! and the shard-lease and checkpoint semantics behind acknowledgement. Handler behaviour -
//! delivery contexts, repositioning from a handler, batch bodies - is a service-level concern and
//! is covered on the framework's harness in `harness_kinesis.rs`; the `Seekable` contract itself
//! is covered by the framework's own suite in `conformance_kinesis.rs`, in process and against
//! this stack.
//!
//! Start one with `just brokers-up`, then:
//! `KINESIS_TEST_ENDPOINT=http://127.0.0.1:4566 cargo test --all-features -- --test-threads=1`.

use crate::raw_message::raw;
use std::future::poll_fn;
use std::pin::pin;
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use futures::StreamExt;
use futures::future::BoxFuture;
use tokio::runtime;
use tokio::sync::Notify;

use ruststream::nonzero;
use ruststream::runtime::{PublishError, PublishExt};
use ruststream::{
    AckError, BatchStream, BatchSubscriber, Broker, ConnectedBroker, HeaderMap, IncomingMessage,
    Outgoing, PublishPolicy, Serialized, Settle, StartAt, Subscriber, SubscriptionSource,
};
use ruststream_kinesis::{
    ConnectedKinesisBroker, KinesisBroker, KinesisError, KinesisPosition, KinesisPublish,
    KinesisPublishSteps, KinesisStream, LeaseError, LeaseKey, LeaseState, LeaseStore,
    MemoryLeaseStore, PARTITION_KEY_HEADER, SEQUENCE_HEADER,
};

use crate::live;

const RECV_TIMEOUT: Duration = Duration::from_secs(30);

/// The stack's endpoint, or `None` to skip the live checks below. Under `RUSTSTREAM_REQUIRE_LIVE`
/// a missing endpoint is a failure instead, so a job that started a stack cannot report `ok`
/// without having reached it.
fn test_endpoint() -> Option<String> {
    live::url("KINESIS_TEST_ENDPOINT")
}

/// A lease store that announces a release.
///
/// Handing a shard back is the moment a dropped subscription's reader has stopped, and it is the
/// only such moment a test can observe: the reader is a detached task, so waiting for it means
/// waiting on the store it coordinates through. Leasing is a pluggable trait precisely so a
/// deployment can supply its own, and a test is a deployment.
#[derive(Debug, Default)]
struct ReleaseWatch {
    inner: MemoryLeaseStore,
    released: Notify,
}

impl ReleaseWatch {
    /// Resolves once a reader has handed a shard back. `notify_one` stores a permit, so a
    /// release that happened before this call is not missed.
    async fn released(&self) {
        self.released.notified().await;
    }
}

impl LeaseStore for ReleaseWatch {
    fn acquire<'a>(
        &'a self,
        key: &'a LeaseKey,
        owner: &'a str,
        ttl: Duration,
    ) -> BoxFuture<'a, Result<bool, LeaseError>> {
        self.inner.acquire(key, owner, ttl)
    }

    fn renew<'a>(
        &'a self,
        key: &'a LeaseKey,
        owner: &'a str,
        ttl: Duration,
    ) -> BoxFuture<'a, Result<bool, LeaseError>> {
        self.inner.renew(key, owner, ttl)
    }

    fn checkpoint<'a>(
        &'a self,
        key: &'a LeaseKey,
        owner: &'a str,
        sequence: &'a str,
    ) -> BoxFuture<'a, Result<bool, LeaseError>> {
        self.inner.checkpoint(key, owner, sequence)
    }

    fn record_opened_at<'a>(
        &'a self,
        key: &'a LeaseKey,
        owner: &'a str,
        sequence: &'a str,
    ) -> BoxFuture<'a, Result<bool, LeaseError>> {
        self.inner.record_opened_at(key, owner, sequence)
    }

    fn read<'a>(&'a self, key: &'a LeaseKey) -> BoxFuture<'a, Result<LeaseState, LeaseError>> {
        self.inner.read(key)
    }

    fn release<'a>(
        &'a self,
        key: &'a LeaseKey,
        owner: &'a str,
    ) -> BoxFuture<'a, Result<(), LeaseError>> {
        Box::pin(async move {
            let outcome = self.inner.release(key, owner).await;
            self.released.notify_one();
            outcome
        })
    }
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

/// Connects with a lease store the test can wait on, for the checks that hand a shard from one
/// subscription to the next.
async fn connect_watching(endpoint: &str, leases: &Arc<ReleaseWatch>) -> ConnectedKinesisBroker {
    broker(endpoint)
        .lease_store(Arc::clone(leases) as Arc<dyn LeaseStore>)
        .connect()
        .await
        .expect("broker connects")
}

/// Per-test unique stream, so runs do not observe each other's leftovers.
fn unique(name: &str) -> String {
    format!("it-{name}-{}", std::process::id())
}

/// The plain descriptor: every shard resumes from its checkpoint, and a shard without one
/// opens at the tip.
fn source(stream: &str) -> KinesisStream {
    KinesisStream::new(stream)
        .create_if_missing(1)
        .poll_interval(Duration::from_millis(200))
}

/// The same descriptor opened at the trim horizon, the way `start_at(..)` opens it: a forced
/// position, so it also beats a stored checkpoint.
fn from_horizon(stream: &str) -> StartAt<KinesisStream, KinesisPosition> {
    StartAt::new(source(stream), KinesisPosition::horizon())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn roundtrip_preserves_payload_headers_and_partition_key() {
    let Some(endpoint) = test_endpoint() else {
        return;
    };
    let connected = connect(&endpoint).await;

    let streams = live::Streams::default();
    let stream_name = streams.own(unique("roundtrip"));
    let mut subscriber = from_horizon(&stream_name)
        .subscribe(&connected)
        .await
        .expect("subscription opens");

    let mut headers = HeaderMap::new();
    headers.insert("content-type", "application/json");
    headers.insert("x-tenant", "acme");
    headers.insert(PARTITION_KEY_HEADER, "user-42");
    let publisher = connected.publisher();
    publisher
        .message(&raw(b"{\"id\":1}"))
        .to(&stream_name)
        .with_headers(headers)
        .publish()
        .await
        .expect("publish succeeds");

    let mut stream = pin!(subscriber.stream());
    let message = tokio::time::timeout(RECV_TIMEOUT, stream.next())
        .await
        .expect("delivery arrives")
        .expect("stream is open")
        .expect("delivery is ok");

    assert_eq!(message.payload(), b"{\"id\":1}");
    assert_eq!(
        message.headers().get_str("content-type"),
        Some("application/json")
    );
    assert_eq!(message.headers().get_str("x-tenant"), Some("acme"));
    assert_eq!(message.partition_key(), Some(b"user-42".as_slice()));
    assert!(message.headers().get_str(SEQUENCE_HEADER).is_some());
    message.ack().await.expect("ack succeeds");

    connected.shutdown().await.expect("shutdown succeeds");
}

/// The wait a descriptor names is the one the service's subscription closes a short batch after.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_short_batch_waits_as_long_as_its_descriptor_says() {
    const WAIT: Duration = Duration::from_secs(3);
    let Some(endpoint) = test_endpoint() else {
        return;
    };
    let connected = connect(&endpoint).await;

    let streams = live::Streams::default();
    let stream_name = streams.own(unique("batch-wait"));
    let mut subscriber = from_horizon(&stream_name)
        .map_inner(|stream| stream.batch_wait(WAIT))
        .subscribe(&connected)
        .await
        .expect("subscription opens");

    let published = Instant::now();
    connected
        .publisher()
        .message(&raw(b"1"))
        .to(&stream_name)
        .publish()
        .await
        .expect("publish succeeds");

    let mut batches = pin!(subscriber.batches(nonzero!(10)));
    let mut batch = Vec::new();
    tokio::time::timeout(
        RECV_TIMEOUT,
        poll_fn(|cx| batches.as_mut().poll_fill(cx, &mut batch)),
    )
    .await
    .expect("a batch arrives")
    .expect("stream is open")
    .expect("batch is ok");
    assert!(
        published.elapsed() >= WAIT,
        "the batch went out after {:?}",
        published.elapsed()
    );
    for message in batch {
        message.ack().await.expect("ack succeeds");
    }

    connected.shutdown().await.expect("shutdown succeeds");
}

/// A subscription opened from another runtime keeps reading after that runtime stops.
///
/// A handler on a dedicated thread runs on a runtime of its own, and the shard coordinator and
/// readers a subscription starts belong to the runtime the broker connected on: started on the
/// caller's runtime they would die with it, and the subscription would end with no error.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_subscription_opened_from_another_runtime_outlives_it() {
    let Some(endpoint) = test_endpoint() else {
        return;
    };
    let connected = connect(&endpoint).await;
    let streams = live::Streams::default();
    let stream_name = streams.own(unique("foreign-runtime"));
    let opening = from_horizon(&stream_name);

    let mut subscriber = thread::scope(|scope| {
        scope
            .spawn(|| {
                let runtime = runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .expect("the caller's runtime builds");
                let subscriber = runtime
                    .block_on(opening.subscribe(&connected))
                    .expect("subscription opens");
                drop(runtime);
                subscriber
            })
            .join()
            .expect("the caller's thread finishes")
    });

    connected
        .publisher()
        .message(&raw(b"after"))
        .to(&stream_name)
        .publish()
        .await
        .expect("publish succeeds");

    let mut stream = pin!(subscriber.stream());
    let message = tokio::time::timeout(RECV_TIMEOUT, stream.next())
        .await
        .expect("delivery arrives")
        .expect("the subscription is still reading after the runtime it was opened on stopped")
        .expect("delivery is ok");
    assert_eq!(message.payload(), b"after");
    message.ack().await.expect("ack succeeds");

    connected.shutdown().await.expect("shutdown succeeds");
}

/// Bytes the test already holds encoded: a serialized type reaches the stream as it is, so this
/// check stays about the partition key rather than about a codec.
#[derive(Outgoing, Serialized)]
struct Seed(Vec<u8>);

/// The partition key a call names has to land in the record's own field, which is the only place
/// Kinesis keeps one - the header a delivery reports is rebuilt from it, so only a server can
/// answer whether the step reached the record or merely the header map.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_step_puts_the_partition_key_on_the_record() {
    let Some(endpoint) = test_endpoint() else {
        return;
    };
    let connected = connect(&endpoint).await;

    let streams = live::Streams::default();
    let stream_name = streams.own(unique("keyed"));
    let mut subscriber = from_horizon(&stream_name)
        .subscribe(&connected)
        .await
        .expect("subscription opens");

    connected
        .publisher()
        .message(&Seed(b"{\"id\":1}".to_vec()))
        .to(stream_name.as_str())
        .partition_key("tenant-acme")
        .publish()
        .await
        .expect("publish succeeds");

    let mut stream = pin!(subscriber.stream());
    let message = tokio::time::timeout(RECV_TIMEOUT, stream.next())
        .await
        .expect("delivery arrives")
        .expect("stream is open")
        .expect("delivery is ok");

    assert_eq!(message.partition_key(), Some(b"tenant-acme".as_slice()));
    assert_eq!(message.payload(), b"{\"id\":1}");
    message.ack().await.expect("ack succeeds");

    connected.shutdown().await.expect("shutdown succeeds");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn checkpoints_resume_where_acknowledgement_stopped() {
    let Some(endpoint) = test_endpoint() else {
        return;
    };
    let leases = Arc::new(ReleaseWatch::default());
    let connected = connect_watching(&endpoint, &leases).await;

    let streams = live::Streams::default();
    let stream_name = streams.own(unique("resume"));
    let publisher = connected.publisher();

    // First pass: consume and acknowledge two records.
    {
        let mut subscriber = from_horizon(&stream_name)
            .subscribe(&connected)
            .await
            .expect("subscription opens");
        for payload in [b"one".as_slice(), b"two".as_slice()] {
            publisher
                .message(&raw(payload))
                .to(&stream_name)
                .publish()
                .await
                .expect("publish succeeds");
        }
        let mut stream = pin!(subscriber.stream());
        for _ in 0..2 {
            let message = tokio::time::timeout(RECV_TIMEOUT, stream.next())
                .await
                .expect("delivery arrives")
                .expect("stream is open")
                .expect("delivery is ok");
            message.ack().await.expect("ack succeeds");
        }
    }
    // The dropped subscription's reader hands the shard back on its way out; that release is the
    // signal, not a guessed teardown delay.
    tokio::time::timeout(RECV_TIMEOUT, leases.released())
        .await
        .expect("the first reader releases its shard");

    // Second pass over the same broker (same lease store), on the plain descriptor: with no
    // position forced, the shard resumes from its checkpoint and the acknowledged records
    // stay consumed.
    publisher
        .message(&raw(b"three"))
        .to(&stream_name)
        .publish()
        .await
        .expect("publish succeeds");
    let mut subscriber = source(&stream_name)
        .subscribe(&connected)
        .await
        .expect("subscription reopens");
    let mut stream = pin!(subscriber.stream());
    let message = tokio::time::timeout(RECV_TIMEOUT, stream.next())
        .await
        .expect("delivery arrives")
        .expect("stream is open")
        .expect("delivery is ok");
    assert_eq!(message.payload(), b"three");
    message.ack().await.expect("ack succeeds");

    connected.shutdown().await.expect("shutdown succeeds");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_unacknowledged_record_replays_on_the_next_lease() {
    let Some(endpoint) = test_endpoint() else {
        return;
    };
    let leases = Arc::new(ReleaseWatch::default());
    let connected = connect_watching(&endpoint, &leases).await;

    let streams = live::Streams::default();
    let stream_name = streams.own(unique("replay"));
    let publisher = connected.publisher();

    // The first record is acknowledged, so it checkpoints; the second is not, which wedges
    // the watermark there even though the third is handled.
    {
        let mut subscriber = from_horizon(&stream_name)
            .subscribe(&connected)
            .await
            .expect("subscription opens");
        for payload in [
            b"first".as_slice(),
            b"sticky".as_slice(),
            b"after".as_slice(),
        ] {
            publisher
                .message(&raw(payload))
                .to(&stream_name)
                .publish()
                .await
                .expect("publish succeeds");
        }
        let mut stream = pin!(subscriber.stream());
        for expected in [
            b"first".as_slice(),
            b"sticky".as_slice(),
            b"after".as_slice(),
        ] {
            let message = tokio::time::timeout(RECV_TIMEOUT, stream.next())
                .await
                .expect("delivery arrives")
                .expect("stream is open")
                .expect("delivery is ok");
            assert_eq!(message.payload(), expected);
            if expected == b"sticky" {
                // A requeue a shard cannot perform leaves the record unhandled: the watermark must
                // not advance.
                assert!(
                    matches!(message.nack(true).await, Err(AckError::Unsupported)),
                    "a shard cannot requeue one record",
                );
            } else {
                message.ack().await.expect("ack succeeds");
            }
        }
    }
    tokio::time::timeout(RECV_TIMEOUT, leases.released())
        .await
        .expect("the first reader releases its shard");

    // The plain descriptor resumes from the checkpoint, which never moved past the
    // unacknowledged record: it and everything after it are delivered again.
    let mut subscriber = source(&stream_name)
        .subscribe(&connected)
        .await
        .expect("subscription reopens");
    let mut stream = pin!(subscriber.stream());
    let replayed = tokio::time::timeout(RECV_TIMEOUT, stream.next())
        .await
        .expect("replay arrives")
        .expect("stream is open")
        .expect("replay is ok");
    assert_eq!(replayed.payload(), b"sticky");
    replayed.ack().await.expect("ack succeeds");

    connected.shutdown().await.expect("shutdown succeeds");
}

/// A record the framework dropped is one the shard must not hand back. `nack(requeue = false)`
/// checkpoints past it, which is what `HandlerOutcome::drop()` does for a poison record, and only
/// a second lease over the same shard shows whether the cursor really moved.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_dropped_record_is_retired_and_never_comes_back() {
    let Some(endpoint) = test_endpoint() else {
        return;
    };
    let leases = Arc::new(ReleaseWatch::default());
    let connected = connect_watching(&endpoint, &leases).await;

    let streams = live::Streams::default();
    let stream_name = streams.own(unique("dropped"));
    let publisher = connected.publisher();

    {
        let mut subscriber = from_horizon(&stream_name)
            .subscribe(&connected)
            .await
            .expect("subscription opens");
        for payload in [b"poison".as_slice(), b"sound".as_slice()] {
            publisher
                .message(&raw(payload))
                .to(&stream_name)
                .publish()
                .await
                .expect("publish succeeds");
        }
        let mut stream = pin!(subscriber.stream());
        for expected in [b"poison".as_slice(), b"sound".as_slice()] {
            let message = tokio::time::timeout(RECV_TIMEOUT, stream.next())
                .await
                .expect("delivery arrives")
                .expect("stream is open")
                .expect("delivery is ok");
            assert_eq!(message.payload(), expected);
            if expected == b"poison" {
                message.nack(false).await.expect("the drop succeeds");
            } else {
                message.ack().await.expect("ack succeeds");
            }
        }
    }
    tokio::time::timeout(RECV_TIMEOUT, leases.released())
        .await
        .expect("the first reader releases its shard");

    // The checkpoint passed the dropped record, so the next lease starts after it: the only
    // record left to deliver is the one published now.
    publisher
        .message(&raw(b"later"))
        .to(&stream_name)
        .publish()
        .await
        .expect("publish succeeds");
    let mut subscriber = source(&stream_name)
        .subscribe(&connected)
        .await
        .expect("subscription reopens");
    let mut stream = pin!(subscriber.stream());
    let message = tokio::time::timeout(RECV_TIMEOUT, stream.next())
        .await
        .expect("delivery arrives")
        .expect("stream is open")
        .expect("delivery is ok");
    assert_eq!(
        message.payload(),
        b"later",
        "a dropped record must not be handed back by the next lease",
    );
    message.ack().await.expect("ack succeeds");

    connected.shutdown().await.expect("shutdown succeeds");
}

/// The four magic bytes of a KPL aggregate, and a body behind them.
const KPL_AGGREGATE: [u8; 5] = [0xF3, 0x89, 0x9A, 0xC2, 0x01];

/// An aggregated record is refused rather than handed to a handler as opaque protobuf, and the
/// shard keeps reading: the refusal is one record's, not the subscription's. The in-process
/// transport has no such record to make, so only a stack carries these bytes to a reader.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_kpl_aggregated_record_is_refused_and_the_shard_reads_on() {
    let Some(endpoint) = test_endpoint() else {
        return;
    };
    let connected = connect(&endpoint).await;

    let streams = live::Streams::default();
    let stream_name = streams.own(unique("aggregated"));
    let mut subscriber = from_horizon(&stream_name)
        .subscribe(&connected)
        .await
        .expect("subscription opens");

    let publisher = connected.publisher();
    publisher
        .message(&raw(KPL_AGGREGATE))
        .to(&stream_name)
        .publish()
        .await
        .expect("publish succeeds");

    let mut stream = pin!(subscriber.stream());
    let refused = tokio::time::timeout(RECV_TIMEOUT, stream.next())
        .await
        .expect("the reader reports the record")
        .expect("stream is open")
        .expect_err("an aggregated record is not a delivery");
    assert!(
        matches!(refused, KinesisError::AggregatedRecord { .. }),
        "expected the aggregation refusal, got {refused:?}",
    );

    publisher
        .message(&raw(b"plain"))
        .to(&stream_name)
        .publish()
        .await
        .expect("publish succeeds");
    let delivered = tokio::time::timeout(RECV_TIMEOUT, stream.next())
        .await
        .expect("delivery arrives")
        .expect("stream is open")
        .expect("delivery is ok");
    assert_eq!(delivered.payload(), b"plain");
    delivered.ack().await.expect("ack succeeds");

    connected.shutdown().await.expect("shutdown succeeds");
}

/// A stream nobody created takes no record, and the failure names the stream it could not reach.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_publish_to_a_missing_stream_names_the_stream() {
    let Some(endpoint) = test_endpoint() else {
        return;
    };
    let connected = connect(&endpoint).await;

    let streams = live::Streams::default();
    let missing = streams.own(unique("absent-publish"));
    let failure = connected
        .publisher()
        .message(&raw(b"nowhere"))
        .to(&missing)
        .publish()
        .await
        .expect_err("a stream that was never created cannot take a record");
    let PublishError::Publish {
        source: KinesisError::Publish { stream, source },
        ..
    } = &failure
    else {
        panic!("expected a publish failure, got {failure:?}")
    };
    assert_eq!(stream, &missing);
    assert!(
        source.to_string().contains("ResourceNotFound"),
        "the cause chain must name what the service answered, got {source}",
    );

    connected.shutdown().await.expect("shutdown succeeds");
}

/// A descriptor that does not create its stream is refused when the subscription opens, so a
/// mistyped stream name fails the start of a service rather than reporting itself once per shard
/// sync for as long as it runs. The same descriptor creating the stream opens on the same name.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_subscription_on_a_missing_stream_is_refused_when_it_opens() {
    let Some(endpoint) = test_endpoint() else {
        return;
    };
    let connected = connect(&endpoint).await;

    let streams = live::Streams::default();
    let missing = streams.own(unique("absent-subscribe"));
    let refused = KinesisStream::new(missing.as_str())
        .subscribe(&connected)
        .await
        .expect_err("a stream the service does not have cannot be subscribed to");
    let KinesisError::Stream {
        stream,
        source: cause,
    } = &refused
    else {
        panic!("expected a stream failure, got {refused:?}")
    };
    assert_eq!(stream, &missing);
    assert!(
        cause.to_string().contains("ResourceNotFound"),
        "the cause chain must name what the service answered, got {cause}",
    );

    let subscriber = source(&missing)
        .subscribe(&connected)
        .await
        .expect("the descriptor that creates the stream opens on the same name");
    drop(subscriber);

    connected.shutdown().await.expect("shutdown succeeds");
}

/// One broker reads a stream once. Its shards are leased and checkpointed per stream under the
/// broker's one owner id, so a second subscription to the stream on the same broker would take the
/// same leases: the two would overwrite each other's checkpoints, and one finishing a shard would
/// stop the other mid-shard. The second subscription is refused when it opens; a second broker with
/// a lease store of its own reads the stream in full beside the first, and the stream opens again
/// on the first broker once its subscription is gone.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_second_subscription_to_one_stream_is_refused_when_it_opens() {
    let Some(endpoint) = test_endpoint() else {
        return;
    };
    let connected = connect(&endpoint).await;
    let streams = live::Streams::default();
    let stream_name = streams.own(unique("twice"));

    let mut first = from_horizon(&stream_name)
        .subscribe(&connected)
        .await
        .expect("the first subscription opens");
    let refused = source(&stream_name)
        .subscribe(&connected)
        .await
        .expect_err("a second subscription to the stream on one broker must be refused");
    let message = refused.to_string();
    assert!(
        message.contains(&format!("'{stream_name}'")) && message.contains("second `KinesisBroker`"),
        "the error names the stream and the way to read it twice: {message}",
    );

    let elsewhere = connect(&endpoint).await;
    let mut second = from_horizon(&stream_name)
        .subscribe(&elsewhere)
        .await
        .expect("a broker with its own lease store reads the stream too");
    connected
        .publisher()
        .message(&raw(b"both"))
        .to(&stream_name)
        .publish()
        .await
        .expect("publish succeeds");
    for subscriber in [&mut first, &mut second] {
        let mut stream = pin!(subscriber.stream());
        let message = tokio::time::timeout(RECV_TIMEOUT, stream.next())
            .await
            .expect("delivery arrives")
            .expect("stream is open")
            .expect("delivery is ok");
        assert_eq!(message.payload(), b"both");
        message.ack().await.expect("ack succeeds");
    }

    drop(first);
    let reopened = source(&stream_name)
        .subscribe(&connected)
        .await
        .expect("the stream opens again once the first subscription is gone");
    drop(reopened);
    drop(second);

    connected.shutdown().await.expect("shutdown succeeds");
    elsewhere.shutdown().await.expect("shutdown succeeds");
}

/// The two rungs of the partition-key ladder that have no call site: the key a mount site fixed
/// on the policy, and the spreading key a record gets when nothing named one. Both are resolved
/// inside the publisher and written into the record's own field, so only a delivery off a real
/// stream shows which one the record actually carries.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_policy_key_and_the_spreading_fallback_reach_the_record() {
    let Some(endpoint) = test_endpoint() else {
        return;
    };
    let connected = connect(&endpoint).await;

    let streams = live::Streams::default();
    let stream_name = streams.own(unique("ladder"));
    let mut subscriber = from_horizon(&stream_name)
        .subscribe(&connected)
        .await
        .expect("subscription opens");

    // The production policy, paired against the connected broker exactly as a mount site pairs it.
    let from_policy = KinesisPublish::default()
        .partition_key("tenant-acme")
        .pair(&connected)
        .await
        .expect("the policy pairs with the connected broker");
    from_policy
        .message(&raw(b"policy"))
        .to(&stream_name)
        .publish()
        .await
        .expect("publish succeeds");
    connected
        .publisher()
        .message(&raw(b"spread"))
        .to(&stream_name)
        .publish()
        .await
        .expect("publish succeeds");

    // One shard, so the two records arrive in the order they were published.
    let mut stream = pin!(subscriber.stream());
    let keyed = tokio::time::timeout(RECV_TIMEOUT, stream.next())
        .await
        .expect("delivery arrives")
        .expect("stream is open")
        .expect("delivery is ok");
    assert_eq!(keyed.payload(), b"policy");
    assert_eq!(keyed.partition_key(), Some(b"tenant-acme".as_slice()));
    keyed.ack().await.expect("ack succeeds");

    let spread = tokio::time::timeout(RECV_TIMEOUT, stream.next())
        .await
        .expect("delivery arrives")
        .expect("stream is open")
        .expect("delivery is ok");
    assert_eq!(spread.payload(), b"spread");
    let key = spread
        .headers()
        .get_str(PARTITION_KEY_HEADER)
        .expect("a record cannot go out without a key");
    assert!(
        key.starts_with("rs-"),
        "expected the spreading fallback key, got {key:?}",
    );
    spread.ack().await.expect("ack succeeds");

    connected.shutdown().await.expect("shutdown succeeds");
}
