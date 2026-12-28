//! A subscription from the end of a stream that has read nothing, through every break that makes
//! it open its shard again: what was published meanwhile is delivered. Gated behind
//! `KINESIS_TEST_ENDPOINT`; the breaks are made by a proxy in front of the stand.

use std::fmt::Debug;
use std::pin::pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use futures::future::BoxFuture;
use futures::{Stream, StreamExt};
use ruststream::{IncomingMessage, Settle, Subscriber, SubscriptionSource};
use ruststream_kinesis::prelude::*;
use ruststream_kinesis::{
    ConnectedKinesisBroker, LeaseError, LeaseKey, LeaseState, LeaseStore, MemoryLeaseStore,
};
use tokio::sync::Notify;
use tokio::time::{Instant, timeout_at};

use crate::live;
use crate::split_start_kinesis::{Reader, Stream as LiveStream};
// Declared here and not in `live`, which the examples compile too.
#[path = "live/proxy.rs"]
mod proxy;
use proxy::Proxy;

/// How long a record, or a failed read, is waited for.
const BOUND: Duration = Duration::from_secs(90);

/// What breaks a read that has read nothing.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Break {
    /// The connection, for as long as the client takes to come back once.
    Blip,
    /// The connection, until the reader gives up after its failed reads.
    Outage,
    /// The service refuses the shard's first open.
    Refused,
    /// The service fails one read.
    FailedRead,
}

async fn kinesis(endpoint: &str, leases: Option<Arc<dyn LeaseStore>>) -> ConnectedKinesisBroker {
    let broker = KinesisBroker::new()
        .endpoint(endpoint)
        .test_credentials()
        .region("us-east-1");
    let broker = match leases {
        Some(leases) => broker.lease_store(leases),
        None => broker,
    };
    broker.connect().await.expect("the broker connects")
}

/// The next `count` job ids the subscription delivers, acknowledged, each once. Failed reads
/// are passed over.
async fn ids<Delivery, Failure>(
    stream: &mut (impl Stream<Item = Result<Delivery, Failure>> + Unpin),
    count: usize,
) -> Vec<u64>
where
    Delivery: IncomingMessage + Settle,
{
    let deadline = Instant::now() + BOUND;
    let mut ids = Vec::new();
    while ids.len() < count {
        let Ok(Some(item)) = timeout_at(deadline, stream.next()).await else {
            break;
        };
        let Ok(delivery) = item else { continue };
        let job: serde_json::Value =
            serde_json::from_slice(delivery.payload()).expect("a job is JSON");
        let id = job["id"].as_u64().expect("a job has an id");
        delivery.ack().await.expect("the checkpoint is written");
        if !ids.contains(&id) {
            ids.push(id);
        }
    }
    ids
}

/// Waits for `count` failed reads of the shard, with nothing delivered meanwhile.
async fn failed_reads<Delivery, Failure>(
    stream: &mut (impl Stream<Item = Result<Delivery, Failure>> + Unpin),
    count: usize,
) where
    Failure: Debug + std::fmt::Display,
{
    let deadline = Instant::now() + BOUND;
    let mut failed = 0;
    while failed < count {
        let item = timeout_at(deadline, stream.next())
            .await
            .expect("the reads fail in time")
            .expect("the subscription stays open");
        match item {
            Err(err) if err.to_string().contains("read") => failed += 1,
            Err(_) => {}
            Ok(_) => panic!("nothing is delivered while the reads fail"),
        }
    }
}

async fn breaks(name: &str, reader: Reader, breaking: Break) {
    let Some(endpoint) = live::url("KINESIS_TEST_ENDPOINT") else {
        return;
    };
    let stream = LiveStream::create(&endpoint, name).await;
    let proxy = Proxy::start(&endpoint).await;
    let connected = kinesis(&proxy.endpoint, None).await;
    match reader {
        Reader::Polling => {
            let source = KinesisStream::new(&stream.name).poll_interval(Duration::from_millis(200));
            run(
                source,
                &connected,
                &stream,
                &proxy,
                breaking,
                "GetShardIterator",
            )
            .await;
        }
        Reader::FanOut => {
            let source = KinesisFanOut::new(&stream.name, ConsumerName::new("tip"));
            run(
                source,
                &connected,
                &stream,
                &proxy,
                breaking,
                "SubscribeToShard",
            )
            .await;
        }
    }
}

async fn run<Source>(
    source: Source,
    connected: &ConnectedKinesisBroker,
    stream: &LiveStream,
    proxy: &Proxy,
    breaking: Break,
    opens_with: &'static str,
) where
    Source: SubscriptionSource<ConnectedKinesisBroker>,
    Source::Subscriber: Subscriber,
{
    if breaking == Break::Refused {
        proxy.refuse(opens_with, "InvalidArgumentException");
    }
    let mut subscriber = source
        .subscribe(connected)
        .await
        .expect("the subscription opens");
    let mut deliveries = pin!(subscriber.stream());
    match breaking {
        Break::Blip => {
            proxy.cut();
            stream.put(1..4).await;
            // The reader, on its own task, comes back once and finds nobody.
            proxy.turned_away().await;
            proxy.restore();
        }
        Break::Outage => {
            proxy.cut();
            stream.put(1..4).await;
            // One report for each failed read the reader counts before it gives up; the fan-out
            // reader's first is the broken subscription, which it only logs.
            let reports = if opens_with == "GetShardIterator" {
                11
            } else {
                10
            };
            failed_reads(&mut deliveries, reports).await;
            proxy.restore();
        }
        Break::Refused => {
            failed_reads(&mut deliveries, 1).await;
            stream.put(1..4).await;
            proxy.lift();
        }
        Break::FailedRead => {
            proxy.fail_once("GetRecords");
            stream.put(1..4).await;
        }
    }
    let during = ids(&mut deliveries, 3).await;
    stream.put(4..6).await;
    let after = ids(&mut deliveries, 2).await;
    assert_eq!((during, after), (vec![1, 2, 3], vec![4, 5]));
    assert!(!proxy.pending("GetRecords"), "the read was failed");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_broken_connection_skips_nothing_of_a_fan_out() {
    breaks("tip-blip", Reader::FanOut, Break::Blip).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_polling_reader_that_gave_up_skips_nothing() {
    breaks("tip-outage", Reader::Polling, Break::Outage).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_fan_out_reader_that_gave_up_skips_nothing() {
    breaks("tip-fan-outage", Reader::FanOut, Break::Outage).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_refused_first_iterator_skips_nothing() {
    breaks("tip-refused", Reader::Polling, Break::Refused).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_refused_first_subscription_skips_nothing() {
    breaks("tip-fan-refused", Reader::FanOut, Break::Refused).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_failed_read_skips_nothing() {
    breaks("tip-failed", Reader::Polling, Break::FailedRead).await;
}

/// A store that finds one lease gone at its renewal once told to, as after another instance had
/// it for a moment.
#[derive(Default)]
struct Loses {
    inner: MemoryLeaseStore,
    armed: AtomicBool,
    lost: Notify,
}

impl LeaseStore for Loses {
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
        if self.armed.swap(false, Ordering::SeqCst) {
            return Box::pin(async move {
                self.inner.release(key, owner).await?;
                self.lost.notify_one();
                Ok(false)
            });
        }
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
        self.inner.release(key, owner)
    }
}

async fn lost_lease<Source>(
    source: Source,
    connected: &ConnectedKinesisBroker,
    stream: &LiveStream,
    leases: &Loses,
) where
    Source: SubscriptionSource<ConnectedKinesisBroker>,
    Source::Subscriber: Subscriber,
{
    let mut subscriber = source
        .subscribe(connected)
        .await
        .expect("the subscription opens");
    let mut deliveries = pin!(subscriber.stream());
    leases.armed.store(true, Ordering::SeqCst);
    tokio::time::timeout(BOUND, leases.lost.notified())
        .await
        .expect("the lease is renewed");
    stream.put(1..4).await;
    let during = ids(&mut deliveries, 3).await;
    stream.put(4..6).await;
    let after = ids(&mut deliveries, 2).await;
    assert_eq!((during, after), (vec![1, 2, 3], vec![4, 5]));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_lost_lease_skips_nothing() {
    let Some(endpoint) = live::url("KINESIS_TEST_ENDPOINT") else {
        return;
    };
    for reader in [Reader::Polling, Reader::FanOut] {
        let name = match reader {
            Reader::Polling => "tip-lease",
            Reader::FanOut => "tip-fan-lease",
        };
        let stream = LiveStream::create(&endpoint, name).await;
        let leases = Arc::new(Loses::default());
        let store = Arc::clone(&leases) as Arc<dyn LeaseStore>;
        let connected = kinesis(&endpoint, Some(store)).await;
        match reader {
            Reader::Polling => {
                let source = KinesisStream::new(&stream.name);
                lost_lease(source, &connected, &stream, &leases).await;
            }
            Reader::FanOut => {
                let source = KinesisFanOut::new(&stream.name, ConsumerName::new("tip"));
                lost_lease(source, &connected, &stream, &leases).await;
            }
        }
    }
}
