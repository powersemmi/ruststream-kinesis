//! The same rules against the stand, the records read raw with the service's own client.

use std::future::ready;
use std::process;

use aws_config::{BehaviorVersion, Region};
use aws_sdk_kinesis::Client;
use aws_sdk_kinesis::client::Waiters;
use aws_sdk_kinesis::primitives::Blob;
use aws_sdk_kinesis::types::ShardIteratorType;
use ruststream::{ConnectedBroker, PublishPolicy, Publisher};
use ruststream_kinesis::envelope::Rsk;
use ruststream_kinesis::{KinesisPosition, LeaseStore, MemoryLeaseStore};
use tokio::sync::mpsc;
use tokio::time::{Instant, sleep, timeout};

use super::*;
use crate::live;
use crate::own_envelope_kinesis::Tenant;

/// How long a record the test expects is waited for.
const BOUND: Duration = Duration::from_secs(30);

/// How long nothing has to arrive for the test to call it nothing.
const QUIET: Duration = Duration::from_secs(2);

/// The delay of the copy that still waits when its service stops.
const WAIT: Duration = Duration::from_secs(3);

const ORDER: &[u8] = br#"{"id":1}"#;

struct Stand {
    endpoint: String,
    client: Client,
    streams: live::Streams,
}

impl Stand {
    async fn open() -> Option<Self> {
        let endpoint = live::url("KINESIS_TEST_ENDPOINT")?;
        let config = aws_config::defaults(BehaviorVersion::latest())
            .endpoint_url(&endpoint)
            .region(Region::new("us-east-1"))
            .test_credentials()
            .load()
            .await;
        Some(Self {
            client: Client::new(&config),
            endpoint,
            streams: live::Streams::default(),
        })
    }

    /// A stream name of this run, deleted when the test ends.
    fn name(&self, name: &str) -> String {
        self.streams.own(format!("noop-{name}-{}", process::id()))
    }

    async fn create(&self, stream: &str) {
        self.client
            .create_stream()
            .stream_name(stream)
            .shard_count(1)
            .send()
            .await
            .expect("the stand creates the stream");
        self.client
            .wait_until_stream_exists()
            .stream_name(stream)
            .wait(BOUND)
            .await
            .expect("the stream becomes usable");
    }

    async fn put(&self, stream: &str, data: &[u8]) {
        self.client
            .put_record()
            .stream_name(stream)
            .partition_key("k")
            .data(Blob::new(data))
            .send()
            .await
            .expect("the stand takes the record");
    }

    /// The data of every record of the stream's only shard, once it holds `expected` of them.
    async fn records(&self, stream: &str, expected: usize) -> Vec<Vec<u8>> {
        let deadline = Instant::now() + BOUND;
        loop {
            let shards = self
                .client
                .list_shards()
                .stream_name(stream)
                .send()
                .await
                .expect("the stand lists the shards");
            let iterator = self
                .client
                .get_shard_iterator()
                .stream_name(stream)
                .shard_id(shards.shards()[0].shard_id())
                .shard_iterator_type(ShardIteratorType::TrimHorizon)
                .send()
                .await
                .expect("the stand answers an iterator");
            let records: Vec<Vec<u8>> = self
                .client
                .get_records()
                .set_shard_iterator(iterator.shard_iterator().map(str::to_owned))
                .send()
                .await
                .expect("the stand answers the records")
                .records()
                .iter()
                .map(|record| record.data().as_ref().to_vec())
                .collect();
            if records.len() >= expected {
                return records;
            }
            assert!(
                Instant::now() < deadline,
                "{stream} holds {} records, expected {expected}",
                records.len()
            );
            sleep(Duration::from_millis(100)).await;
        }
    }

    fn broker(&self) -> KinesisBroker {
        KinesisBroker::new()
            .endpoint(&self.endpoint)
            .test_credentials()
            .region("us-east-1")
    }
}

/// Reports each delivery and answers it with `first`, every later one with an ack.
struct Answer {
    deliveries: mpsc::UnboundedSender<u64>,
    first: Option<fn() -> HandlerOutcome>,
    calls: AtomicUsize,
}

impl Answer {
    fn new(first: Option<fn() -> HandlerOutcome>) -> (Self, mpsc::UnboundedReceiver<u64>) {
        let (deliveries, seen) = mpsc::unbounded_channel();
        let answer = Self {
            deliveries,
            first,
            calls: AtomicUsize::new(0),
        };
        (answer, seen)
    }
}

impl Handle<Order> for Answer {
    fn handle(
        &self,
        order: &Order,
        _outs: &(),
        _ctx: &mut Context<'_>,
    ) -> impl Future<Output = Result<(), HandlerOutcome>> {
        let _ = self.deliveries.send(order.id);
        let outcome = match self.first {
            Some(first) if self.calls.fetch_add(1, Ordering::SeqCst) == 0 => Err(first()),
            _ => Ok(()),
        };
        ready(outcome)
    }
}

/// Answers an order with the same order.
struct Forward;

impl Handle<Order, Order> for Forward {
    fn handle(
        &self,
        order: &Order,
        _outs: &(),
        _ctx: &mut Context<'_>,
    ) -> impl Future<Output = Result<Order, HandlerOutcome>> {
        ready(Ok(Order { id: order.id }))
    }
}

async fn delivered(seen: &mut mpsc::UnboundedReceiver<u64>) -> u64 {
    timeout(BOUND, seen.recv())
        .await
        .expect("a delivery arrives")
        .expect("the service runs")
}

async fn nothing_more(seen: &mut mpsc::UnboundedReceiver<u64>) {
    let more = timeout(QUIET, seen.recv()).await;
    assert!(more.is_err(), "one more delivery: {more:?}");
}

/// A copy that waits for its delay when the service stops is written as the subscription reads it,
/// and the service started again takes it.
macro_rules! copy_at_shutdown {
    ($test:ident, $name:literal, $source:expr) => {
        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        async fn $test() -> Result<(), Failure> {
            let Some(stand) = Stand::open().await else {
                return Ok(());
            };
            let stream = stand.name($name);
            stand.create(&stream).await;
            let leases: Arc<dyn LeaseStore> = Arc::new(MemoryLeaseStore::new());
            let source = $source;

            let (handler, mut seen) = Answer::new(Some(|| HandlerOutcome::retry_after(WAIT)));
            let broker = stand.broker().lease_store(Arc::clone(&leases));
            // The layer's header has nowhere to go in a record that is the payload alone.
            let running = RustStream::new(AppInfo::new("noop", "0.1.0"))
                .publish_layer(Stamp)
                .with_broker(broker, |b| {
                    b.include(subscriber(source(&stream), handler).build())
                })
                .start()
                .await?;
            stand.put(&stream, ORDER).await;
            assert_eq!(delivered(&mut seen).await, 1);
            running.shutdown().await?;
            assert_eq!(stand.records(&stream, 2).await, [ORDER, ORDER]);

            let (handler, mut seen) = Answer::new(None);
            let broker = stand.broker().lease_store(leases);
            let running = RustStream::new(AppInfo::new("noop", "0.1.0"))
                .with_broker(broker, |b| {
                    b.include(subscriber(source(&stream), handler).build())
                })
                .start()
                .await?;
            assert_eq!(delivered(&mut seen).await, 1);
            nothing_more(&mut seen).await;
            running.shutdown().await?;
            Ok(())
        }
    };
}

copy_at_shutdown!(
    a_copy_waiting_at_shutdown_is_bare_and_read_again,
    "late",
    |stream: &str| KinesisStream::new(stream).envelope(NoOp)
);
copy_at_shutdown!(
    a_fan_out_copy_waiting_at_shutdown_is_bare_and_read_again,
    "late-fan",
    |stream: &str| KinesisFanOut::new(stream, ConsumerName::new("c")).envelope(NoOp)
);

/// A copy of a stream read in a service's own envelope is written in it, with the subscription's
/// value, although the broker has another envelope.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_copy_in_a_services_own_envelope_is_read_again() -> Result<(), Failure> {
    let Some(stand) = Stand::open().await else {
        return Ok(());
    };
    let stream = stand.name("own");
    stand.create(&stream).await;

    let (handler, mut seen) = Answer::new(Some(|| HandlerOutcome::retry_after(DELAY)));
    let running = RustStream::new(AppInfo::new("noop", "0.1.0"))
        .with_broker(stand.broker(), |b| {
            b.include(
                subscriber(
                    KinesisStream::new(&stream).envelope(Tenant::new("b")),
                    handler,
                )
                .build()
                .start_at(KinesisPosition::horizon()),
            )
        })
        .start()
        .await?;
    stand.put(&stream, br#"TEN:b||{"id":1}"#).await;
    assert_eq!(delivered(&mut seen).await, 1);
    assert_eq!(delivered(&mut seen).await, 1);
    nothing_more(&mut seen).await;
    running.shutdown().await?;
    for record in stand.records(&stream, 2).await {
        assert!(record.starts_with(b"TEN:b|"), "{record:?}");
    }
    Ok(())
}

/// The first subscription answers into the stream of the second, which opens after it. A reply
/// without headers is the payload in either envelope, so the second reads it whenever it is sent.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_reply_without_headers_into_a_later_subscription_is_bare() -> Result<(), Failure> {
    let Some(stand) = Stand::open().await else {
        return Ok(());
    };
    let (input, output) = (stand.name("order-in"), stand.name("order-out"));
    stand.create(&input).await;
    stand.create(&output).await;
    // Waiting on the stream already, so the handler answers as soon as it may.
    stand.put(&input, ORDER).await;

    let (handler, mut seen) = Answer::new(None);
    let running = RustStream::new(AppInfo::new("noop", "0.1.0"))
        .with_broker(stand.broker(), |b| {
            b.include(
                subscriber(KinesisStream::new(&input), Forward)
                    .reply()
                    .to(output.clone())
                    .build()
                    .start_at(KinesisPosition::horizon()),
            )
            .include(
                subscriber(KinesisStream::new(&output).envelope(NoOp), handler)
                    .build()
                    .start_at(KinesisPosition::horizon()),
            )
        })
        .start()
        .await?;
    assert_eq!(delivered(&mut seen).await, 1);
    running.shutdown().await?;
    assert_eq!(stand.records(&output, 1).await, [ORDER]);
    Ok(())
}

/// What a dead letter of a subscription that reads the payload alone looks like on a stream nobody
/// here reads: the broker's own envelope.
macro_rules! dead_letter {
    ($test:ident, $name:literal, $envelope:expr, [$($chain:tt)*], $check:expr) => {
        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        async fn $test() -> Result<(), Failure> {
            let Some(stand) = Stand::open().await else {
                return Ok(());
            };
            let stream = stand.name($name);
            let dead = stand.name(concat!($name, "-dead"));
            stand.create(&stream).await;
            stand.create(&dead).await;
            let (handler, mut seen) = Answer::new(Some(HandlerOutcome::retry));
            let broker = stand.broker().envelope($envelope);
            let running = RustStream::new(AppInfo::new("noop", "0.1.0"))
                .publish_layer(Stamp)
                .with_broker(broker, |b| {
                    b.include(
                        subscriber(KinesisStream::new(&stream).envelope(NoOp), handler).build(),
                    )
                    $($chain)*
                    .dead_letter(dead.clone())
                })
                .start()
                .await?;
            stand.put(&stream, ORDER).await;
            assert_eq!(delivered(&mut seen).await, 1);
            let letters = stand.records(&dead, 1).await;
            assert_eq!(letters.len(), 1);
            let check: fn(&[u8]) = $check;
            check(&letters[0]);
            nothing_more(&mut seen).await;
            running.shutdown().await?;
            assert_eq!(stand.records(&stream, 1).await, [ORDER]);
            Ok(())
        }
    };
}

/// In `Rsk`, with the header the app's layer put on it, and the order behind the header block.
fn framed(letter: &[u8]) {
    assert!(letter.starts_with(b"RSK2"), "{letter:?}");
    assert!(letter.ends_with(ORDER), "{letter:?}");
    assert!(letter.windows(5).any(|at| at == b"stamp"), "{letter:?}");
}

/// The payload alone.
fn bare(letter: &[u8]) {
    assert_eq!(letter, ORDER);
}

dead_letter!(
    a_lone_dead_letter_of_an_rsk_broker_is_in_rsk,
    "letter-rsk",
    Rsk,
    [],
    framed
);
dead_letter!(
    a_lone_dead_letter_of_a_noop_broker_is_the_payload,
    "letter-noop",
    NoOp,
    [],
    bare
);
dead_letter!(
    one_attempt_with_a_dead_letter_sends_the_payload,
    "letter-one",
    NoOp,
    [.max_attempts(nonzero!(1u32))],
    bare
);

/// One attempt and no dead letter drops the delivery: no copy is written and it is not handed out
/// again.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn one_attempt_drops_on_the_stand() -> Result<(), Failure> {
    let Some(stand) = Stand::open().await else {
        return Ok(());
    };
    let stream = stand.name("one");
    stand.create(&stream).await;
    let (handler, mut seen) = Answer::new(Some(HandlerOutcome::retry));
    let running = RustStream::new(AppInfo::new("noop", "0.1.0"))
        .with_broker(stand.broker().envelope(NoOp), |b| {
            b.include(subscriber(KinesisStream::new(&stream), handler).build())
                .max_attempts(nonzero!(1u32))
        })
        .start()
        .await?;
    stand.put(&stream, ORDER).await;
    assert_eq!(delivered(&mut seen).await, 1);
    nothing_more(&mut seen).await;
    running.shutdown().await?;
    assert_eq!(stand.records(&stream, 1).await, [ORDER]);
    Ok(())
}

/// A subscription that did not open leaves the default publisher as it was.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_failed_open_leaves_no_envelope_behind() -> Result<(), Failure> {
    let Some(stand) = Stand::open().await else {
        return Ok(());
    };
    let stream = stand.name("missing");
    let connected = stand.broker().connect().await?;
    let publisher = KinesisPublish::default().pair(&connected).await?;

    let failed = connected
        .subscribe_stream(KinesisStream::new(&stream).envelope(NoOp))
        .await;
    assert!(failed.is_err(), "the stream does not exist");
    assert!(publisher.carries_headers(&stream));

    stand.create(&stream).await;
    let subscriber = connected
        .subscribe_stream(KinesisStream::new(&stream).envelope(NoOp))
        .await?;
    assert!(!publisher.carries_headers(&stream));
    drop(subscriber);
    connected.shutdown().await?;
    Ok(())
}
