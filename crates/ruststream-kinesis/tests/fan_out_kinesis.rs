//! The enhanced fan-out subscription, `KinesisFanOut`: service-level behaviour on the framework's
//! harness in process, and against a local stack the consumer's registration and the
//! `SubscribeToShard` reading itself.
//!
//! In process the consumer is not modelled: it exists and needs no registration. Live checks are
//! gated behind `KINESIS_TEST_ENDPOINT`; start a stack with `just brokers-up`, then:
//! `KINESIS_TEST_ENDPOINT=http://127.0.0.1:4566 cargo test --all-features -- --test-threads=1`.

#![cfg(feature = "testing")]
// A test drives the app on its own task; the app's cold path carries no `Send`.
#![allow(clippy::future_not_send)]

use crate::Raw;
use ruststream::runtime::PublishExt;
use std::pin::pin;
use std::sync::Arc;
use std::time::Duration;

use aws_config::{BehaviorVersion, Region};
use futures::StreamExt;
use ruststream::testing::{InProcess, TestApp, TestError};
use ruststream::{
    Broker, ConnectedBroker, IncomingMessage, Settle, StartAt, Subscriber, SubscriptionSource,
};
use ruststream_kinesis::prelude::*;
use ruststream_kinesis::{
    ConnectedKinesisBroker, KinesisError, KinesisMessage, KinesisSubscriber, LeaseKey, LeaseStore,
    MemoryLeaseStore, SEQUENCE_HEADER,
};
use serde::{Deserialize, Serialize};

use crate::live;

/// The destination is left to the call, so one model seeds every stream in this file.
#[derive(Debug, Clone, PartialEq, Eq, Outgoing, Serialize, Deserialize)]
struct Order {
    id: u64,
}

#[subscriber(KinesisFanOut::new("orders", ConsumerName::new("billing")))]
async fn bill(_order: &Order) -> HandlerOutcome {
    HandlerOutcome::ack()
}

#[subscriber(
    KinesisFanOut::new("ledger", ConsumerName::new("audit")),
    start_at(KinesisPosition::horizon())
)]
async fn audit(_order: &Order) -> HandlerOutcome {
    HandlerOutcome::ack()
}

#[subscriber(KinesisFanOut::new("orders", ConsumerName::new("bill ing")))]
async fn misnamed(_order: &Order) -> HandlerOutcome {
    HandlerOutcome::ack()
}

#[subscriber(KinesisStream::new("orders"))]
async fn poll(_order: &Order) -> HandlerOutcome {
    HandlerOutcome::ack()
}

/// Skips the rest of the backlog on the marker record, through the delivery's seek handle.
#[subscriber(
    KinesisFanOut::new("jobs", ConsumerName::new("worker")),
    start_at(KinesisPosition::horizon())
)]
async fn work(order: &Order, Ctx(seeker): Ctx<SeekHandle>) -> HandlerOutcome {
    if order.id == 999 && seeker.seek(KinesisPosition::latest()).await.is_err() {
        return HandlerOutcome::retry();
    }
    HandlerOutcome::ack()
}

/// The broker of a service whose stream already holds `ids` when it starts.
async fn seeded(stream: &str, ids: impl IntoIterator<Item = u64>) -> KinesisBroker {
    let broker = KinesisBroker::new();
    let producer = broker
        .clone()
        .connect_in_process()
        .await
        .expect("the producer connects in process");
    let ingress = producer.publisher();
    for id in ids {
        ingress
            .message(&Order { id })
            .to(stream)
            .publish()
            .await
            .expect("the in-process publish succeeds");
    }
    broker
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_fan_out_subscription_reads_the_stream_in_process() {
    let app = RustStream::new(AppInfo::new("billing", "0.1.0"))
        .with_broker(KinesisBroker::new(), |b| b.include(bill));
    let tb = TestApp::start(app).await.expect("the harness starts");

    tb.broker::<KinesisBroker>()
        .message(&Order { id: 7 })
        .to("orders")
        .publish()
        .await
        .expect("the publish succeeds");

    tb.broker::<KinesisBroker>()
        .subscriber("orders")
        .assert_called_once()
        .with(&Order { id: 7 })
        .settled(HandlerOutcome::ack());
    tb.shutdown().await.expect("the harness shuts down");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_start_position_opens_a_fan_out_subscription_over_the_retained_log() {
    let broker = seeded("ledger", [1, 2]).await;
    let app = RustStream::new(AppInfo::new("audit", "0.1.0"))
        .with_broker(broker, |b| b.include(audit.envelope(Rsk)));
    let tb = TestApp::start(app).await.expect("the harness starts");
    tb.settle().await.expect("the replay settles");

    assert_eq!(
        tb.broker::<KinesisBroker>()
            .subscriber("ledger")
            .received::<Order>(),
        vec![Order { id: 1 }, Order { id: 2 }],
    );
    tb.shutdown().await.expect("the harness shuts down");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_handler_repositions_a_fan_out_subscription_through_the_seek_handle() {
    let broker = seeded("jobs", [1, 999, 2, 3]).await;
    let app =
        RustStream::new(AppInfo::new("jobs", "0.1.0")).with_broker(broker, |b| b.include(work));
    let tb = TestApp::start(app).await.expect("the harness starts");
    tb.settle().await.expect("the replay settles");
    tb.broker::<KinesisBroker>()
        .message(&Order { id: 4 })
        .to("jobs")
        .publish()
        .await
        .expect("the publish succeeds");

    assert_eq!(
        tb.broker::<KinesisBroker>()
            .subscriber("jobs")
            .received::<Order>(),
        vec![Order { id: 1 }, Order { id: 999 }, Order { id: 4 }],
        "the seek to the tip drops the backlog behind the marker",
    );
    tb.shutdown().await.expect("the harness shuts down");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_consumer_name_the_service_refuses_fails_the_mount_in_process() {
    let app = RustStream::new(AppInfo::new("billing", "0.1.0"))
        .with_broker(KinesisBroker::new(), |b| b.include(misnamed));

    let Err(err) = TestApp::start(app).await else {
        panic!("a consumer name with a space must not mount");
    };
    assert!(matches!(err, TestError::Subscribe(_)), "got {err}");
    assert!(err.to_string().contains("consumer name"), "got {err}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stream_read_by_both_forms_on_one_broker_fails_the_mount() {
    let app = RustStream::new(AppInfo::new("billing", "0.1.0"))
        .with_broker(KinesisBroker::new(), |b| b.include(poll).include(bill));

    let Err(err) = TestApp::start(app).await else {
        panic!("a second subscription to one stream must not mount");
    };
    assert!(
        err.to_string().contains("already reads stream 'orders'"),
        "got {err}"
    );
}

// ---- live: the consumer and the `SubscribeToShard` reader against a local stack ----

const RECV_TIMEOUT: Duration = Duration::from_secs(60);

/// A stream and a consumer no earlier run left behind.
fn unique(name: &str) -> String {
    format!("fo-{name}-{}", std::process::id())
}

async fn connect(endpoint: &str, leases: &Arc<MemoryLeaseStore>) -> ConnectedKinesisBroker {
    KinesisBroker::new()
        .endpoint(endpoint)
        .test_credentials()
        .region("us-east-1")
        .lease_store(Arc::clone(leases) as Arc<dyn LeaseStore>)
        .owner_id("instance-a")
        .connect()
        .await
        .expect("the broker connects")
}

async fn observer(endpoint: &str) -> aws_sdk_kinesis::Client {
    let config = aws_config::defaults(BehaviorVersion::latest())
        .endpoint_url(endpoint)
        .region(Region::new("us-east-1"))
        .test_credentials()
        .load()
        .await;
    aws_sdk_kinesis::Client::new(&config)
}

async fn consumers(client: &aws_sdk_kinesis::Client, stream: &str) -> Vec<(String, String)> {
    let arn = client
        .describe_stream_summary()
        .stream_name(stream)
        .send()
        .await
        .expect("the stream is described")
        .stream_description_summary()
        .expect("a summary")
        .stream_arn()
        .to_owned();
    client
        .list_stream_consumers()
        .stream_arn(arn)
        .send()
        .await
        .expect("the consumers are listed")
        .consumers()
        .iter()
        .map(|c| (c.consumer_name().to_owned(), c.consumer_arn().to_owned()))
        .collect()
}

async fn open(
    connected: &ConnectedKinesisBroker,
    stream: &str,
    consumer: &str,
    at: KinesisPosition,
) -> KinesisSubscriber {
    StartAt::new(
        KinesisFanOut::new(stream, ConsumerName::new(consumer)).create_if_missing(1),
        at,
    )
    .subscribe(connected)
    .await
    .expect("the fan-out subscription opens")
}

async fn publish(connected: &ConnectedKinesisBroker, stream: &str, payload: &str) {
    connected
        .publisher()
        .message(&Raw(payload.as_bytes().to_vec()))
        .to(stream)
        .publish()
        .await
        .expect("the publish succeeds");
}

async fn receive(subscriber: &mut KinesisSubscriber, expected: &str) -> KinesisMessage {
    let mut stream = pin!(subscriber.stream());
    let message = tokio::time::timeout(RECV_TIMEOUT, stream.next())
        .await
        .unwrap_or_else(|_| panic!("`{expected}` arrives"))
        .expect("the stream is open")
        .unwrap_or_else(|err| panic!("`{expected}` is delivered, not an error: {err}"));
    assert_eq!(String::from_utf8_lossy(message.payload()), expected);
    message
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_missing_consumer_is_registered_and_an_existing_one_reused_live() {
    let Some(endpoint) = live::url("KINESIS_TEST_ENDPOINT") else {
        return;
    };
    let streams = live::Streams::default();
    let stream = streams.own(unique("register"));
    let leases = Arc::new(MemoryLeaseStore::new());
    let client = observer(&endpoint).await;

    let connected = connect(&endpoint, &leases).await;
    let first = open(&connected, &stream, "billing", KinesisPosition::horizon()).await;
    let registered = consumers(&client, &stream).await;
    assert_eq!(registered.len(), 1, "{registered:?}");
    assert_eq!(registered[0].0, "billing");
    drop(first);
    connected.shutdown().await.expect("the broker shuts down");

    let again = connect(&endpoint, &Arc::new(MemoryLeaseStore::new())).await;
    let second = open(&again, &stream, "billing", KinesisPosition::horizon()).await;
    assert_eq!(
        consumers(&client, &stream).await,
        registered,
        "the consumer is reused, not registered again, and never deregistered"
    );
    drop(second);
    again.shutdown().await.expect("the broker shuts down");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_fan_out_subscription_delivers_checkpoints_and_resumes_live() {
    let Some(endpoint) = live::url("KINESIS_TEST_ENDPOINT") else {
        return;
    };
    let streams = live::Streams::default();
    let stream = streams.own(unique("resume"));
    let leases = Arc::new(MemoryLeaseStore::new());
    let connected = connect(&endpoint, &leases).await;
    let mut subscriber = open(&connected, &stream, "billing", KinesisPosition::horizon()).await;

    publish(&connected, &stream, "one").await;
    publish(&connected, &stream, "two").await;
    receive(&mut subscriber, "one")
        .await
        .ack()
        .await
        .expect("ack");
    let second = receive(&mut subscriber, "two").await;
    let checkpointed = second
        .headers()
        .get_str(SEQUENCE_HEADER)
        .expect("a delivery names its record")
        .to_owned();
    second.ack().await.expect("ack");
    let state = leases
        .read(&LeaseKey::new(stream.as_str(), "shardId-000000000000"))
        .await
        .expect("the store answers");
    assert_eq!(state.checkpoint.as_deref(), Some(checkpointed.as_str()));

    drop(subscriber);
    publish(&connected, &stream, "three").await;
    connected.shutdown().await.expect("the broker shuts down");

    // A restart on the same lease store, with no start position, resumes after the checkpoint.
    let restarted = connect(&endpoint, &leases).await;
    let mut resumed = KinesisFanOut::new(stream.as_str(), ConsumerName::new("billing"))
        .subscribe(&restarted)
        .await
        .expect("the fan-out subscription opens");
    receive(&mut resumed, "three")
        .await
        .ack()
        .await
        .expect("ack");
    drop(resumed);
    restarted.shutdown().await.expect("the broker shuts down");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_fan_out_subscription_opened_at_the_tip_reads_what_follows_live() {
    let Some(endpoint) = live::url("KINESIS_TEST_ENDPOINT") else {
        return;
    };
    let streams = live::Streams::default();
    let stream = streams.own(unique("tip"));
    let leases = Arc::new(MemoryLeaseStore::new());
    let connected = connect(&endpoint, &leases).await;
    // The stream exists with a record in it before the subscription opens at the tip.
    drop(open(&connected, &stream, "setup", KinesisPosition::horizon()).await);
    publish(&connected, &stream, "before").await;

    let fresh = connect(&endpoint, &Arc::new(MemoryLeaseStore::new())).await;
    let mut subscriber = open(&fresh, &stream, "tip", KinesisPosition::latest()).await;
    publish(&fresh, &stream, "after").await;
    receive(&mut subscriber, "after")
        .await
        .ack()
        .await
        .expect("ack");
    drop(subscriber);
    fresh.shutdown().await.expect("the broker shuts down");
    connected.shutdown().await.expect("the broker shuts down");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_second_subscription_to_the_stream_is_refused_live() {
    let Some(endpoint) = live::url("KINESIS_TEST_ENDPOINT") else {
        return;
    };
    let streams = live::Streams::default();
    let stream = streams.own(unique("twice"));
    let connected = connect(&endpoint, &Arc::new(MemoryLeaseStore::new())).await;
    let first = open(&connected, &stream, "billing", KinesisPosition::horizon()).await;
    let second = KinesisStream::new(stream.as_str())
        .subscribe(&connected)
        .await;
    assert!(
        matches!(second, Err(KinesisError::AlreadySubscribed { .. })),
        "{second:?}"
    );
    drop(first);
    connected.shutdown().await.expect("the broker shuts down");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_seek_resubscribes_the_shard_at_the_sought_position_live() {
    let Some(endpoint) = live::url("KINESIS_TEST_ENDPOINT") else {
        return;
    };
    let streams = live::Streams::default();
    let stream = streams.own(unique("seek"));
    let connected = connect(&endpoint, &Arc::new(MemoryLeaseStore::new())).await;
    let mut subscriber = open(&connected, &stream, "billing", KinesisPosition::horizon()).await;
    publish(&connected, &stream, "one").await;
    receive(&mut subscriber, "one")
        .await
        .ack()
        .await
        .expect("ack");

    let seeker = ruststream::Seekable::seeker(&subscriber);
    tokio::time::timeout(RECV_TIMEOUT, seeker.seek(KinesisPosition::horizon()))
        .await
        .expect("the seek lands within the service's five seconds")
        .expect("the seek lands");
    receive(&mut subscriber, "one")
        .await
        .ack()
        .await
        .expect("ack");
    drop(subscriber);
    connected.shutdown().await.expect("the broker shuts down");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_seek_after_shutdown_reports_not_connected_live() {
    let Some(endpoint) = live::url("KINESIS_TEST_ENDPOINT") else {
        return;
    };
    let streams = live::Streams::default();
    let stream = streams.own(unique("shutdown"));
    let connected = connect(&endpoint, &Arc::new(MemoryLeaseStore::new())).await;
    let subscriber = open(&connected, &stream, "billing", KinesisPosition::horizon()).await;
    let seeker = ruststream::Seekable::seeker(&subscriber);
    connected.shutdown().await.expect("the broker shuts down");
    assert!(matches!(
        seeker.seek(KinesisPosition::horizon()).await,
        Err(KinesisError::NotConnected)
    ));
}
