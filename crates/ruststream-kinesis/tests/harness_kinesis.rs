//! Service-level tests on the framework's `TestApp` harness: real handlers, real dispatch, real
//! delivery contexts, the production `KinesisBroker` connected in process.
//!
//! Every handler here is written exactly as a service would write it - the crate's own
//! descriptor in `#[subscriber(..)]`, the delivery context read by key - and every app is built on
//! the broker a service builds on. The in-process transport keeps a retained log per stream, so
//! repositioning is a real re-read rather than a handle that accepts every seek. The last test
//! runs one body both in process and against a local stack.

#![cfg(feature = "testing")]
// A test drives the app on its own task; the app's cold path carries no `Send`.
#![allow(clippy::future_not_send)]

use std::convert::Infallible;
use std::future::{Future, ready};
use std::sync::Arc;
use std::sync::atomic::{AtomicIsize, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use ruststream::codec::CborCodec;
use ruststream::runtime::{
    ContextKind, ForReply, Outgoing, PublishContext, PublishTransform, RETRY_COUNT_HEADER, Reads,
};
use ruststream::testing::{InProcess, TestApp, TestError};
use ruststream_kinesis::prelude::*;
use ruststream_kinesis::{PARTITION_KEY_HEADER, SEQUENCE_HEADER, SHARD_HEADER};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use tokio::sync::Barrier;
use tokio::time::timeout;

use crate::live;

/// The id a producer uses to ask a consumer to abandon the rest of the retained backlog.
const MARKER: u64 = 999;

/// How long a settle may take before the test calls it a hang rather than slow progress. Long
/// enough that a loaded machine never reaches it, short enough to fail inside a CI job.
const QUIESCENCE_BUDGET: Duration = Duration::from_secs(10);

/// The delay the deferring handler below asks for. Long enough that no elapsed wall-clock time
/// could account for the copy coming back; the test runs on paused time anyway.
const RETRY_DELAY: Duration = Duration::from_secs(30);

/// The destination is left to the call, so one model seeds every stream in this file. The
/// manual path documents its registrations by default, so the model carries a schema.
#[derive(Debug, Clone, PartialEq, Eq, Outgoing, Serialize, Deserialize, JsonSchema)]
struct Job {
    id: u64,
}

/// A receipt only ever goes to the receipts stream, so the type is where that stream is named.
#[derive(Debug, Clone, PartialEq, Eq, Outgoing, Serialize, Deserialize)]
#[outgoing(name = "receipts")]
struct Receipt {
    order: u64,
}

// --8<-- [start:seek_handler]
/// Skips the rest of the backlog when the producer marks it: the seeker is a field of this
/// delivery's context, bound by the `SeekHandle` key.
#[subscriber(KinesisStream::new("jobs"))]
async fn work(job: &Job, Ctx(seeker): Ctx<SeekHandle>) -> HandlerOutcome {
    if job.id == MARKER && seeker.seek(KinesisPosition::latest()).await.is_err() {
        return HandlerOutcome::retry();
    }
    HandlerOutcome::ack()
}
// --8<-- [end:seek_handler]

/// The position key and the delivery headers must name the same record. That is the contract a
/// batch body leans on, because a batch has no position of its own and reads it off the elements
/// instead; a handler can check it and settle by the answer.
#[subscriber(KinesisStream::new("audit"))]
async fn audit(
    _entry: &Job,
    ctx: &mut Context<'_, KinesisContext>,
    Ctx(at): Ctx<Position>,
) -> HandlerOutcome {
    let agrees = matches!(
        &at,
        KinesisPosition::Sequence { shard, sequence }
            if Some(shard.as_str()) == ctx.headers().get_str(SHARD_HEADER)
                && Some(sequence.as_str()) == ctx.headers().get_str(SEQUENCE_HEADER)
    );
    if agrees {
        HandlerOutcome::ack()
    } else {
        HandlerOutcome::drop()
    }
}

/// A batch repositions the whole subscription once it is settled. The handle rides the batch
/// context, which carries no position - a batch spans many records.
#[subscriber(KinesisStream::new("batches"))]
async fn batches(batch: &[Job], ctx: &mut Context<'_, KinesisBatchContext>) -> HandlerOutcome {
    if batch.iter().any(|job| job.id == MARKER)
        && ctx
            .context(SeekHandle)
            .seek(KinesisPosition::latest())
            .await
            .is_err()
    {
        return HandlerOutcome::retry();
    }
    HandlerOutcome::ack()
}

/// Replies with the file's nameless model, so the stream is the attribute's to name. The reply
/// publisher is paired from a policy, so a service never holds it and the mount site is the only
/// place its partition key can be named.
#[subscriber(KinesisStream::new("orders"), reply("receipts"))]
async fn confirm(order: &Job) -> Job {
    Job { id: order.id }
}

/// Replies with a type that names its own stream, so the attribute carries the bare clause.
#[subscriber(KinesisStream::new("orders"), reply)]
async fn issue(order: &Job) -> Receipt {
    Receipt { order: order.id }
}

/// Posts each ledger entry as it arrives.
#[subscriber(KinesisStream::new("ledger"))]
async fn post(_entry: &Job) -> HandlerOutcome {
    HandlerOutcome::ack()
}

/// Reconciles the same ledger in batches: a second reading of a stream the service already reads.
#[subscriber(KinesisStream::new("ledger"))]
async fn reconcile(_entries: &[Job]) -> HandlerOutcome {
    HandlerOutcome::ack()
}

/// The descriptor a service ships carries the settings that price a real read, and it mounts
/// here carrying them.
#[subscriber(
    KinesisStream::new("priced")
        .poll_interval(Duration::from_millis(250))
        .create_if_missing(2)
)]
async fn priced(_job: &Job) -> HandlerOutcome {
    HandlerOutcome::ack()
}

/// The same two settings, named at the mount site through the crate's settings chain instead.
#[subscriber(KinesisStream::new("chained"))]
async fn chained(_job: &Job) -> HandlerOutcome {
    HandlerOutcome::ack()
}

/// Named no start position, so it opens where a shard without a checkpoint opens: at the tip.
#[subscriber(KinesisStream::new("tip"))]
async fn from_the_tip(_job: &Job) -> HandlerOutcome {
    HandlerOutcome::ack()
}

/// Opened at a wall-clock instant instead of an end of the log.
#[subscriber(KinesisStream::new("since"))]
async fn since(_job: &Job) -> HandlerOutcome {
    HandlerOutcome::ack()
}

/// A descriptor that names no stream. Nothing can subscribe to it, in process or against the
/// service.
#[subscriber(KinesisStream::new(""))]
async fn unnamed(_job: &Job) -> HandlerOutcome {
    HandlerOutcome::ack()
}

/// Defers its first delivery and acks the copy that comes back, which is what makes the deferred
/// retry observable: Kinesis has no server-held redelivery timer, so the framework publishes the
/// copy itself.
#[subscriber(KinesisStream::new("deferred"))]
async fn deferring(_job: &Job, ctx: &mut Context<'_, KinesisContext>) -> HandlerOutcome {
    let attempt = ctx
        .headers()
        .get_str(RETRY_COUNT_HEADER)
        .and_then(|count| count.parse::<u64>().ok())
        .unwrap_or(0);
    if attempt == 0 {
        HandlerOutcome::retry_after(RETRY_DELAY)
    } else {
        HandlerOutcome::ack()
    }
}

/// A handler that never makes progress: every delivery asks for the same pause. Left alone the
/// copies circulate forever, which is what the cap declared at the mount site ends.
#[subscriber(KinesisStream::new("capped"))]
async fn stubborn(_job: &Job) -> HandlerOutcome {
    HandlerOutcome::retry_after(RETRY_DELAY)
}

/// The same refusal without a pause. Kinesis counts no redeliveries of its own, so under a
/// declaration the framework republishes the record at once instead of wedging the shard: that
/// copy is what carries the count forward.
#[subscriber(KinesisStream::new("insistent"))]
async fn insistent(_job: &Job) -> HandlerOutcome {
    HandlerOutcome::retry()
}

// --8<-- [start:keyed_handler]
/// The key these records share, and the key their consumer expects to be delivered under.
const TENANT: &str = "tenant-acme";

/// The slot the keyed publishes leave through. The marker names the publish, so a test can ask
/// what settings the call carried.
#[derive(OutSlot)]
#[publishes(Job)]
struct Journal;

/// Names the partition key of the one record it sends. The key belongs to that record rather
/// than to the publisher, so it is a step on the publish; the bound on the options type is what
/// puts the step within reach, and it says in the signature that this body is written for
/// Kinesis.
#[subscriber(KinesisStream::new("keyed.in"))]
async fn keyed(
    job: &Job,
    Out(journal): Out<impl Publisher<Options = KinesisPublishOptions>, Journal>,
) -> HandlerOutcome {
    if journal
        .message(job)
        .to("keyed.out")
        .partition_key(TENANT)
        .publish()
        .await
        .is_err()
    {
        return HandlerOutcome::retry();
    }
    HandlerOutcome::ack()
}
// --8<-- [end:keyed_handler]

/// The portable spelling: the key written as the header every broker of this framework reads,
/// with no step on the call.
#[subscriber(KinesisStream::new("hand.in"))]
async fn by_hand(
    job: &Job,
    Out(journal): Out<impl Publisher<Options = KinesisPublishOptions>, Journal>,
) -> HandlerOutcome {
    let mut headers = HeaderMap::new();
    headers.insert(PARTITION_KEY_HEADER, TENANT);
    if journal
        .message(job)
        .to("keyed.out")
        .with_headers(headers)
        .publish()
        .await
        .is_err()
    {
        return HandlerOutcome::retry();
    }
    HandlerOutcome::ack()
}

/// Names no key at all, so the record takes whatever the rest of the ladder decides.
#[subscriber(KinesisStream::new("plain.in"))]
async fn plain(
    job: &Job,
    Out(journal): Out<impl Publisher<Options = KinesisPublishOptions>, Journal>,
) -> HandlerOutcome {
    if journal
        .message(job)
        .to("plain.out")
        .publish()
        .await
        .is_err()
    {
        return HandlerOutcome::retry();
    }
    HandlerOutcome::ack()
}

/// Settles by the key it was delivered under, so an acknowledgement here is the consumer
/// reporting the key the producer named. This is what a partition key is for: the framework's
/// own dispatch reads it the same way to keep a key's records in one lane.
#[subscriber(KinesisStream::new("keyed.out"))]
async fn keyed_reader(_job: &Job, ctx: &mut Context<'_, KinesisContext>) -> HandlerOutcome {
    if ctx.headers().get_str(PARTITION_KEY_HEADER) == Some(TENANT) {
        HandlerOutcome::ack()
    } else {
        HandlerOutcome::drop()
    }
}

/// The manual path's body: the same handler a service without the `macros` feature writes.
/// Nothing here awaits, so it is spelled as the plain `fn` the trait declares rather than an
/// `async fn` the compiler would have to build a state machine for.
struct Ledger;

impl Handle<Job> for Ledger {
    fn handle(
        &self,
        _entry: &Job,
        _outs: &(),
        _ctx: &mut Context<'_>,
    ) -> impl Future<Output = Result<(), HandlerOutcome>> + Send {
        ready(Ok(()))
    }
}

/// What the two rewinding deliveries share: a budget, so only the first pair rewinds and the
/// replay it asks for does not rewind again, and a rendezvous that holds both of them in flight
/// until both have sought.
#[derive(Debug, Clone)]
struct Rewind {
    budget: Arc<AtomicIsize>,
    both_sought: Arc<Barrier>,
}

/// The application state of the worker-pool mount below.
#[derive(Debug, Clone, FromRef)]
struct Lanes {
    rewind: Rewind,
}

/// Rewinds to the horizon on each of its first two deliveries and waits there for the other one.
///
/// A pool polls its subscription again only when a worker frees a slot, so holding both
/// deliveries here until both have sought is what stacks the second reposition on top of a first
/// one the subscription never applied.
#[subscriber(KinesisStream::new("lanes"))]
async fn lanes(
    _job: &Job,
    Ctx(seeker): Ctx<SeekHandle>,
    State(rewind): State<Rewind>,
) -> HandlerOutcome {
    let rewinds = rewind.budget.fetch_sub(1, Ordering::SeqCst) > 0;
    if !rewinds {
        return HandlerOutcome::ack();
    }
    if seeker.seek(KinesisPosition::horizon()).await.is_err() {
        return HandlerOutcome::retry();
    }
    rewind.both_sought.wait().await;
    HandlerOutcome::ack()
}

/// The broker of a service whose stream already holds `ids` when it starts: another producer
/// wrote them first.
///
/// A clone of a broker shares its connection, so the producer's in-process connection is the one
/// the harness connects the app through, and the app reads the stream the producer wrote.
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
            .message(&Job { id })
            .to(stream)
            .publish()
            .await
            .expect("the in-process publish succeeds");
    }
    broker
}

// --8<-- [start:seek_test]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_handler_repositions_its_own_subscription_through_the_seek_handle() {
    // Published before the service exists, so the whole run is retained and the subscription's
    // start position is what decides whether it sees any of it.
    let broker = seeded("jobs", [1, MARKER, 2, 3]).await;

    let app = RustStream::new(AppInfo::new("jobs", "0.1.0")).with_broker(broker, |b| {
        b.include(work.start_at(KinesisPosition::horizon()))
    });
    let tb = TestApp::start(app).await.expect("the harness starts");
    tb.settle().await.expect("the replay settles");

    // Published after the seek, so it is ahead of the tip the marker jumped to.
    tb.broker::<KinesisBroker>()
        .message(&Job { id: 4 })
        .to("jobs")
        .publish()
        .await
        .expect("the publish succeeds");

    let handler = tb.broker::<KinesisBroker>();
    assert_eq!(
        handler.subscriber("jobs").received::<Job>(),
        vec![Job { id: 1 }, Job { id: MARKER }, Job { id: 4 }],
        "the seek to the tip must drop the backlog queued behind the marker",
    );
    handler
        .subscriber("jobs")
        .assert_called(3)
        .settled(HandlerOutcome::ack());

    tb.shutdown().await.expect("the harness shuts down");
}
// --8<-- [end:seek_test]

/// The partition key decides the shard, and a reply that needs per-key ordering needs one. The
/// mount site names it on the policy, and the record has to come out carrying it.
///
/// The policy is the crate's own - the type a production routes file names - so this mount is
/// the mount the service ships, character for character.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_mount_site_names_the_partition_key_of_a_reply() {
    let app =
        RustStream::new(AppInfo::new("orders", "0.1.0")).with_broker(KinesisBroker::new(), |b| {
            b.include(confirm)
                .out_reply(Publish::default())
                .partition_key("tenant-acme")
        });
    let tb = TestApp::start(app).await.expect("the harness starts");

    let broker = tb.broker::<KinesisBroker>();
    broker
        .message(&Job { id: 1 })
        .to("orders")
        .publish()
        .await
        .expect("the publish succeeds");

    broker
        .published::<Job>("receipts")
        .assert_called_once()
        .with_header(PARTITION_KEY_HEADER, "tenant-acme");

    tb.shutdown().await.expect("the harness shuts down");
}

/// A reply type that names its own stream lands on that stream, and the mount still decides how it
/// gets there: the policy the chain named is what the runtime pairs the reply publisher from, so
/// the record carries the partition key that policy was given.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_reply_type_lands_on_the_stream_it_declares() {
    let app =
        RustStream::new(AppInfo::new("orders", "0.1.0")).with_broker(KinesisBroker::new(), |b| {
            b.include(issue)
                .out_reply(Publish::default())
                .partition_key("tenant-acme")
        });
    let tb = TestApp::start(app).await.expect("the harness starts");

    let broker = tb.broker::<KinesisBroker>();
    broker
        .message(&Job { id: 1 })
        .to("orders")
        .publish()
        .await
        .expect("the publish succeeds");

    broker.subscriber("orders").assert_called_once();
    broker
        .published::<Receipt>("receipts")
        .assert_called_once()
        .with(&Receipt { order: 1 })
        .with_header(PARTITION_KEY_HEADER, "tenant-acme");

    tb.shutdown().await.expect("the harness shuts down");
}

/// A reply type that names no stream takes the one the mount site names, which is the only place
/// the stream is written on this path.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_reply_type_without_a_stream_takes_the_mount_site_name() {
    let app = RustStream::new(AppInfo::new("orders", "0.1.0"))
        .with_broker(KinesisBroker::new(), |b| {
            b.include(confirm).out_reply(Publish::default())
        });
    let tb = TestApp::start(app).await.expect("the harness starts");

    let broker = tb.broker::<KinesisBroker>();
    broker
        .message(&Job { id: 7 })
        .to("orders")
        .publish()
        .await
        .expect("the publish succeeds");

    broker.subscriber("orders").assert_called_once();
    broker
        .published::<Job>("receipts")
        .assert_called_once()
        .with(&Job { id: 7 });

    tb.shutdown().await.expect("the harness shuts down");
}

/// A mount that names no publisher replies through the broker's default policy, which is the
/// crate's own: the reply still comes out on the stream the handler named, carrying the spread key
/// a policy without one gives every record.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_reply_without_a_named_publisher_goes_through_the_default_policy() {
    let app = RustStream::new(AppInfo::new("orders", "0.1.0"))
        .with_broker(KinesisBroker::new(), |b| b.include(confirm));
    let tb = TestApp::start(app).await.expect("the harness starts");

    let broker = tb.broker::<KinesisBroker>();
    broker
        .message(&Job { id: 8 })
        .to("orders")
        .publish()
        .await
        .expect("the publish succeeds");

    broker
        .published::<Job>("receipts")
        .assert_called_once()
        .with(&Job { id: 8 });

    tb.shutdown().await.expect("the harness shuts down");
}

/// The descriptor is the crate's one way to name a stream, so it has to reach the manual path
/// too: a service without the `macros` feature hands it to the `subscriber(..)` constructor and
/// gets the same subscription the attribute would have mounted.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_descriptor_names_a_stream_on_the_manual_path() {
    let app = RustStream::new(AppInfo::new("ledger", "0.1.0"))
        .with_broker(KinesisBroker::new(), |b| {
            b.include(subscriber(KinesisStream::new("ledger"), Ledger).build())
        });
    let tb = TestApp::start(app).await.expect("the harness starts");

    let broker = tb.broker::<KinesisBroker>();
    broker
        .message(&Job { id: 1 })
        .to("ledger")
        .publish()
        .await
        .expect("the publish succeeds");

    broker
        .subscriber("ledger")
        .assert_called_once()
        .settled(HandlerOutcome::ack());

    tb.shutdown().await.expect("the harness shuts down");
}

/// The settings on the descriptor are the service's, and a test must not have to strip them out
/// to mount it: in process there is no read to price and every stream a service names is there,
/// so they change nothing and the records are delivered all the same. Both spellings mount - the
/// attribute carrying the settings on the descriptor, and the chain naming them at the mount site.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_descriptor_carrying_its_own_settings_mounts_in_process() {
    let app =
        RustStream::new(AppInfo::new("settings", "0.1.0")).with_broker(KinesisBroker::new(), |b| {
            b.include(priced)
                // The framework's own step comes first and this crate's chain after it, which is the
                // order a mount site writes them in.
                .include(
                    chained
                        .workers(nonzero!(2))
                        .poll_interval(Duration::from_millis(250))
                        .create_if_missing(2),
                )
        });
    let tb = TestApp::start(app).await.expect("the harness starts");

    let broker = tb.broker::<KinesisBroker>();
    for stream in ["priced", "chained"] {
        broker
            .message(&Job { id: 1 })
            .to(stream)
            .publish()
            .await
            .expect("the publish succeeds");
        broker
            .subscriber(stream)
            .assert_called_once()
            .with(&Job { id: 1 })
            .settled(HandlerOutcome::ack());
    }

    tb.shutdown().await.expect("the harness shuts down");
}

/// A mount that names no position opens at the tip, which is where a shard without a checkpoint
/// opens: the backlog a producer left behind stays unread, and only what arrives afterwards
/// reaches the handler. Checkpoint resume itself is a server property and is covered live; what
/// a handler can observe here is the start the descriptor defaults to.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_mount_without_a_start_position_opens_at_the_tip() {
    let broker = seeded("tip", [1, 2]).await;

    let app = RustStream::new(AppInfo::new("tip", "0.1.0"))
        .with_broker(broker, |b| b.include(from_the_tip));
    let tb = TestApp::start(app).await.expect("the harness starts");
    tb.settle().await.expect("there is nothing to replay");

    tb.broker::<KinesisBroker>()
        .message(&Job { id: 3 })
        .to("tip")
        .publish()
        .await
        .expect("the publish succeeds");

    assert_eq!(
        tb.broker::<KinesisBroker>()
            .subscriber("tip")
            .received::<Job>(),
        vec![Job { id: 3 }],
        "a subscription that named no position must not replay the retained backlog",
    );

    tb.shutdown().await.expect("the harness shuts down");
}

/// The third stream-wide position: a timestamp opens the subscription at the first record from
/// that instant, and the epoch is before every record the log retains.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_timestamp_position_opens_the_subscription_over_the_retained_log() {
    let broker = seeded("since", [1, 2]).await;

    let app = RustStream::new(AppInfo::new("since", "0.1.0")).with_broker(broker, |b| {
        b.include(since.start_at(KinesisPosition::timestamp(0)))
    });
    let tb = TestApp::start(app).await.expect("the harness starts");
    tb.settle().await.expect("the replay settles");

    assert_eq!(
        tb.broker::<KinesisBroker>()
            .subscriber("since")
            .received::<Job>(),
        vec![Job { id: 1 }, Job { id: 2 }],
        "the epoch precedes every retained record, so the whole log replays",
    );

    tb.shutdown().await.expect("the harness shuts down");
}

/// A descriptor the service would reject is rejected in process too, at the same point: the mount
/// fails when the subscription opens, rather than mounting something that can never deliver.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_invalid_descriptor_fails_the_mount_in_process() {
    let app = RustStream::new(AppInfo::new("unnamed", "0.1.0"))
        .with_broker(KinesisBroker::new(), |b| b.include(unnamed));

    let Err(err) = TestApp::start(app).await else {
        panic!("a descriptor that names no stream must not mount");
    };
    assert!(matches!(err, TestError::Subscribe(_)), "got {err}");
}

/// One broker reads a stream once. Its shards are leased and checkpointed per stream under the
/// broker's one owner id, so a second subscription to the stream would share those leases with the
/// first and lose records against the service. The mount fails in process as it fails there, a
/// batch subscription counting like a single one, and the error says how to read the stream twice.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_second_subscription_to_one_stream_fails_the_mount() {
    let app = RustStream::new(AppInfo::new("ledger", "0.1.0"))
        .with_broker(KinesisBroker::new(), |b| {
            b.include(post).include(reconcile.batch(nonzero!(10)))
        });

    let Err(err) = TestApp::start(app).await else {
        panic!("a second subscription to one stream must not mount");
    };
    assert!(matches!(err, TestError::Subscribe(_)), "got {err}");
    let message = err.to_string();
    assert!(
        message.contains("'ledger'") && message.contains("second `KinesisBroker`"),
        "the error names the stream and the way to read it twice: {message}",
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_position_key_names_the_record_the_delivery_headers_name() {
    let app = RustStream::new(AppInfo::new("audit", "0.1.0"))
        .with_broker(KinesisBroker::new(), |b| b.include(audit));
    let tb = TestApp::start(app).await.expect("the harness starts");

    let broker = tb.broker::<KinesisBroker>();
    for id in [1, 2, 3] {
        broker
            .message(&Job { id })
            .to("audit")
            .publish()
            .await
            .expect("the publish succeeds");
    }

    // The handler drops a record whose position disagrees with its headers, so an ack on all
    // three is the assertion.
    broker
        .subscriber("audit")
        .assert_called(3)
        .settled(HandlerOutcome::ack());

    tb.shutdown().await.expect("the harness shuts down");
}

/// The first record's handler seeks with far more behind it than the live subscription's channel
/// holds. The service's reader serves that seek while it waits for room; in process the
/// subscription applies a seek in its own poll and has no reader to wait for, and both move the
/// same way: nothing read before the seek reaches the handler.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_seek_over_a_long_backlog_drops_what_was_queued() {
    let broker = seeded("jobs", std::iter::once(MARKER).chain(1..300)).await;
    let app = RustStream::new(AppInfo::new("jobs", "0.1.0")).with_broker(broker, |b| {
        b.include(work.start_at(KinesisPosition::horizon()))
    });
    let tb = TestApp::start(app).await.expect("the harness starts");
    tb.settle().await.expect("the replay settles");

    let jobs = tb.broker::<KinesisBroker>();
    jobs.message(&Job { id: 300 })
        .to("jobs")
        .publish()
        .await
        .expect("the publish succeeds");

    assert_eq!(
        jobs.subscriber("jobs").received::<Job>(),
        vec![Job { id: MARKER }, Job { id: 300 }],
    );

    tb.shutdown().await.expect("the harness shuts down");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_batch_repositions_the_subscription_through_the_batch_context() {
    let broker = seeded("batches", [1, 2, MARKER, 3, 4]).await;

    let app = RustStream::new(AppInfo::new("batches", "0.1.0")).with_broker(broker, |b| {
        // The batch size is the one parameter the framework carries down to the broker; against
        // the service it becomes the `GetRecords` limit, and in process the retained log is
        // grouped by it.
        b.include(
            batches
                .start_at(KinesisPosition::horizon())
                .batch(nonzero!(3)),
        )
    });
    let tb = TestApp::start(app).await.expect("the harness starts");
    tb.settle().await.expect("the replay settles");

    tb.broker::<KinesisBroker>()
        .message(&Job { id: 5 })
        .to("batches")
        .publish()
        .await
        .expect("the publish succeeds");

    let handler = tb.broker::<KinesisBroker>();
    assert_eq!(
        handler.subscriber("batches").received::<Job>(),
        vec![
            Job { id: 1 },
            Job { id: 2 },
            Job { id: MARKER },
            Job { id: 5 },
        ],
        "the batch's seek must drop the records queued behind it",
    );
    // Two batches: the backlog batch that carried the marker, and the one record published after
    // the subscription followed the tip.
    handler
        .subscriber("batches")
        .assert_called(2)
        .settled(HandlerOutcome::ack());

    tb.shutdown().await.expect("the harness shuts down");
}

/// A pool runs several of one subscription's deliveries at once, so two handlers can seek before
/// the subscription polls again and the second reposition replaces a first one it never applied.
/// The replaced reposition must not leave its replay counted in flight: nothing would ever settle
/// those deliveries, and the harness would wait for a quiescence that cannot arrive.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_reposition_replaced_before_it_is_applied_leaves_nothing_in_flight() {
    let broker = seeded("lanes", [1, 2, 3, 4, 5, 6]).await;

    let app = RustStream::new(AppInfo::new("lanes", "0.1.0"))
        .on_startup(async move |()| {
            Ok::<_, Infallible>(Lanes {
                rewind: Rewind {
                    budget: Arc::new(AtomicIsize::new(2)),
                    both_sought: Arc::new(Barrier::new(2)),
                },
            })
        })
        .with_broker(broker, |b| {
            b.include(
                lanes
                    .start_at(KinesisPosition::horizon())
                    .workers(nonzero!(2)),
            )
        });
    let tb = TestApp::start(app).await.expect("the harness starts");

    // Bounded on purpose: a discarded reposition leaves its replay counted in flight forever, and
    // an unbounded wait would report that as a CI job that timed out with nothing to read.
    timeout(QUIESCENCE_BUDGET, tb.settle())
        .await
        .expect("the reaction reaches quiescence")
        .expect("the replay settles");

    // The rewinding pair, then the whole retained log once the surviving reposition is applied.
    tb.broker::<KinesisBroker>()
        .subscriber("lanes")
        .assert_called(8)
        .settled(HandlerOutcome::ack());

    tb.shutdown().await.expect("the harness shuts down");
}

/// Kinesis holds no redelivery timer of its own, so a handler that asks for a delay is served by
/// the framework: it publishes the record again once the delay is over. The descriptor answers
/// where that copy goes, and a stream is both the subscription and the publish destination, so it
/// goes back to the stream the handler reads.
///
/// The mount names no publisher, which is the point: a stream addresses its own copies, so the
/// registration gets the broker's default publisher without asking, and `out_retry(policy)` is
/// only there to replace it.
#[tokio::test(start_paused = true)]
async fn a_deferred_retry_comes_back_through_the_address_the_descriptor_reports() {
    let app = RustStream::new(AppInfo::new("deferred", "0.1.0"))
        .with_broker(KinesisBroker::new(), |b| b.include(deferring));
    let tb = TestApp::start(app).await.expect("the harness starts");

    tb.broker::<KinesisBroker>()
        .message(&Job { id: 1 })
        .to("deferred")
        .publish()
        .await
        .expect("the publish succeeds");
    tb.broker::<KinesisBroker>()
        .subscriber("deferred")
        .assert_called_once()
        .settled(HandlerOutcome::retry_after(RETRY_DELAY));

    // The delay is real: nothing comes back before it is over.
    tb.advance(RETRY_DELAY.saturating_sub(Duration::from_millis(1)))
        .await
        .expect("the reaction settles");
    tb.broker::<KinesisBroker>()
        .subscriber("deferred")
        .assert_called_once();

    tb.advance(Duration::from_millis(1))
        .await
        .expect("the reaction settles");
    assert_eq!(
        tb.broker::<KinesisBroker>()
            .subscriber("deferred")
            .received::<Job>(),
        vec![Job { id: 1 }, Job { id: 1 }],
        "the deferred copy must reach the subscription that deferred it",
    );

    tb.shutdown().await.expect("the harness shuts down");
}

/// The cap and the destination are declared at the mount site, the same two steps on every
/// broker. Kinesis applies neither itself - it has no delivery counter and no dead-letter
/// mechanism - so the framework counts the copies it publishes and carries the spent record away
/// under the header count.
#[tokio::test(start_paused = true)]
async fn a_capped_registration_carries_a_spent_record_to_the_dead_letter_stream() {
    let app =
        RustStream::new(AppInfo::new("capped", "0.1.0")).with_broker(KinesisBroker::new(), |b| {
            b.include(stubborn)
                .max_attempts(nonzero!(3))
                .dead_letter("capped.dead")
        });
    let tb = TestApp::start(app).await.expect("the harness starts");

    tb.broker::<KinesisBroker>()
        .message(&Job { id: 1 })
        .to("capped")
        .publish()
        .await
        .expect("the publish succeeds");

    // Two deferred copies, one per attempt that still has a retry left; the third delivery is
    // the last the cap allows, and it leaves for the dead-letter stream without the delay.
    tb.advance(RETRY_DELAY).await.expect("the reaction settles");
    tb.advance(RETRY_DELAY).await.expect("the reaction settles");

    tb.broker::<KinesisBroker>()
        .subscriber("capped")
        .assert_called(3);
    tb.broker::<KinesisBroker>()
        .published::<Job>("capped.dead")
        .assert_called_once()
        .with(&Job { id: 1 });

    tb.shutdown().await.expect("the harness shuts down");
}

/// An immediate retry obeys the same cap, and on this transport that changes what it is. A
/// Kinesis shard replays an unhandled record with no count attached, so under a declaration the
/// framework publishes the copy instead: the count travels in the header and the cap can be
/// reached at all.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_immediate_retry_under_a_cap_travels_as_a_counted_copy() {
    let app = RustStream::new(AppInfo::new("insistent", "0.1.0")).with_broker(
        KinesisBroker::new(),
        |b| {
            b.include(insistent)
                .max_attempts(nonzero!(2))
                .dead_letter("insistent.dead")
        },
    );
    let tb = TestApp::start(app).await.expect("the harness starts");

    tb.broker::<KinesisBroker>()
        .message(&Job { id: 1 })
        .to("insistent")
        .publish()
        .await
        .expect("the publish succeeds");
    timeout(QUIESCENCE_BUDGET, tb.settle())
        .await
        .expect("the reaction reaches quiescence")
        .expect("the copies settle");

    tb.broker::<KinesisBroker>()
        .subscriber("insistent")
        .assert_called(2);
    // The copy the requeue became carries the count, which is the only reason the second
    // delivery is the last one.
    tb.broker::<KinesisBroker>()
        .published::<Job>("insistent")
        .assert_called(2)
        .with_header(RETRY_COUNT_HEADER, "1");
    tb.broker::<KinesisBroker>()
        .published::<Job>("insistent.dead")
        .assert_called_once()
        .with(&Job { id: 1 });

    tb.shutdown().await.expect("the harness shuts down");
}

/// The header a transform on the retry position writes, so a redelivered record says which
/// stream it was deferred from.
const DEFERRED_FROM: &str = "x-deferred-from";

/// A transform that writes a header and no broker setting, so it is generic over the options.
/// The retry position answers a delivery, so what it reads is a [`PublishContext`] over the
/// handler's own context type: the stream the record arrived on, its headers, its context keys.
#[derive(Clone)]
struct DeferredStamp;

impl<Context, Options> PublishTransform<ForReply<Context>, Options> for DeferredStamp {
    type Destination = Reads;

    fn apply(
        &self,
        out: &mut Outgoing<'_>,
        _options: &mut Option<Options>,
        cx: &PublishContext<'_, Context>,
    ) {
        out.headers_mut()
            .insert(DEFERRED_FROM, cx.name().to_owned());
    }
}

/// The deferred copy travels the pipeline the registration bound, so a transform named on the
/// retry position reaches it, reading the delivery it answers. The copy is already serialized,
/// which is what makes this worth asserting: a transform still runs on it, even though no codec
/// does.
#[tokio::test(start_paused = true)]
async fn a_transform_on_the_retry_position_stamps_the_deferred_copy() {
    let app =
        RustStream::new(AppInfo::new("stamped", "0.1.0")).with_broker(KinesisBroker::new(), |b| {
            b.include(deferring)
                .out_retry(Publish::default())
                .transform(DeferredStamp)
        });
    let tb = TestApp::start(app).await.expect("the harness starts");

    tb.broker::<KinesisBroker>()
        .message(&Job { id: 1 })
        .to("deferred")
        .publish()
        .await
        .expect("the publish succeeds");
    tb.broker::<KinesisBroker>()
        .subscriber("deferred")
        .assert_called_once()
        .settled(HandlerOutcome::retry_after(RETRY_DELAY));

    tb.advance(RETRY_DELAY).await.expect("the reaction settles");

    // The record the test published carries no stamp, the copy the retry position sent does.
    tb.broker::<KinesisBroker>()
        .published::<Job>("deferred")
        .assert_called(2)
        .with(&Job { id: 1 })
        .with_header(DEFERRED_FROM, "deferred");

    tb.shutdown().await.expect("the harness shuts down");
}

/// A transform that names this crate's options type: it writes the partition key through the
/// options position rather than through a header the publisher would parse back. The mount site
/// admits it only over a Kinesis publisher, which is what naming the type buys.
#[derive(Clone)]
struct KeyByTenant;

impl<K: ContextKind> PublishTransform<K, KinesisPublishOptions> for KeyByTenant {
    type Destination = Reads;

    fn apply(
        &self,
        _out: &mut Outgoing<'_>,
        options: &mut Option<KinesisPublishOptions>,
        _cx: &K::View<'_>,
    ) {
        options
            .get_or_insert_with(KinesisPublishOptions::default)
            .partition_key = Some(TENANT.to_owned());
    }
}

/// A reply has no call site, so the mount site is where its settings come from: the policy fixes
/// the defaults and a transform is what varies them per delivery. The key it names has to reach
/// the record, not just the options the harness records.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_transform_names_the_partition_key_a_reply_has_no_call_site_for() {
    let app = RustStream::new(AppInfo::new("keyed-reply", "0.1.0")).with_broker(
        KinesisBroker::new(),
        |b| {
            b.include(confirm)
                .out_reply(Publish::default())
                .transform(KeyByTenant)
        },
    );
    let tb = TestApp::start(app).await.expect("the harness starts");

    tb.broker::<KinesisBroker>()
        .message(&Job { id: 1 })
        .to("orders")
        .publish()
        .await
        .expect("the publish succeeds");

    tb.broker::<KinesisBroker>()
        .published::<Job>("receipts")
        .assert_called_once()
        .with_options(&KinesisPublishOptions {
            partition_key: Some(TENANT.to_owned()),
        })
        .with_header(PARTITION_KEY_HEADER, TENANT);

    tb.shutdown().await.expect("the harness shuts down");
}

/// The step is the call's own setting, and it has to survive the whole way: recorded against the
/// slot the publish left through, and arriving as the key the consumer is delivered under.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_step_on_the_publish_names_the_records_partition_key() {
    let app =
        RustStream::new(AppInfo::new("keyed", "0.1.0")).with_broker(KinesisBroker::new(), |b| {
            b.include(keyed)
                .out(Journal, Publish::default())
                .include(keyed_reader)
        });
    let tb = TestApp::start(app).await.expect("the harness starts");

    tb.broker::<KinesisBroker>()
        .message(&Job { id: 1 })
        .to("keyed.in")
        .publish()
        .await
        .expect("the publish succeeds");

    tb.out::<Journal>()
        .assert_called_once()
        .with_options(&KinesisPublishOptions {
            partition_key: Some(TENANT.to_owned()),
        });
    tb.broker::<KinesisBroker>()
        .subscriber("keyed.out")
        .assert_called_once()
        .settled(HandlerOutcome::ack());

    tb.shutdown().await.expect("the harness shuts down");
}

/// A call that names nothing carries nothing: the policy's own settings apply, and the record
/// still leaves under a key, because Kinesis has no record without one.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_publish_with_no_step_keeps_the_policy_defaults_and_still_gets_a_key() {
    let app = RustStream::new(AppInfo::new("plain", "0.1.0"))
        .with_broker(KinesisBroker::new(), |b| {
            b.include(plain).out(Journal, Publish::default())
        });
    let tb = TestApp::start(app).await.expect("the harness starts");

    tb.broker::<KinesisBroker>()
        .message(&Job { id: 1 })
        .to("plain.in")
        .publish()
        .await
        .expect("the publish succeeds");

    tb.out::<Journal>()
        .assert_called_once()
        .assert_options_default();

    let published = tb.broker::<KinesisBroker>().published::<Job>("plain.out");
    let key = published.messages()[0]
        .headers()
        .get_str(PARTITION_KEY_HEADER)
        .expect("a record leaves under a partition key even when nobody named one");
    assert!(
        key.starts_with("rs-"),
        "expected the spreading fallback key, got {key:?}",
    );

    tb.shutdown().await.expect("the harness shuts down");
}

/// The header spelling stays a supported way to name the key, so a handler written against no
/// particular broker keeps working here.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_key_written_as_a_header_still_reaches_the_consumer() {
    let app =
        RustStream::new(AppInfo::new("by-hand", "0.1.0")).with_broker(KinesisBroker::new(), |b| {
            b.include(by_hand)
                .out(Journal, Publish::default())
                .include(keyed_reader)
        });
    let tb = TestApp::start(app).await.expect("the harness starts");

    tb.broker::<KinesisBroker>()
        .message(&Job { id: 1 })
        .to("hand.in")
        .publish()
        .await
        .expect("the publish succeeds");

    tb.out::<Journal>()
        .assert_called_once()
        .assert_options_default();
    tb.broker::<KinesisBroker>()
        .subscriber("keyed.out")
        .assert_called_once()
        .settled(HandlerOutcome::ack());

    tb.shutdown().await.expect("the harness shuts down");
}

/// The defect the step design closes. The key is a position on the publish rather than a
/// publisher wrapped around the slot, so the record still encodes with the codec the mount site
/// named and still counts as the slot's publish.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_keyed_publish_keeps_the_codec_the_mount_site_named() {
    let app = RustStream::new(AppInfo::new("keyed-cbor", "0.1.0")).with_broker(
        KinesisBroker::new(),
        |b| {
            b.include(keyed)
                .out(Journal, Publish::default())
                .codec(CborCodec)
        },
    );
    let tb = TestApp::start(app).await.expect("the harness starts");

    tb.broker::<KinesisBroker>()
        .message(&Job { id: 1 })
        .to("keyed.in")
        .publish()
        .await
        .expect("the publish succeeds");

    tb.out::<Journal>()
        .assert_called_once()
        .with_options(&KinesisPublishOptions {
            partition_key: Some(TENANT.to_owned()),
        })
        .decoded_as::<Job>()
        .with_codec(&CborCodec, &Job { id: 1 });
    tb.broker::<KinesisBroker>()
        .published::<Job>("keyed.out")
        .assert_called_once()
        .with_codec(&CborCodec, &Job { id: 1 })
        .with_header(PARTITION_KEY_HEADER, TENANT);

    tb.shutdown().await.expect("the harness shuts down");
}

// --- One test body, in process and against a live stack. ---

/// Long enough to tell a deferred copy from the first delivery, short enough for a live run.
const DEFERRED: Duration = Duration::from_secs(1);

/// The stream both modes read. The subscription creates it on the live stand.
const DUAL: &str = "orders.dual";

/// Defers its first delivery and acknowledges the copy that comes back, which carries the
/// framework's retry count.
#[subscriber(
    KinesisStream::new(DUAL)
        .create_if_missing(1)
        .poll_interval(Duration::from_millis(200))
)]
async fn defer_once(_job: &Job, ctx: &mut Context<'_, KinesisContext>) -> HandlerOutcome {
    if ctx.headers().get_str(RETRY_COUNT_HEADER).is_none() {
        return HandlerOutcome::retry_after(DEFERRED);
    }
    HandlerOutcome::ack()
}

/// The app `main` runs, on the broker it is handed: the production builder, unchanged in either
/// mode.
///
/// The subscription opens at the instant the app is built. A live stand keeps what an earlier run
/// wrote to the stream, and the instant leaves it behind; unlike the tip, it also keeps the
/// records written while the reader is still starting.
fn dual_app(broker: KinesisBroker) -> RustStream {
    let opened = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("the clock is past the epoch");
    let opened = u64::try_from(opened.as_millis()).expect("the instant fits in milliseconds");
    RustStream::new(AppInfo::new("orders", "0.1.0")).with_broker(broker, |b| {
        b.include(defer_once.start_at(KinesisPosition::timestamp(opened)))
    })
}

/// The body both modes run: the first delivery asks to come back later, the framework publishes
/// the copy to the stream once the delay is over, and the copy is handled and acknowledged.
async fn a_deferred_record_comes_back(tb: TestApp<()>) {
    tb.broker::<KinesisBroker>()
        .message(&Job { id: 42 })
        .to(DUAL)
        .publish()
        .await
        .expect("publish drives the first delivery to its settlement");
    tb.broker::<KinesisBroker>()
        .subscriber(DUAL)
        .assert_called_once()
        .settled(HandlerOutcome::retry_after(DEFERRED));

    tb.advance(DEFERRED)
        .await
        .expect("the deferred copy is published and handled");

    tb.broker::<KinesisBroker>()
        .subscriber(DUAL)
        .assert_called(2)
        .with(&Job { id: 42 })
        .settled(HandlerOutcome::ack());
    // The test's record and the copy the framework published.
    tb.broker::<KinesisBroker>()
        .published::<Job>(DUAL)
        .assert_called(2)
        .with(&Job { id: 42 });

    tb.shutdown().await.expect("the harness shuts down");
}

#[tokio::test(start_paused = true)]
async fn a_deferred_record_comes_back_in_process() {
    let tb = TestApp::start(dual_app(KinesisBroker::new()))
        .await
        .expect("the harness starts");
    a_deferred_record_comes_back(tb).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_deferred_record_comes_back_live() {
    let Some(endpoint) = live::url("KINESIS_TEST_ENDPOINT") else {
        return;
    };
    let broker = KinesisBroker::new()
        .endpoint(endpoint)
        .test_credentials()
        .region("us-east-1");
    let tb = TestApp::start_live(dual_app(broker))
        .await
        .expect("the harness starts against the stand");
    a_deferred_record_comes_back(tb).await;
}
