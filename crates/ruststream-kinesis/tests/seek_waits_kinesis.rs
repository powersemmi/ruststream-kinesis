//! A seek from a handler while the shard's reader is busy with something else, gated behind
//! `KINESIS_TEST_ENDPOINT`: the reader waits for room in the delivery channel, or for a closed
//! shard to drain, or the service refuses the position.
//!
//! Start a stack with `just brokers-up`, then:
//! `KINESIS_TEST_ENDPOINT=http://127.0.0.1:4566 cargo test --all-features -- --test-threads=1`.

// A test drives the app on its own task; the app's cold path carries no `Send`.
#![allow(clippy::future_not_send)]

use std::collections::BTreeSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use aws_config::{BehaviorVersion, Region};
use aws_sdk_kinesis::client::Waiters;
use aws_sdk_kinesis::primitives::Blob;
use futures::future::BoxFuture;
use ruststream::Seeker;
use ruststream_kinesis::prelude::*;
use ruststream_kinesis::{
    LeaseError, LeaseKey, LeaseState, LeaseStore, MemoryLeaseStore, SHARD_END,
};
use serde::{Deserialize, Serialize};
use tokio::sync::{mpsc, watch};
use tokio::time::{Instant, timeout};

use crate::live;

/// Far more than a seek needs: a polling one lands within a poll, a fan-out one within the
/// service's five seconds. It also spans several lease renewals, so a reader that is alive and
/// stuck shows as such.
const BOUND: Duration = Duration::from_secs(20);
/// More than the subscription's channel and every worker's hands hold together.
const BACKLOG: u64 = 300;
/// A backlog the channel holds whole, so the reader is free when the seek arrives.
const FITS: u64 = 20;
const SHARD: &str = "shardId-000000000000";

#[derive(Debug, Deserialize, Serialize, Outgoing, schemars::JsonSchema)]
struct Job {
    id: u64,
}

/// Which deliveries ask for a seek.
#[derive(Clone)]
enum Seeks {
    First,
    Every,
    /// The last record of the parent shard, once the shard is split and its reader has renewed
    /// the lease twice more: long after it read the shard's end. Without `seek` the handler only
    /// waits.
    AtParentEnd {
        last: u64,
        seek: bool,
        split: watch::Receiver<bool>,
        renewals: watch::Receiver<u64>,
        give_up: Option<Duration>,
    },
    /// The first record, at a position the service refuses.
    Refused,
}

#[derive(Debug)]
enum Event {
    Handled(u64),
    Seeking,
    Sought(Result<(), String>),
}

struct Seeking {
    seeks: Seeks,
    /// Set by the one seek at the parent's end: the replay it asks for hands that record again.
    asked_at_end: AtomicBool,
    events: mpsc::UnboundedSender<Event>,
}

impl Handle<Job, (), (), KinesisContext> for Seeking {
    async fn handle(
        &self,
        job: &Job,
        _outs: &(),
        ctx: &mut Context<'_, KinesisContext>,
    ) -> Result<(), HandlerOutcome> {
        let _ = self.events.send(Event::Handled(job.id));
        let (to, give_up) = match &self.seeks {
            Seeks::First if job.id == 0 => (KinesisPosition::latest(), None),
            Seeks::Every => (KinesisPosition::latest(), None),
            Seeks::AtParentEnd {
                last,
                seek,
                split,
                renewals,
                give_up,
            } if job.id == *last && !self.asked_at_end.swap(true, Ordering::Relaxed) => {
                let _ = split.clone().wait_for(|done| *done).await;
                let mut renewals = renewals.clone();
                let seen = *renewals.borrow();
                let _ = renewals.wait_for(|now| *now >= seen + 2).await;
                if !*seek {
                    return Ok(());
                }
                (KinesisPosition::horizon(), *give_up)
            }
            Seeks::Refused if job.id == 0 => (
                KinesisPosition::sequence(SHARD, "not-a-sequence-number"),
                None,
            ),
            _ => return Ok(()),
        };
        let _ = self.events.send(Event::Seeking);
        let seek = ctx.context(SeekHandle).seek(to);
        let outcome = match give_up {
            Some(after) => timeout(after, seek).await.map_or_else(
                |_| Err("given up".to_owned()),
                |done| done.map_err(|err| err.to_string()),
            ),
            None => seek.await.map_err(|err| err.to_string()),
        };
        let _ = self.events.send(Event::Sought(outcome));
        Ok(())
    }
}

/// The in-memory store, reporting how often the readers renew their leases.
#[derive(Clone)]
struct Counting {
    leases: Arc<MemoryLeaseStore>,
    renewals: watch::Sender<u64>,
}

impl Counting {
    fn new() -> Self {
        Self {
            leases: Arc::new(MemoryLeaseStore::new()),
            renewals: watch::Sender::new(0),
        }
    }

    async fn checkpoint_of(&self, stream: &str) -> Option<String> {
        self.leases
            .read(&LeaseKey::new(stream, SHARD))
            .await
            .expect("the store answers")
            .checkpoint
    }
}

impl LeaseStore for Counting {
    fn acquire<'a>(
        &'a self,
        key: &'a LeaseKey,
        owner: &'a str,
        ttl: Duration,
    ) -> BoxFuture<'a, Result<bool, LeaseError>> {
        self.leases.acquire(key, owner, ttl)
    }

    fn renew<'a>(
        &'a self,
        key: &'a LeaseKey,
        owner: &'a str,
        ttl: Duration,
    ) -> BoxFuture<'a, Result<bool, LeaseError>> {
        self.renewals.send_modify(|count| *count += 1);
        self.leases.renew(key, owner, ttl)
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

/// A client onto the same stack, for the streams the tests seed before any service exists.
async fn observer(endpoint: &str) -> aws_sdk_kinesis::Client {
    let config = aws_config::defaults(BehaviorVersion::latest())
        .endpoint_url(endpoint)
        .region(Region::new("us-east-1"))
        .test_credentials()
        .load()
        .await;
    aws_sdk_kinesis::Client::new(&config)
}

fn broker(endpoint: &str, leases: &Counting) -> KinesisBroker {
    KinesisBroker::new()
        .endpoint(endpoint)
        .test_credentials()
        .region("us-east-1")
        .lease_store(Arc::new(leases.clone()) as Arc<dyn LeaseStore>)
}

async fn settled(client: &aws_sdk_kinesis::Client, stream: &str) {
    client
        .wait_until_stream_exists()
        .stream_name(stream)
        .wait(Duration::from_mins(1))
        .await
        .expect("the stream becomes usable");
}

async fn put(client: &aws_sdk_kinesis::Client, stream: &str, id: u64) {
    client
        .put_record()
        .stream_name(stream)
        .partition_key(id.to_string())
        .data(Blob::new(serde_json::to_vec(&Job { id }).expect("encodes")))
        .send()
        .await
        .expect("the stack takes the record");
}

/// A one-shard stream of this run's own, holding `records` jobs numbered from zero.
async fn seeded(
    client: &aws_sdk_kinesis::Client,
    streams: &live::Streams,
    name: &str,
    records: u64,
) -> String {
    let stream = streams.own(format!("seek-{name}-{}", std::process::id()));
    client
        .create_stream()
        .stream_name(&stream)
        .shard_count(1)
        .send()
        .await
        .expect("the stack creates the stream");
    settled(client, &stream).await;
    for id in 0..records {
        put(client, &stream, id).await;
    }
    stream
}

/// Splits the stream's only shard, which closes it.
async fn split(client: &aws_sdk_kinesis::Client, stream: &str) {
    client
        .split_shard()
        .stream_name(stream)
        .shard_to_split(SHARD)
        .new_starting_hash_key((u128::MAX / 2).to_string())
        .send()
        .await
        .expect("the stack splits the shard");
    settled(client, stream).await;
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Reader {
    Polling,
    FanOut,
}

/// Starts the service over `stream` from the trim horizon and runs `scenario` against what its
/// handler reports.
async fn serving<F>(
    endpoint: &str,
    leases: &Counting,
    reader: Reader,
    stream: &str,
    workers: usize,
    handler: Seeking,
    scenario: F,
) where
    F: AsyncFnOnce() -> Result<(), String>,
{
    let workers = std::num::NonZeroUsize::new(workers).expect("at least one worker");
    let info = AppInfo::new("seek", "0.1.0");
    let app = match reader {
        Reader::Polling => RustStream::new(info).with_broker(broker(endpoint, leases), |b| {
            b.include(
                subscriber(KinesisStream::new(stream), handler)
                    .workers(workers)
                    .build()
                    .start_at(KinesisPosition::horizon()),
            )
        }),
        Reader::FanOut => RustStream::new(info).with_broker(broker(endpoint, leases), |b| {
            b.include(
                subscriber(
                    KinesisFanOut::new(stream, ConsumerName::new("seek")),
                    handler,
                )
                .workers(workers)
                .build()
                .start_at(KinesisPosition::horizon()),
            )
        }),
    };
    let running = app.start().await.expect("the service starts");
    let verdict = scenario().await;
    let stopped = timeout(Duration::from_secs(15), running.shutdown()).await;
    if let Err(failure) = verdict {
        panic!("{failure}");
    }
    assert!(stopped.is_ok(), "the service did not stop");
}

/// Waits for the seek of one delivery to resolve, and fails with what the service had done by
/// then.
async fn resolved(
    events: &mut mpsc::UnboundedReceiver<Event>,
    leases: &Counting,
) -> Result<Result<(), String>, String> {
    let mut handled = 0_u64;
    let mut asked = 0_u64;
    let renewals = *leases.renewals.borrow();
    let deadline = Instant::now() + BOUND;
    loop {
        match tokio::time::timeout_at(deadline, events.recv()).await {
            Ok(Some(Event::Handled(_))) => handled += 1,
            Ok(Some(Event::Seeking)) => asked += 1,
            Ok(Some(Event::Sought(outcome))) => return Ok(outcome),
            Ok(None) => panic!("the service dropped its handler"),
            Err(_) => {
                return Err(format!(
                    "the seek did not resolve within {BOUND:?}: {handled} deliveries reached the \
                     handler, {asked} of them are inside seek(), the lease was renewed {} times",
                    *leases.renewals.borrow() - renewals,
                ));
            }
        }
    }
}

async fn seek_under_backlog(
    reader: Reader,
    name: &str,
    records: u64,
    workers: usize,
    seeks: Seeks,
) {
    let Some(endpoint) = live::url("KINESIS_TEST_ENDPOINT") else {
        return;
    };
    let client = observer(&endpoint).await;
    let streams = live::Streams::default();
    let stream = seeded(&client, &streams, name, records).await;
    let leases = Counting::new();
    let (events, mut seen) = mpsc::unbounded_channel();
    let handler = Seeking {
        seeks,
        asked_at_end: AtomicBool::new(false),
        events,
    };
    // With one worker nothing else is in the service's hands when the seek resolves, so the next
    // delivery is the first one of the new reading.
    let alone = workers == 1;
    serving(
        &endpoint,
        &leases,
        reader,
        &stream,
        workers,
        handler,
        async || {
            resolved(&mut seen, &leases)
                .await?
                .map_err(|err| format!("the seek failed: {err}"))?;
            if alone {
                put(&client, &stream, records).await;
                next_is(&mut seen, records).await?;
            }
            Ok(())
        },
    )
    .await;
}

/// The next delivery is `id`: what was read before the seek does not reach the handler once the
/// seek has resolved.
async fn next_is(events: &mut mpsc::UnboundedReceiver<Event>, id: u64) -> Result<(), String> {
    timeout(BOUND, async {
        loop {
            match events.recv().await {
                Some(Event::Handled(next)) if next == id => return Ok(()),
                Some(Event::Handled(next)) => {
                    return Err(format!("record {next} arrived after the seek, before {id}"));
                }
                Some(_) => {}
                None => panic!("the service dropped its handler"),
            }
        }
    })
    .await
    .map_err(|_| format!("record {id} did not arrive after the seek"))?
}

/// A stop asked for while a handler is inside `seek` under a backlog: the service stops in time and
/// the seek resolves.
async fn stop_during_seek(reader: Reader, name: &str) {
    let Some(endpoint) = live::url("KINESIS_TEST_ENDPOINT") else {
        return;
    };
    let client = observer(&endpoint).await;
    let streams = live::Streams::default();
    let stream = seeded(&client, &streams, name, BACKLOG).await;
    let leases = Counting::new();
    let (events, mut seen) = mpsc::unbounded_channel();
    let handler = Seeking {
        seeks: Seeks::First,
        asked_at_end: AtomicBool::new(false),
        events,
    };
    serving(
        &endpoint,
        &leases,
        reader,
        &stream,
        1,
        handler,
        async || {
            timeout(BOUND, async {
                while let Some(event) = seen.recv().await {
                    if matches!(event, Event::Seeking) {
                        return;
                    }
                }
            })
            .await
            .map_err(|_| "the handler did not reach its seek".to_owned())
        },
    )
    .await;
    // Either outcome is an answer; a seek left waiting is what would hold the service up.
    resolved(&mut seen, &leases)
        .await
        .expect("the seek resolves")
        .ok();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_service_stops_while_a_handler_seeks() {
    stop_during_seek(Reader::Polling, "stop").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_fan_out_service_stops_while_a_handler_seeks() {
    stop_during_seek(Reader::FanOut, "fan-stop").await;
}

/// The batch handler of the same scenario: the batch holding the first record seeks to the tip.
struct SeekingBatch {
    events: mpsc::UnboundedSender<Event>,
}

impl Handle<[Job], (), (), KinesisBatchContext> for SeekingBatch {
    async fn handle(
        &self,
        jobs: &[Job],
        _outs: &(),
        ctx: &mut Context<'_, KinesisBatchContext>,
    ) -> Result<(), Vec<HandlerOutcome>> {
        for job in jobs {
            let _ = self.events.send(Event::Handled(job.id));
        }
        if jobs.iter().any(|job| job.id == 0) {
            let _ = self.events.send(Event::Seeking);
            let outcome = ctx
                .context(SeekHandle)
                .seek(KinesisPosition::latest())
                .await
                .map_err(|err| err.to_string());
            let _ = self.events.send(Event::Sought(outcome));
        }
        Ok(())
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_seek_from_a_batch_lands_while_the_channel_is_full() {
    let Some(endpoint) = live::url("KINESIS_TEST_ENDPOINT") else {
        return;
    };
    let client = observer(&endpoint).await;
    let streams = live::Streams::default();
    let stream = seeded(&client, &streams, "batch", BACKLOG).await;
    let leases = Counting::new();
    let (events, mut seen) = mpsc::unbounded_channel();
    let app = RustStream::new(AppInfo::new("seek", "0.1.0")).with_broker(
        broker(&endpoint, &leases),
        |b| {
            b.include(
                subscriber(KinesisStream::new(&stream), SeekingBatch { events })
                    .batch(nonzero!(10))
                    .build()
                    .start_at(KinesisPosition::horizon()),
            )
        },
    );
    let running = app.start().await.expect("the service starts");
    let verdict = async {
        resolved(&mut seen, &leases)
            .await?
            .map_err(|err| format!("the seek failed: {err}"))?;
        put(&client, &stream, BACKLOG).await;
        next_is(&mut seen, BACKLOG).await
    }
    .await;
    let stopped = timeout(Duration::from_secs(15), running.shutdown()).await;
    if let Err(failure) = verdict {
        panic!("{failure}");
    }
    assert!(stopped.is_ok(), "the service did not stop");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_polling_seek_lands_when_the_backlog_fits_the_channel() {
    seek_under_backlog(Reader::Polling, "fits", FITS, 1, Seeks::First).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_polling_seek_lands_while_the_channel_is_full() {
    seek_under_backlog(Reader::Polling, "full", BACKLOG, 1, Seeks::First).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_fan_out_seek_lands_when_the_backlog_fits_the_channel() {
    seek_under_backlog(Reader::FanOut, "fan-fits", FITS, 1, Seeks::First).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_fan_out_seek_lands_while_the_channel_is_full() {
    seek_under_backlog(Reader::FanOut, "fan-full", BACKLOG, 1, Seeks::First).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_seek_lands_when_one_of_several_workers_seeks() {
    seek_under_backlog(Reader::Polling, "one-of-four", BACKLOG, 4, Seeks::First).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_seek_lands_when_every_worker_seeks() {
    seek_under_backlog(Reader::Polling, "every-of-four", BACKLOG, 4, Seeks::Every).await;
}

/// The stream is split while the handler holds the parent's last record, and that handler then
/// replays the stream; `give_up` bounds its wait.
async fn seek_at_a_closed_shard(
    reader: Reader,
    name: &str,
    replays: bool,
    give_up: Option<Duration>,
) {
    const PARENT: u64 = 5;
    let Some(endpoint) = live::url("KINESIS_TEST_ENDPOINT") else {
        return;
    };
    let client = observer(&endpoint).await;
    let streams = live::Streams::default();
    let stream = seeded(&client, &streams, name, PARENT).await;
    let leases = Counting::new();
    let (events, mut seen) = mpsc::unbounded_channel();
    let (split_done, split_seen) = watch::channel(false);
    let handler = Seeking {
        seeks: Seeks::AtParentEnd {
            last: PARENT - 1,
            seek: replays,
            split: split_seen,
            renewals: leases.renewals.subscribe(),
            give_up,
        },
        asked_at_end: AtomicBool::new(false),
        events,
    };
    serving(
        &endpoint,
        &leases,
        reader,
        &stream,
        1,
        handler,
        async || {
            timeout(BOUND, async {
                while let Some(event) = seen.recv().await {
                    if matches!(event, Event::Handled(id) if id == PARENT - 1) {
                        return;
                    }
                }
            })
            .await
            .map_err(|_| "the parent's last record did not arrive".to_owned())?;
            split(&client, &stream).await;
            split_done.send_replace(true);
            if replays {
                let outcome = resolved(&mut seen, &leases).await?;
                eprintln!("the seek at the closed shard: {outcome:?}");
                if give_up.is_none() {
                    outcome.map_err(|err| format!("the seek failed: {err}"))?;
                }
            }
            // Published to a child: it arrives once the parent is finished for good.
            put(&client, &stream, 100).await;
            let child = timeout(BOUND, async {
                while let Some(event) = seen.recv().await {
                    if matches!(event, Event::Handled(100)) {
                        return;
                    }
                }
            })
            .await;
            let parent = leases.checkpoint_of(&stream).await;
            child.map_err(|_| {
            format!(
                "the child's record did not arrive within {BOUND:?}; the parent's checkpoint is \
                 {parent:?}, not {SHARD_END}"
            )
        })
        },
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_closed_shard_hands_over_to_its_children_without_a_seek() {
    seek_at_a_closed_shard(Reader::Polling, "split-control", false, None).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_seek_lands_while_a_closed_shard_drains() {
    seek_at_a_closed_shard(Reader::Polling, "split", true, None).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_children_start_after_a_seek_the_handler_gave_up_on() {
    let give_up = Some(Duration::from_secs(5));
    seek_at_a_closed_shard(Reader::Polling, "split-bounded", true, give_up).await;
}

/// A position the service refuses is reported to the caller, and the subscription reads on from
/// where it was: the rest of the backlog arrives and the checkpoint follows it.
async fn refused_seek(reader: Reader, name: &str) {
    let Some(endpoint) = live::url("KINESIS_TEST_ENDPOINT") else {
        return;
    };
    let client = observer(&endpoint).await;
    let streams = live::Streams::default();
    let stream = seeded(&client, &streams, name, FITS).await;
    let leases = Counting::new();
    let (events, mut seen) = mpsc::unbounded_channel();
    let handler = Seeking {
        seeks: Seeks::Refused,
        asked_at_end: AtomicBool::new(false),
        events,
    };
    serving(&endpoint, &leases, reader, &stream, 1, handler, async || {
        let outcome = resolved(&mut seen, &leases).await?;
        eprintln!("the refused seek: {outcome:?}");
        if outcome.is_ok() {
            return Err("the service took a position it should refuse".to_owned());
        }
        put(&client, &stream, FITS).await;
        let mut arrived = BTreeSet::new();
        let _ = timeout(BOUND, async {
            while let Some(event) = seen.recv().await {
                if let Event::Handled(id) = event {
                    arrived.insert(id);
                    if id == FITS {
                        return;
                    }
                }
            }
        })
        .await;
        let checkpoint = leases.checkpoint_of(&stream).await;
        if arrived != (1..=FITS).collect() || checkpoint.is_none() {
            return Err(format!(
                "of records 1..={FITS} only {arrived:?} arrived; the checkpoint is {checkpoint:?}"
            ));
        }
        Ok(())
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_refused_seek_leaves_the_subscription_where_it_was() {
    refused_seek(Reader::Polling, "refused").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_refused_fan_out_seek_leaves_the_subscription_where_it_was() {
    refused_seek(Reader::FanOut, "fan-refused").await;
}
