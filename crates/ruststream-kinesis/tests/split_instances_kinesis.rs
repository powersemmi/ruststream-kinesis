//! A start position over a split stream that several instances share through one lease table.

// Every service here is driven on the test's own task.
#![allow(clippy::future_not_send)]

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use ruststream::runtime::RunningApp;
use ruststream_kinesis::prelude::*;
use ruststream_kinesis::{KinesisContext, KinesisPosition, LeaseStore, MemoryLeaseStore};
use tokio::sync::{Semaphore, mpsc};
use tokio::time::timeout;

use crate::live;
use crate::split_start_kinesis::{FIRST_SHARD, Job, Stream};

/// How long a record the subscription should deliver is waited for.
const BOUND: Duration = Duration::from_secs(60);
/// Past the coordinator's next listing, ten seconds apart, so a shard another instance left
/// has been taken and read.
const QUIET: Duration = Duration::from_secs(13);

struct Gated {
    seen: mpsc::UnboundedSender<u64>,
    /// The first delivery waits here, when set.
    gate: Option<Arc<Semaphore>>,
    waited: AtomicBool,
}

impl Handle<Job, (), (), KinesisContext> for Gated {
    async fn handle(
        &self,
        job: &Job,
        _outs: &(),
        _ctx: &mut Context<'_, KinesisContext>,
    ) -> Result<(), HandlerOutcome> {
        let _ = self.seen.send(job.id);
        if let Some(gate) = &self.gate
            && !self.waited.swap(true, Ordering::Relaxed)
        {
            drop(gate.acquire().await);
        }
        Ok(())
    }
}

struct Instance {
    running: RunningApp,
    events: mpsc::UnboundedReceiver<u64>,
}

impl Instance {
    async fn start(
        endpoint: &str,
        leases: &Arc<dyn LeaseStore>,
        stream: &Stream,
        position: KinesisPosition,
        gate: Option<Arc<Semaphore>>,
    ) -> Self {
        let broker = KinesisBroker::new()
            .endpoint(endpoint)
            .test_credentials()
            .region("us-east-1")
            .lease_store(Arc::clone(leases));
        let (seen, events) = mpsc::unbounded_channel();
        let handler = Gated {
            seen,
            gate,
            waited: AtomicBool::new(false),
        };
        let running = RustStream::new(AppInfo::new("instances", "0.1.0"))
            .with_broker(broker, |b| {
                b.include(
                    subscriber(KinesisStream::new(&stream.name), handler)
                        .build()
                        .start_at(position),
                )
            })
            .start()
            .await
            .expect("the service starts");
        Self { running, events }
    }

    /// The deliveries up to `last`, and whatever follows them shortly.
    async fn until(&mut self, last: u64) -> Vec<u64> {
        let mut ids = Vec::new();
        while !ids.contains(&last) {
            let Ok(Some(id)) = timeout(BOUND, self.events.recv()).await else {
                break;
            };
            ids.push(id);
        }
        ids
    }

    /// What arrives until nothing more does.
    async fn rest(&mut self) -> Vec<u64> {
        let mut ids = Vec::new();
        while let Ok(Some(id)) = timeout(QUIET, self.events.recv()).await {
            ids.push(id);
        }
        ids
    }

    async fn stop(self) {
        timeout(Duration::from_secs(15), self.running.shutdown())
            .await
            .expect("the service stops")
            .expect("the service stops cleanly");
    }
}

/// A stream with records 0..5 of one key in a closed parent and 5..8 in its children.
async fn split_stream(endpoint: &str, name: &str) -> Stream {
    let stream = Stream::create(endpoint, name).await;
    stream.put(0..5).await;
    stream.split(FIRST_SHARD, u128::MAX / 2).await;
    stream.put(5..8).await;
    stream
}

/// An instance that starts in history while another reads a finished parent's children leaves
/// the parent alone: replaying it would put old records of a key after newer ones.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_second_instance_leaves_a_finished_parent_whose_child_is_read_elsewhere() {
    let Some(endpoint) = live::url("KINESIS_TEST_ENDPOINT") else {
        return;
    };
    let stream = split_stream(&endpoint, "scale-out").await;
    let leases = Arc::new(MemoryLeaseStore::default()) as Arc<dyn LeaseStore>;
    let horizon = KinesisPosition::horizon();
    let mut first = Instance::start(&endpoint, &leases, &stream, horizon.clone(), None).await;
    let read = first.until(7).await;

    let mut second = Instance::start(&endpoint, &leases, &stream, horizon, None).await;
    let again = second.rest().await;

    second.stop().await;
    first.stop().await;
    stream.delete().await;
    assert_eq!(read, (0..8).collect::<Vec<_>>());
    assert!(again.is_empty(), "the second instance delivered {again:?}");
}

/// A child that waits for a replayed parent stays with its instance, so no other instance reads
/// it beside the parent.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_child_waiting_for_its_parent_keeps_its_lease() {
    let Some(endpoint) = live::url("KINESIS_TEST_ENDPOINT") else {
        return;
    };
    let stream = split_stream(&endpoint, "waiting").await;
    let leases = Arc::new(MemoryLeaseStore::default()) as Arc<dyn LeaseStore>;
    let gate = Arc::new(Semaphore::new(0));
    let mut first = Instance::start(
        &endpoint,
        &leases,
        &stream,
        KinesisPosition::horizon(),
        Some(Arc::clone(&gate)),
    )
    .await;
    assert_eq!(first.until(0).await, [0]);

    let mut second =
        Instance::start(&endpoint, &leases, &stream, KinesisPosition::latest(), None).await;
    stream.put(8..9).await;
    let beside = second.rest().await;
    gate.add_permits(1);
    let rest = first.until(8).await;

    second.stop().await;
    first.stop().await;
    stream.delete().await;
    assert!(
        beside.is_empty(),
        "the second instance delivered {beside:?}"
    );
    assert_eq!(rest, (1..9).collect::<Vec<_>>());
}

/// A sequence position names a place in a live reading: a finished shard has none, and only a
/// position of the whole stream reaches it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_start_at_a_sequence_on_a_finished_shard_is_refused() {
    let Some(endpoint) = live::url("KINESIS_TEST_ENDPOINT") else {
        return;
    };
    let stream = split_stream(&endpoint, "sequence").await;
    let leases = Arc::new(MemoryLeaseStore::default()) as Arc<dyn LeaseStore>;
    let mut first = Instance::start(
        &endpoint,
        &leases,
        &stream,
        KinesisPosition::horizon(),
        None,
    )
    .await;
    let read = first.until(7).await;
    first.stop().await;

    let broker = KinesisBroker::new()
        .endpoint(&endpoint)
        .test_credentials()
        .region("us-east-1")
        .lease_store(Arc::clone(&leases));
    let (seen, _events) = mpsc::unbounded_channel();
    let handler = Gated {
        seen,
        gate: None,
        waited: AtomicBool::new(false),
    };
    let started = RustStream::new(AppInfo::new("instances", "0.1.0"))
        .with_broker(broker, |b| {
            b.include(
                subscriber(KinesisStream::new(&stream.name), handler)
                    .build()
                    .start_at(KinesisPosition::sequence(FIRST_SHARD, "1")),
            )
        })
        .start()
        .await;

    let refusal = match started {
        Ok(running) => {
            running.shutdown().await.expect("the service stops");
            None
        }
        Err(err) => Some(err.to_string()),
    };
    stream.delete().await;
    assert_eq!(read, (0..8).collect::<Vec<_>>());
    let refusal = refusal.expect("the start is refused");
    assert!(refusal.contains("no live reader"), "{refusal}");
}
