//! The fan-out reader of one shard: one `SubscribeToShard` stream at a time, renewed from where
//! the last one stopped.
//!
//! The service ends a subscription after at most five minutes, and the reader subscribes again
//! after the last event's continuation sequence number. A transport error or an error event leads
//! to the same resubscription. The reader reads the next event only after every record of the
//! previous one is in the subscription's delivery channel, so a slow handler holds back the
//! HTTP/2 stream's flow-control window instead of a buffer of the reader's own.

use std::mem;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use aws_sdk_kinesis::config::http::HttpResponse;
use aws_sdk_kinesis::error::{DisplayErrorContext, SdkError};
use aws_sdk_kinesis::operation::subscribe_to_shard::{
    SubscribeToShardError, SubscribeToShardOutput,
};
use aws_sdk_kinesis::primitives::DateTime;
use aws_sdk_kinesis::types::error::SubscribeToShardEventStreamError;
use aws_sdk_kinesis::types::{
    Record, ShardIteratorType, StartingPosition, SubscribeToShardEvent, SubscribeToShardEventStream,
};
use tokio::sync::{mpsc, oneshot};
use tokio::time::{Instant, sleep_until};

use crate::cursor::{Lineage, Reading, ShardStart, StreamStart, reopen_at, rewind_to};
use crate::error::{KinesisError, sdk_err};
use crate::lease::{LeaseKey, SHARD_END};
use crate::message::{KPL_MAGIC, Received, SettleVia, Settlement};
use crate::subscriber::{
    KinesisSeeker, LEASE_TTL, RENEW_EVERY, SeekBus, ShardSeek, Stamped, Subscription, lease_error,
};
use crate::track::Watermark;

/// How long the service wants between two subscriptions of one consumer to one shard.
const RESUBSCRIBE_GAP: Duration = Duration::from_secs(5);
/// The pause after the service refused a subscription because too many were opening.
const LIMIT_PAUSE: Duration = Duration::from_secs(1);
/// The pause after any other failed subscription.
const FAILURE_PAUSE: Duration = Duration::from_secs(1);
/// Failed subscriptions in a row after which the reader hands the shard back.
const MAX_FAILURES: u32 = 10;
/// How often a reader at the end of a closed shard looks whether its records have settled.
const DRAIN_CHECK: Duration = Duration::from_millis(100);
/// The continuation a subscription that opened at the tip and saw no record may report: it names
/// no record, so it is not a place to resubscribe from.
const NO_CONTINUATION: &str = "0";

/// What the fan-out readers of one subscription read with: a client of their own and the
/// consumer's ARN.
#[derive(Debug, Clone)]
pub(crate) struct FanOutReader {
    client: aws_sdk_kinesis::Client,
    consumer: Arc<str>,
}

impl FanOutReader {
    pub(crate) fn new(client: aws_sdk_kinesis::Client, consumer: String) -> Self {
        Self {
            client,
            consumer: Arc::from(consumer),
        }
    }
}

/// Why a reader stops.
#[derive(Debug, PartialEq, Eq)]
enum Stop {
    /// The subscription was dropped.
    Closed,
    /// Another owner holds the lease now; it reads the shard again from the checkpoint.
    Fenced,
    /// The stream or the consumer is gone; the error is on the subscription's stream.
    Gone,
    /// Subscriptions kept failing; the errors are on the subscription's stream.
    GaveUp,
    /// The shard is closed and read to its end, and its end is checkpointed.
    Finished,
}

/// How one subscription ended, when it did not stop the reader.
enum Session {
    /// The service ended it, or it broke: subscribe again from where it stopped.
    Ended,
    /// A seek asks for another position.
    Seek(ShardSeek),
}

/// Reads one shard as the subscription's consumer until the shard ends, the lease is lost or the
/// subscription is dropped, and returns where the shard's next reader should open when this one
/// gave up before settling what it read.
// The polling reader's arguments, and the client and consumer the fan-out reader reads with.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn read_shard(
    fan_out: FanOutReader,
    subscription: Arc<Subscription>,
    lease: Arc<LeaseKey>,
    gate: Arc<AtomicU64>,
    seeks: mpsc::UnboundedReceiver<ShardSeek>,
    lineage: Lineage,
    rewind: Option<ShardStart>,
    started: Option<oneshot::Sender<()>>,
) -> Option<ShardStart> {
    let _registered = Registered {
        bus: Arc::clone(&subscription.bus),
        shard: Arc::clone(lease.shard_shared()),
    };
    let mut shard = ShardRead {
        seeker: KinesisSeeker::shards(Arc::clone(&subscription.bus)),
        fan_out: &fan_out,
        subscription: &subscription,
        lease: &lease,
        gate: &gate,
        seeks,
        tracker: Arc::new(Watermark::default()),
        reading: Reading {
            rewind,
            unrecorded: false,
        },
        renew_at: Instant::now() + RENEW_EVERY,
        subscribed_at: None,
        failures: 0,
    };
    let stop = match shard.opening(lineage).await {
        Ok(Some(start)) => shard.run(start, started).await,
        Ok(None) => return None,
        Err(err) => {
            drop(started);
            let _ = subscription.out.send(Stamped::unstamped(Err(err))).await;
            return shard.reading.rewind;
        }
    };
    shard.stopped(stop).await
}

/// Takes the shard's seek surface down on every exit path.
struct Registered {
    bus: SeekBus,
    shard: Arc<str>,
}

impl Drop for Registered {
    fn drop(&mut self) {
        self.bus.deregister(&self.shard);
    }
}

/// One reader's state, kept across the subscriptions it opens.
struct ShardRead<'a> {
    fan_out: &'a FanOutReader,
    subscription: &'a Subscription,
    lease: &'a Arc<LeaseKey>,
    gate: &'a Arc<AtomicU64>,
    seeks: mpsc::UnboundedReceiver<ShardSeek>,
    /// Every record carries a clone, so a handler can reposition the subscription.
    seeker: KinesisSeeker,
    tracker: Arc<Watermark>,
    reading: Reading,
    /// When the lease is renewed next.
    renew_at: Instant,
    /// When the last subscription opened, which the next one waits five seconds after.
    subscribed_at: Option<Instant>,
    /// Subscriptions that failed in a row.
    failures: u32,
}

impl ShardRead<'_> {
    fn stream(&self) -> &str {
        self.lease.stream()
    }

    fn shard(&self) -> &str {
        self.lease.shard()
    }

    /// Where the shard opens, the way the polling reader opens it: after the checkpoint, at the
    /// recorded opening, or at the subscription's position. `None` for a shard already read to its
    /// end.
    async fn opening(&mut self, lineage: Lineage) -> Result<Option<ShardStart>, KinesisError> {
        let state = self
            .subscription
            .store
            .read(self.lease)
            .await
            .map_err(|e| lease_error(self.lease, e))?;
        if state.checkpoint.as_deref() == Some(SHARD_END) {
            return Ok(None);
        }
        let recorded = state.checkpoint.is_some() || state.opened_at.is_some();
        let start = reopen_at(
            state.checkpoint,
            state.opened_at,
            self.reading.rewind.as_ref(),
            lineage,
            self.subscription.bus.installed(),
        );
        self.reading.rewind = rewind_to(&start);
        self.reading.unrecorded = !recorded;
        Ok(Some(start))
    }

    /// Subscribes, reads, and subscribes again, until something stops the reader.
    async fn run(
        &mut self,
        mut position: ShardStart,
        mut started: Option<oneshot::Sender<()>>,
    ) -> Stop {
        // The seeks waiting for the subscription that lands them.
        let mut landing = Vec::new();
        loop {
            if let Err(stop) = self.round(&mut position, &mut started, &mut landing).await {
                return stop;
            }
        }
    }

    /// One subscription: waits out the service's gap, subscribes at `position`, and reads until
    /// the subscription ends.
    async fn round(
        &mut self,
        position: &mut ShardStart,
        started: &mut Option<oneshot::Sender<()>>,
        landing: &mut Vec<oneshot::Sender<Result<(), KinesisError>>>,
    ) -> Result<(), Stop> {
        self.take_seeks(position, landing);
        if let Some(at) = self.subscribed_at {
            self.pause_until(at + RESUBSCRIBE_GAP).await?;
            self.take_seeks(position, landing);
        }
        // Every record of this subscription is stamped with the generation it opened under, so a
        // seek, which bumps the gate before it reaches the reader, makes them all stale.
        let epoch = self.gate.load(Ordering::Acquire);
        let subscribed = self.subscribe(position).await;
        // The position is fixed now, so a tip this shard opens at is the one `subscribe`
        // promised.
        drop(started.take());
        let output = match subscribed {
            Ok(output) => output,
            Err(err) => return self.refused(err).await,
        };
        self.subscribed_at = Some(Instant::now());
        for done in landing.drain(..) {
            let _ = done.send(Ok(()));
        }
        if let Session::Seek(seek) = self.session(output, epoch, position).await? {
            *position = self.reposition(seek, landing);
        }
        Ok(())
    }

    /// Takes the seeks that arrived while no subscription was open; the last one wins.
    fn take_seeks(
        &mut self,
        position: &mut ShardStart,
        landing: &mut Vec<oneshot::Sender<Result<(), KinesisError>>>,
    ) {
        while let Ok(seek) = self.seeks.try_recv() {
            *position = self.reposition(seek, landing);
        }
    }

    /// Starts a new reading at the sought position; its seek is answered once a subscription
    /// there opens.
    fn reposition(
        &mut self,
        seek: ShardSeek,
        landing: &mut Vec<oneshot::Sender<Result<(), KinesisError>>>,
    ) -> ShardStart {
        self.tracker = Arc::new(Watermark::default());
        // A sought position is a reading of its own: its first record becomes the place the
        // shard's next owner opens at.
        self.reading = Reading {
            rewind: rewind_to(&seek.start),
            unrecorded: true,
        };
        landing.push(seek.done);
        seek.start
    }

    async fn subscribe(
        &self,
        position: &ShardStart,
    ) -> Result<SubscribeToShardOutput, SubscribeFailure> {
        let starting = starting_position(position).map_err(SubscribeFailure::Request)?;
        self.fan_out
            .client
            .subscribe_to_shard()
            .consumer_arn(self.fan_out.consumer.as_ref())
            .shard_id(self.shard())
            .starting_position(starting)
            .send()
            .await
            .map_err(|err| SubscribeFailure::Service(Box::new(err)))
    }

    /// Answers a refused subscription: waits as the service asks, reports what waiting does not
    /// cure, and hands the shard back when the stream or the consumer is gone.
    async fn refused(&mut self, failure: SubscribeFailure) -> Result<(), Stop> {
        let err = match failure {
            SubscribeFailure::Service(err) => {
                // Boxed: a refusal is the cold path, and the error is large.
                let err = *err;
                let service = err.as_service_error();
                if service.is_some_and(SubscribeToShardError::is_limit_exceeded_exception) {
                    return self.pause_until(Instant::now() + LIMIT_PAUSE).await;
                }
                // A subscription of this consumer to this shard is still open, or was opened
                // under five seconds ago, by an instance that held the shard before: the next
                // attempt waits that out.
                if service.is_some_and(SubscribeToShardError::is_resource_in_use_exception) {
                    return self.pause_until(Instant::now() + RESUBSCRIBE_GAP).await;
                }
                let gone =
                    service.is_some_and(SubscribeToShardError::is_resource_not_found_exception);
                let err = self.read_error(sdk_err(&err));
                if gone {
                    self.report(err).await?;
                    return Err(Stop::Gone);
                }
                err
            }
            SubscribeFailure::Request(reason) => self.read_error(reason),
        };
        self.report(err).await?;
        self.failed()?;
        self.pause_until(Instant::now() + FAILURE_PAUSE).await
    }

    /// Counts a failed subscription, and gives up after too many in a row.
    fn failed(&mut self) -> Result<(), Stop> {
        self.failures += 1;
        if self.failures > MAX_FAILURES {
            return Err(Stop::GaveUp);
        }
        Ok(())
    }

    /// Reads one subscription's events until it ends, a seek arrives or the reader stops.
    async fn session(
        &mut self,
        output: SubscribeToShardOutput,
        epoch: u64,
        position: &mut ShardStart,
    ) -> Result<Session, Stop> {
        let mut events = output.event_stream;
        let subscription = self.subscription;
        let out = &subscription.out;
        loop {
            let renew_at = self.renew_at;
            let woke = tokio::select! {
                biased;
                () = out.closed() => return Err(Stop::Closed),
                Some(seek) = self.seeks.recv() => return Ok(Session::Seek(seek)),
                () = sleep_until(renew_at) => None,
                // Cancel-safe: the receiver keeps every byte it has read in itself, and the only
                // await inside it is the body's next frame.
                event = events.recv() => Some(event),
            };
            let Some(event) = woke else {
                self.renew().await?;
                continue;
            };
            match event {
                Ok(Some(SubscribeToShardEventStream::SubscribeToShardEvent(event))) => {
                    self.failures = 0;
                    if self.deliver(event, epoch, position).await? {
                        return Err(self.finish().await);
                    }
                }
                // An event type this SDK does not know carries nothing the reader needs.
                Ok(Some(_)) => {}
                Ok(None) => return Ok(Session::Ended),
                Err(err) => {
                    let gone = err.as_service_error().is_some_and(
                        SubscribeToShardEventStreamError::is_resource_not_found_exception,
                    );
                    if gone {
                        let err = self.read_error(sdk_err(&err));
                        self.report(err).await?;
                        return Err(Stop::Gone);
                    }
                    tracing::warn!(
                        stream = self.stream(),
                        shard = self.shard(),
                        error = %DisplayErrorContext(&err),
                        "the fan-out subscription broke; subscribing again from where it stopped",
                    );
                    self.failed()?;
                    return Ok(Session::Ended);
                }
            }
        }
    }

    /// Hands one event's records to the subscription and moves the position past them. `true`
    /// when the event is the last one of a closed shard.
    async fn deliver(
        &mut self,
        mut event: SubscribeToShardEvent,
        epoch: u64,
        position: &mut ShardStart,
    ) -> Result<bool, Stop> {
        // The records and the continuation are moved out of the event: each delivery keeps the
        // data the SDK decoded rather than a copy of it.
        for record in mem::take(&mut event.records) {
            self.forward(record, epoch).await?;
        }
        let continuation = mem::take(&mut event.continuation_sequence_number);
        // The last event of a closed shard has no continuation; it names the shard's children,
        // which the coordinator starts on its next listing once this end is checkpointed.
        if continuation.is_empty() {
            return Ok(true);
        }
        if continuation != NO_CONTINUATION {
            *position = ShardStart::After(continuation);
        }
        Ok(false)
    }

    /// One record, the way the polling reader hands it out.
    async fn forward(&mut self, record: Record, epoch: u64) -> Result<(), Stop> {
        if self.reading.rewind.is_none() {
            // Opened at the tip: the first record read is where it started.
            self.reading.rewind = Some(ShardStart::At(record.sequence_number().to_owned()));
        }
        if self.reading.unrecorded {
            // Recorded before the record is handed out: an owner that takes the shard over after
            // this point opens at this record, not at its own start.
            match self
                .subscription
                .store
                .record_opened_at(
                    self.lease,
                    &self.subscription.owner,
                    record.sequence_number(),
                )
                .await
            {
                Ok(true) => self.reading.unrecorded = false,
                Ok(false) | Err(_) => return Err(Stop::Fenced),
            }
        }
        let data = record.data.as_ref();
        if data.len() > 4 && data[0..4] == KPL_MAGIC {
            let refused = Err(KinesisError::AggregatedRecord {
                shard: self.shard().to_owned(),
            });
            return self.send(Stamped::live(epoch, self.gate, refused)).await;
        }
        let settlement = SettleVia::Checkpoint(Settlement {
            tracker: Arc::clone(&self.tracker),
            index: self.tracker.deliver(record.sequence_number()),
            store: Arc::clone(&self.subscription.store),
            lease: Arc::clone(self.lease),
            owner: Arc::clone(&self.subscription.owner),
            epoch,
            gate: Arc::clone(self.gate),
        });
        let message = Received {
            sequence: Arc::from(record.sequence_number.as_str()),
            data: record.data.into_inner(),
            // The service stamps every record with the key it was put under; the SDK's model
            // only types the field as optional.
            partition_key: record.partition_key.unwrap_or_default(),
            seeker: self.seeker.clone(),
            settlement,
        };
        self.send(Stamped::live(epoch, self.gate, Ok(message)))
            .await
    }

    /// Puts one item into the delivery channel, renewing the lease while the channel is full.
    async fn send(&mut self, item: Stamped) -> Result<(), Stop> {
        loop {
            let renew_at = self.renew_at;
            // `reserve` is cancel-safe where `send` is not: a cancelled send would lose the item.
            let reserved = tokio::select! {
                biased;
                permit = self.subscription.out.reserve() => Some(permit),
                () = sleep_until(renew_at) => None,
            };
            match reserved {
                Some(Ok(permit)) => {
                    permit.send(item);
                    return Ok(());
                }
                Some(Err(_)) => return Err(Stop::Closed),
                None => self.renew().await?,
            }
        }
    }

    /// Reports an error on the subscription's stream.
    async fn report(&mut self, err: KinesisError) -> Result<(), Stop> {
        self.send(Stamped::unstamped(Err(err))).await
    }

    fn read_error(&self, source: Box<dyn std::error::Error + Send + Sync>) -> KinesisError {
        KinesisError::Read {
            stream: self.stream().to_owned(),
            shard: self.shard().to_owned(),
            source,
        }
    }

    /// Renews the lease: the one place this reader does, so a renewal shared with the polling
    /// reader can take its place.
    async fn renew(&mut self) -> Result<(), Stop> {
        match self
            .subscription
            .store
            .renew(self.lease, &self.subscription.owner, LEASE_TTL)
            .await
        {
            Ok(true) => {
                self.renew_at = Instant::now() + RENEW_EVERY;
                Ok(())
            }
            // Fenced, or the store cannot say: stop without checkpointing. The new owner reads
            // the shard again from the last checkpoint, which at-least-once permits.
            Ok(false) | Err(_) => Err(Stop::Fenced),
        }
    }

    /// Waits until `until`, renewing the lease on the way, unless the subscription is dropped.
    async fn pause_until(&mut self, until: Instant) -> Result<(), Stop> {
        loop {
            let renew_at = self.renew_at;
            let renew = tokio::select! {
                biased;
                () = self.subscription.out.closed() => return Err(Stop::Closed),
                () = sleep_until(until) => return Ok(()),
                () = sleep_until(renew_at) => true,
            };
            if renew {
                self.renew().await?;
            }
        }
    }

    /// At the end of a closed shard: waits until every record settles, then checkpoints the end
    /// so the coordinator starts the shard's children.
    async fn finish(&mut self) -> Stop {
        while !self.tracker.drained() {
            if let Err(stop) = self.pause_until(Instant::now() + DRAIN_CHECK).await {
                return stop;
            }
        }
        let (store, owner) = (&self.subscription.store, &self.subscription.owner);
        let _ = store.checkpoint(self.lease, owner, SHARD_END).await;
        let _ = store.release(self.lease, owner).await;
        Stop::Finished
    }

    /// Hands the shard back as `stop` requires, and says where its next reader opens.
    async fn stopped(self, stop: Stop) -> Option<ShardStart> {
        let (store, owner) = (&self.subscription.store, &self.subscription.owner);
        match stop {
            Stop::Closed | Stop::Gone => {
                let _ = store.release(self.lease, owner).await;
                None
            }
            Stop::GaveUp => {
                let _ = store.release(self.lease, owner).await;
                // Its next reader would otherwise open at the tip and skip what this one read and
                // left unsettled.
                self.reading.rewind
            }
            Stop::Fenced => self.reading.rewind,
            Stop::Finished => None,
        }
    }
}

/// Why a subscription did not open.
enum SubscribeFailure {
    /// The request could not be formed.
    Request(Box<dyn std::error::Error + Send + Sync>),
    /// The service or the transport refused it.
    Service(Box<SdkError<SubscribeToShardError, HttpResponse>>),
}

/// A cursor as the starting position of a subscription: the one-to-one twin of the iterator
/// types the polling reader asks for.
fn starting_position(
    start: &ShardStart,
) -> Result<StartingPosition, Box<dyn std::error::Error + Send + Sync>> {
    let builder = StartingPosition::builder();
    let builder = match start {
        ShardStart::Stream(StreamStart::Latest) => builder.r#type(ShardIteratorType::Latest),
        ShardStart::Stream(StreamStart::Horizon) => builder.r#type(ShardIteratorType::TrimHorizon),
        ShardStart::Stream(StreamStart::Timestamp(millis)) => builder
            .r#type(ShardIteratorType::AtTimestamp)
            .timestamp(DateTime::from_millis(
                i64::try_from(*millis).unwrap_or(i64::MAX),
            )),
        ShardStart::At(sequence) => builder
            .r#type(ShardIteratorType::AtSequenceNumber)
            .sequence_number(sequence),
        ShardStart::After(sequence) => builder
            .r#type(ShardIteratorType::AfterSequenceNumber)
            .sequence_number(sequence),
    };
    Ok(builder.build()?)
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicI32, AtomicUsize};

    use aws_config::{BehaviorVersion, SdkConfig};
    use aws_smithy_http_client::test_util::{ReplayEvent, StaticReplayClient};
    use futures::future::BoxFuture;
    use ruststream::{IncomingMessage, Settle};
    use tokio::runtime::Handle;
    use tokio::task::JoinHandle;

    use super::*;
    use crate::broker::Core;
    use crate::clients::{Overrides, RuntimeClients};
    use crate::envelope::NoOp;
    use crate::fan_out::recordings::{
        Frame, refused, replay_client, starting_positions, subscription,
    };
    use crate::lease::{LeaseError, LeaseState, LeaseStore, MemoryLeaseStore};
    use crate::message::KinesisMessage;
    use crate::stream::KinesisStream;
    use crate::subscriber::{SeekState, ShardReader};

    const OWNER: &str = "instance-a";
    const SHARD: &str = "shardId-000000000000";

    /// A lease store that counts the renewals and the releases a reader makes.
    #[derive(Debug, Default)]
    struct Counted {
        inner: MemoryLeaseStore,
        renewals: AtomicUsize,
        releases: AtomicUsize,
    }

    impl LeaseStore for Counted {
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
            self.renewals.fetch_add(1, Ordering::Relaxed);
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
            self.releases.fetch_add(1, Ordering::Relaxed);
            self.inner.release(key, owner)
        }
    }

    /// One fan-out reader on one leased shard, answered by recorded responses.
    struct Reader {
        replay: StaticReplayClient,
        store: Arc<Counted>,
        key: Arc<LeaseKey>,
        deliveries: mpsc::Receiver<Stamped>,
        gate: Arc<AtomicU64>,
        seeks: mpsc::UnboundedSender<ShardSeek>,
        task: JoinHandle<Option<ShardStart>>,
    }

    impl Reader {
        /// Starts the reader with a delivery channel of `capacity`, on a shard opened at the tip.
        async fn start(responses: Vec<ReplayEvent>, capacity: usize) -> Self {
            let replay = StaticReplayClient::new(responses);
            let store = Arc::new(Counted::default());
            let key = Arc::new(LeaseKey::new(Arc::from("orders"), SHARD));
            assert!(
                store
                    .acquire(&key, OWNER, LEASE_TTL)
                    .await
                    .expect("the store answers"),
                "the reader holds its shard's lease"
            );
            let config = SdkConfig::builder()
                .behavior_version(BehaviorVersion::latest())
                .build();
            let runtime = Handle::current();
            let core = Arc::new(Core {
                client: RuntimeClients::homed(config, Overrides::default(), &runtime),
                store: Arc::clone(&store) as Arc<dyn LeaseStore>,
                owner: OWNER.to_owned(),
                closed: false.into(),
                runtime: runtime.clone(),
            });
            let fan_out = FanOutReader::new(
                replay_client(replay.clone()),
                "arn:aws:kinesis:us-east-1:000000000000:stream/orders/consumer/billing:1".into(),
            );
            let (out, deliveries) = mpsc::channel(capacity);
            let subscription = Arc::new(Subscription {
                runtime,
                client: replay_client(replay.clone()),
                store: Arc::clone(&store) as Arc<dyn LeaseStore>,
                owner: Arc::from(OWNER),
                descriptor: KinesisStream::new("orders"),
                out,
                bus: Arc::new(SeekState::new(core)),
                limit: Arc::new(AtomicI32::new(1000)),
                reader: ShardReader::FanOut(fan_out.clone()),
            });
            let gate = Arc::new(AtomicU64::new(0));
            let (seeks, seek_rx) = mpsc::unbounded_channel();
            let task = tokio::spawn(read_shard(
                fan_out,
                subscription,
                Arc::clone(&key),
                Arc::clone(&gate),
                seek_rx,
                Lineage::Opens,
                None,
                None,
            ));
            Self {
                replay,
                store,
                key,
                deliveries,
                gate,
                seeks,
                task,
            }
        }

        /// The next delivery's data, which the test acknowledges.
        async fn next(&mut self) -> Stamped {
            tokio::time::timeout(Duration::from_secs(600), self.deliveries.recv())
                .await
                .expect("a delivery arrives within ten minutes")
                .expect("the delivery channel is open")
        }

        async fn ack_next(&mut self) -> Vec<u8> {
            let stamped = self.next().await;
            let received = stamped.item.expect("a record, not an error");
            let message = KinesisMessage::open(received, NoOp);
            let data = message.payload().to_vec();
            message.ack().await.expect("the ack checkpoints");
            data
        }

        /// What the reader returned, which a reader stuck in a loop never does: the clock is
        /// paused, so the bound costs no wall time.
        async fn finished(&mut self) -> Option<ShardStart> {
            tokio::time::timeout(Duration::from_secs(600), &mut self.task)
                .await
                .expect("the reader ends within ten minutes")
                .expect("the reader does not panic")
        }

        async fn checkpoint(&self) -> Option<String> {
            self.store
                .read(&self.key)
                .await
                .expect("the store answers")
                .checkpoint
        }

        fn releases(&self) -> usize {
            self.store.releases.load(Ordering::Relaxed)
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_subscription_the_service_ends_is_renewed_after_its_continuation() {
        let started = Instant::now();
        let mut reader = Reader::start(
            vec![
                subscription(&[Frame::Event(&[("101", "a")], Some("101"))]),
                subscription(&[Frame::Event(&[("102", "b")], None)]),
            ],
            8,
        )
        .await;
        assert_eq!(reader.ack_next().await, b"a");
        assert_eq!(reader.ack_next().await, b"b");
        assert_eq!(reader.finished().await, None);
        assert_eq!(
            starting_positions(&reader.replay),
            ["LATEST", "AFTER_SEQUENCE_NUMBER 101"]
        );
        assert!(
            started.elapsed() >= RESUBSCRIBE_GAP,
            "a second subscription waits five seconds after the first: {:?}",
            started.elapsed()
        );
    }

    #[tokio::test(start_paused = true)]
    async fn the_last_event_of_a_closed_shard_checkpoints_its_end_once_its_records_settle() {
        let mut reader = Reader::start(
            vec![subscription(&[Frame::Event(&[("101", "a")], None)])],
            8,
        )
        .await;
        let stamped = reader.next().await;
        tokio::time::sleep(Duration::from_secs(30)).await;
        assert_eq!(
            reader.checkpoint().await,
            None,
            "the end waits for the record"
        );
        let message = KinesisMessage::open(stamped.item.expect("a record"), NoOp);
        message.ack().await.expect("the ack checkpoints");
        assert_eq!(reader.finished().await, None);
        assert_eq!(reader.checkpoint().await.as_deref(), Some(SHARD_END));
        assert_eq!(
            reader.releases(),
            1,
            "the finished shard's lease is handed back"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_subscription_refused_as_in_use_waits_five_seconds_before_the_next() {
        let started = Instant::now();
        let mut reader = Reader::start(
            vec![
                refused("ResourceInUseException"),
                subscription(&[Frame::Event(&[], None)]),
            ],
            8,
        )
        .await;
        assert_eq!(reader.finished().await, None);
        assert_eq!(starting_positions(&reader.replay), ["LATEST", "LATEST"]);
        assert_eq!(started.elapsed(), RESUBSCRIBE_GAP);
    }

    #[tokio::test(start_paused = true)]
    async fn a_subscription_refused_for_the_limit_waits_one_second() {
        let started = Instant::now();
        let mut reader = Reader::start(
            vec![
                refused("LimitExceededException"),
                subscription(&[Frame::Event(&[], None)]),
            ],
            8,
        )
        .await;
        assert_eq!(reader.finished().await, None);
        assert_eq!(started.elapsed(), LIMIT_PAUSE);
        assert!(
            reader.deliveries.try_recv().is_err(),
            "a limit is waited out, not reported"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn an_error_event_resubscribes_from_the_last_continuation() {
        let mut reader = Reader::start(
            vec![
                subscription(&[
                    Frame::Event(&[("101", "a")], Some("101")),
                    Frame::Exception("InternalFailureException"),
                ]),
                subscription(&[Frame::Event(&[], None)]),
            ],
            8,
        )
        .await;
        assert_eq!(reader.ack_next().await, b"a");
        assert_eq!(reader.finished().await, None);
        assert_eq!(
            starting_positions(&reader.replay),
            ["LATEST", "AFTER_SEQUENCE_NUMBER 101"]
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_deleted_stream_or_consumer_is_reported_and_the_lease_released() {
        let mut reader = Reader::start(vec![refused("ResourceNotFoundException")], 8).await;
        let reported = reader
            .deliveries
            .recv()
            .await
            .expect("the error is reported");
        assert!(
            matches!(reported.item, Err(KinesisError::Read { .. })),
            "a read error naming the stream and the shard"
        );
        assert_eq!(reader.finished().await, None);
        assert_eq!(reader.releases(), 1);
        assert_eq!(
            starting_positions(&reader.replay).len(),
            1,
            "a stream or a consumer that is gone is not subscribed to again"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_tip_that_reported_no_record_is_subscribed_at_the_tip_again() {
        let mut reader = Reader::start(
            vec![
                subscription(&[Frame::Event(&[], Some(NO_CONTINUATION))]),
                subscription(&[Frame::Event(&[], None)]),
            ],
            8,
        )
        .await;
        assert_eq!(reader.finished().await, None);
        assert_eq!(starting_positions(&reader.replay), ["LATEST", "LATEST"]);
    }

    #[tokio::test(start_paused = true)]
    async fn a_seek_resubscribes_at_the_sought_position_and_lands_with_it() {
        let mut reader = Reader::start(
            vec![
                subscription(&[Frame::Event(&[("101", "a")], Some("101"))]),
                subscription(&[Frame::Event(&[("100", "z")], None)]),
            ],
            8,
        )
        .await;
        assert_eq!(reader.ack_next().await, b"a");
        reader.gate.fetch_add(1, Ordering::Release);
        let (done, landed) = oneshot::channel();
        reader
            .seeks
            .send(ShardSeek {
                start: ShardStart::Stream(StreamStart::Horizon),
                done,
            })
            .expect("the reader takes seeks");
        landed
            .await
            .expect("the seek is answered")
            .expect("the seek lands");
        assert_eq!(reader.ack_next().await, b"z");
        assert_eq!(reader.finished().await, None);
        assert_eq!(
            starting_positions(&reader.replay),
            ["LATEST", "TRIM_HORIZON"]
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_reader_held_up_by_a_full_channel_keeps_its_lease() {
        let mut reader = Reader::start(
            vec![subscription(&[Frame::Event(
                &[("101", "a"), ("102", "b"), ("103", "c")],
                None,
            )])],
            1,
        )
        .await;
        // Nothing takes a delivery for three lease lifetimes.
        tokio::time::sleep(3 * LEASE_TTL).await;
        assert!(
            reader.store.renewals.load(Ordering::Relaxed) >= 9,
            "renewed every three seconds while waiting: {}",
            reader.store.renewals.load(Ordering::Relaxed)
        );
        for expected in [b"a", b"b", b"c"] {
            assert_eq!(reader.ack_next().await, expected);
        }
        assert_eq!(reader.finished().await, None);
    }
}
