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

use crate::cursor::{Lineage, PassedOver, Reading, Reopened, ShardStart, StreamStart, rewind_to};
use crate::error::{KinesisError, sdk_err};
use crate::hold::{Hold, Polled};
use crate::lease::{LeaseKey, SHARD_END};
use crate::message::{KPL_MAGIC, Received, SettleVia, Settlement};
use crate::renewal::{Halt, LeaseKeeper, Lost};
use crate::reposition::{Moved, Seeks};
use crate::subscriber::{
    Answer, KinesisSeeker, Opening, SeekBus, ShardSeek, Stamped, Subscription, lease_error,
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
/// How often a waiting reader asks its lease keeper whether the lease is due for renewal.
const RENEW_CHECK: Duration = Duration::from_secs(1);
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
    /// A granted seek asks for another position.
    Seek(Moved),
    /// The shard waits for its parents before it is read.
    Waits,
}

/// What ended a wait for the next event.
enum Woke<Event> {
    Seek(ShardSeek),
    Renew,
    Event(Event),
}

/// What one event left to do.
enum Delivered {
    /// The shard goes on.
    More,
    /// It was the last event of a closed shard.
    End,
    /// A seek was granted with records of the event still to hand out.
    Moved(Moved),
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
    commands: mpsc::UnboundedReceiver<ShardSeek>,
    opening: Opening,
) -> Option<Reading> {
    let Opening {
        lineage,
        rewind,
        from,
        hold,
        started,
    } = opening;
    let _registered = Registered {
        bus: Arc::clone(&subscription.bus),
        shard: Arc::clone(lease.shard_shared()),
    };
    let seeks = Seeks::new(
        &subscription.client,
        subscription.store.as_ref(),
        &lease,
        &gate,
        subscription.bus.clock(),
        commands,
    );
    let reading = rewind.unwrap_or_default();
    let mut shard = ShardRead {
        seeker: KinesisSeeker::shards(Arc::clone(&subscription.bus)),
        fan_out: &fan_out,
        subscription: &subscription,
        lease: &lease,
        gate: &gate,
        seeks,
        tracker: reading.watermark(),
        reading,
        before_landing: None,
        keeper: LeaseKeeper::new(
            subscription.store.as_ref(),
            &lease,
            &subscription.owner,
            &gate,
        ),
        renew_at: Instant::now() + RENEW_CHECK,
        hold,
        subscribed_at: None,
        failures: 0,
    };
    // The seeks waiting for the subscription that lands them.
    let landing = Vec::new();
    let parked = shard.hold.as_ref().is_some_and(Hold::parked);
    let stop = if parked {
        // It reads nothing before its turn, so it has no tip to fix.
        drop(started);
        shard.park().await
    } else {
        match shard.opening(lineage, from.clone()).await {
            Ok(Some(start)) => shard.run(start, started, landing).await,
            Ok(None) => Stop::Closed,
            Err(err) => {
                // A seek waiting for this reader is answered now, not after the report found
                // room.
                drop((started, shard.seeks));
                if from.is_some() {
                    subscription.bus.owe(lease.shard());
                }
                let _ = subscription.out.send(Stamped::unstamped(Err(err))).await;
                return Some(shard.reading);
            }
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
    seeks: Seeks<'a>,
    /// Every record carries a clone, so a handler can reposition the subscription.
    seeker: KinesisSeeker,
    tracker: Arc<Watermark>,
    reading: Reading,
    /// The reading before the first of the seeks that wait for a subscription to land them. With
    /// none opened they moved nothing, and the shard's next reader goes on from this one.
    before_landing: Option<Reading>,
    /// Renews the lease on its cadence, waits for room in the channel included.
    keeper: LeaseKeeper<'a>,
    /// When a reader waiting on something else asks the keeper next.
    renew_at: Instant,
    /// Set while the reader reads nothing of its open subscription.
    hold: Option<Hold>,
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
    async fn opening(
        &mut self,
        lineage: Lineage,
        from: Option<ShardStart>,
    ) -> Result<Option<ShardStart>, KinesisError> {
        if let Some(from) = from {
            let store = self.subscription.store.as_ref();
            self.reading = Reading {
                rewind: Some(rewind_to(&from, self.subscription.bus.clock())),
                unrecorded: true,
                passed_over: Some(PassedOver::look(store, self.lease).await),
                missed: None,
            };
            self.tracker = self.reading.watermark();
            return Ok(Some(from));
        }
        let state = self
            .subscription
            .store
            .read(self.lease)
            .await
            .map_err(|e| lease_error(self.lease, e))?;
        let installed = self.subscription.bus.installed();
        let Some(Reopened { start, recorded }) = self.reading.reopen(state, lineage, installed)
        else {
            return Ok(None);
        };
        self.reading.rewind = Some(rewind_to(&start, self.subscription.bus.clock()));
        self.reading.unrecorded = !recorded;
        Ok(Some(start))
    }

    /// The next step of a held reader.
    async fn held(&mut self) -> Result<Polled, Stop> {
        let Some(hold) = &mut self.hold else {
            return Ok(Polled::Read);
        };
        let subscription = self.subscription;
        let shard = self.lease.shard();
        let next = hold.until_polled(
            &mut self.seeks,
            &mut self.keeper,
            &subscription.bus,
            &subscription.out,
            shard,
        );
        match next.await {
            Ok(Polled::Read) => {
                self.hold = None;
                Ok(Polled::Read)
            }
            Ok(Polled::Finished) | Err(Halt::Closed) => Err(Stop::Closed),
            Ok(other) => Ok(other),
            Err(Halt::Lost) => {
                if hold.parked() {
                    hold.leave(&subscription.bus, shard, &mut self.reading);
                }
                Err(Stop::Fenced)
            }
        }
    }

    /// Waits for the reader's turn and says where it opens, a reading of its own.
    async fn turn(&mut self) -> Result<ShardStart, Stop> {
        let Some(mut hold) = self.hold.take() else {
            return Err(Stop::Closed);
        };
        let subscription = self.subscription;
        let turn = hold.turn(
            &mut self.seeks,
            &mut self.keeper,
            &subscription.bus,
            &subscription.out,
            self.lease,
        );
        match turn.await {
            Ok(start) => {
                let store = subscription.store.as_ref();
                self.reading = Reading {
                    rewind: Some(rewind_to(&start, subscription.bus.clock())),
                    unrecorded: true,
                    passed_over: Some(PassedOver::look(store, self.lease).await),
                    missed: None,
                };
                self.tracker = self.reading.watermark();
                Ok(start)
            }
            Err(Halt::Closed) => Err(Stop::Closed),
            Err(Halt::Lost) => {
                hold.leave(&subscription.bus, self.lease.shard(), &mut self.reading);
                Err(Stop::Fenced)
            }
        }
    }

    /// The whole run of a reader that waits for its turn before it subscribes.
    async fn park(&mut self) -> Stop {
        if let Err(stop) = self.held().await {
            return stop;
        }
        match self.turn().await {
            Ok(start) => self.run(start, None, Vec::new()).await,
            Err(stop) => stop,
        }
    }

    /// Subscribes, reads, and subscribes again, until something stops the reader.
    async fn run(
        &mut self,
        mut position: ShardStart,
        mut started: Option<oneshot::Sender<()>>,
        mut landing: Vec<Answer>,
    ) -> Stop {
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
        landing: &mut Vec<Answer>,
    ) -> Result<(), Stop> {
        self.take_seeks(position, landing).await;
        if let Some(at) = self.subscribed_at {
            self.pause_until(at + RESUBSCRIBE_GAP).await?;
            self.take_seeks(position, landing).await;
        }
        // Every record of this subscription is stamped with the generation it opened under, so a
        // granted seek, which bumps the gate, makes them all stale.
        let epoch = self.gate.load(Ordering::Acquire);
        let subscribed = self.subscribe(position).await;
        // The tip was asked for by this attempt. Whatever becomes of it, a later one asks from
        // that time: a second `LATEST` would skip what was published in between.
        if *position == ShardStart::Stream(StreamStart::Latest)
            && let Some(asked) = &self.reading.rewind
        {
            position.clone_from(asked);
        }
        // The position is fixed now, so a tip this shard opens at is the one `subscribe`
        // promised.
        drop(started.take());
        let output = match subscribed {
            Ok(output) => output,
            Err(err) => {
                if let Some(moved) = self.refused(err, landing).await? {
                    *position = self.reposition(moved, landing);
                }
                return Ok(());
            }
        };
        self.subscribed_at = Some(Instant::now());
        self.before_landing = None;
        for done in landing.drain(..) {
            done.send(Ok(()));
        }
        // The subscription is closed once the session returns, so none stays open while the
        // reader waits for its parents.
        match self.session(output, epoch, position).await? {
            Session::Seek(moved) => *position = self.reposition(moved, landing),
            Session::Waits => *position = self.turn().await?,
            Session::Ended => {}
        }
        Ok(())
    }

    /// Takes the seeks that arrived while no subscription was open; the last one wins.
    async fn take_seeks(&mut self, position: &mut ShardStart, landing: &mut Vec<Answer>) {
        while let Some(seek) = self.seeks.try_recv() {
            if let Some(moved) = self.seeks.apply(seek).await {
                *position = self.reposition(moved, landing);
            }
        }
    }

    /// Starts a new reading at the sought position; its seek is answered once a subscription
    /// there opens.
    fn reposition(&mut self, moved: Moved, landing: &mut Vec<Answer>) -> ShardStart {
        if let Some(hold) = &mut self.hold {
            hold.sought(&moved);
        }
        // A sought position is a reading of its own: its first record becomes the place the
        // shard's next owner opens at.
        let sought = Reading {
            rewind: Some(moved.rewind),
            unrecorded: true,
            passed_over: Some(moved.passed_over),
            missed: None,
        };
        let before = mem::replace(&mut self.reading, sought);
        self.before_landing.get_or_insert(before);
        self.tracker = self.reading.watermark();
        landing.push(moved.done);
        moved.start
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
    ///
    /// `Some` is a seek granted while a report waited for room. While `landing` holds seeks,
    /// failures are logged rather than put on the subscription's stream: the handler that would
    /// make room there is one of those waiting. The failure that stops the reader is their error,
    /// and is reported once they have it.
    async fn refused(
        &mut self,
        failure: SubscribeFailure,
        landing: &mut Vec<Answer>,
    ) -> Result<Option<Moved>, Stop> {
        let (source, gone) = match failure {
            SubscribeFailure::Service(err) => {
                // Boxed: a refusal is the cold path, and the error is large.
                let err = *err;
                let service = err.as_service_error();
                if service.is_some_and(SubscribeToShardError::is_limit_exceeded_exception) {
                    self.pause_until(Instant::now() + LIMIT_PAUSE).await?;
                    return Ok(None);
                }
                // A subscription of this consumer to this shard is still open, or was opened
                // under five seconds ago, by an instance that held the shard before: the next
                // attempt waits that out.
                if service.is_some_and(SubscribeToShardError::is_resource_in_use_exception) {
                    self.pause_until(Instant::now() + RESUBSCRIBE_GAP).await?;
                    return Ok(None);
                }
                let gone =
                    service.is_some_and(SubscribeToShardError::is_resource_not_found_exception);
                (sdk_err(&err), gone)
            }
            SubscribeFailure::Request(reason) => (reason, false),
        };
        let stop = if gone {
            Some(Stop::Gone)
        } else {
            self.failed().err()
        };
        if let Some(stop) = stop {
            let reason = source.to_string();
            for done in landing.drain(..) {
                done.send(Err(self.read_error(reason.as_str().into())));
            }
            self.report_last(source).await?;
            return Err(stop);
        }
        let err = self.read_error(source);
        let moved = if landing.is_empty() {
            self.report(err).await?
        } else {
            tracing::warn!(
                stream = self.stream(),
                shard = self.shard(),
                error = %DisplayErrorContext(&err),
                "the subscription a seek waits for did not open; trying again",
            );
            None
        };
        self.pause_until(Instant::now() + FAILURE_PAUSE).await?;
        Ok(moved)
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
            match self.held().await? {
                Polled::Seek(seek) => {
                    if let Some(moved) = self.seeks.apply(seek).await {
                        return Ok(Session::Seek(moved));
                    }
                }
                Polled::Waits => return Ok(Session::Waits),
                Polled::Read | Polled::Finished => break,
            }
        }
        loop {
            let renew_at = self.renew_at;
            let woke = tokio::select! {
                biased;
                () = out.closed() => return Err(Stop::Closed),
                seek = self.seeks.recv() => Woke::Seek(seek),
                () = sleep_until(renew_at) => Woke::Renew,
                // Cancel-safe: the receiver keeps every byte it has read in itself, and the only
                // await inside it is the body's next frame.
                event = events.recv() => Woke::Event(event),
            };
            let event = match woke {
                Woke::Event(event) => event,
                Woke::Renew => {
                    self.renew().await?;
                    continue;
                }
                // Outside the select, so nothing cancels the request that grants it. A refused
                // seek leaves this subscription open where it is.
                Woke::Seek(seek) => match self.seeks.apply(seek).await {
                    Some(moved) => return Ok(Session::Seek(moved)),
                    None => continue,
                },
            };
            match event {
                Ok(Some(SubscribeToShardEventStream::SubscribeToShardEvent(event))) => {
                    self.failures = 0;
                    match self.deliver(event, epoch, position).await? {
                        Delivered::More => {}
                        Delivered::End => return Ok(Session::Seek(self.finish().await?)),
                        Delivered::Moved(moved) => return Ok(Session::Seek(moved)),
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
                        self.report_last(sdk_err(&err)).await?;
                        return Err(Stop::Gone);
                    }
                    tracing::warn!(
                        stream = self.stream(),
                        shard = self.shard(),
                        error = %DisplayErrorContext(&err),
                        "the fan-out subscription broke; subscribing again after the last record read, \
                         or from where this reading began",
                    );
                    self.failed()?;
                    return Ok(Session::Ended);
                }
            }
        }
    }

    /// Hands one event's records to the subscription and moves the position past them. A seek
    /// granted on the way leaves the rest of the event behind.
    async fn deliver(
        &mut self,
        mut event: SubscribeToShardEvent,
        epoch: u64,
        position: &mut ShardStart,
    ) -> Result<Delivered, Stop> {
        // The records and the continuation are moved out of the event: each delivery keeps the
        // data the SDK decoded rather than a copy of it.
        for record in mem::take(&mut event.records) {
            if let Some(moved) = self.forward(record, epoch).await? {
                return Ok(Delivered::Moved(moved));
            }
        }
        let continuation = mem::take(&mut event.continuation_sequence_number);
        // The last event of a closed shard has no continuation; it names the shard's children,
        // which the coordinator starts on its next listing once this end is checkpointed.
        if continuation.is_empty() {
            return Ok(Delivered::End);
        }
        if continuation != NO_CONTINUATION {
            *position = ShardStart::After(continuation);
        }
        Ok(Delivered::More)
    }

    /// One record, the way the polling reader hands it out.
    async fn forward(&mut self, record: Record, epoch: u64) -> Result<Option<Moved>, Stop> {
        self.reading.first_record(record.sequence_number());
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

    /// Puts one item into the delivery channel, renewing the lease and serving seeks while the
    /// channel is full. `Some` is a granted seek, which drops the item.
    async fn send(&mut self, item: Stamped) -> Result<Option<Moved>, Stop> {
        let out = &self.subscription.out;
        self.seeks
            .send(&mut self.keeper, out, item)
            .await
            .map_err(|halt| match halt {
                Halt::Closed => Stop::Closed,
                Halt::Lost => Stop::Fenced,
            })
    }

    /// Reports an error on the subscription's stream.
    async fn report(&mut self, err: KinesisError) -> Result<Option<Moved>, Stop> {
        self.send(Stamped::unstamped(Err(err))).await
    }

    /// Reports what stops the reader. A seek granted while the report waits for room gets the same
    /// error: no subscription will open at its position.
    async fn report_last(
        &mut self,
        source: Box<dyn std::error::Error + Send + Sync>,
    ) -> Result<(), Stop> {
        let reason = source.to_string();
        if let Some(moved) = self.report(self.read_error(source)).await? {
            moved.done.send(Err(self.read_error(reason.into())));
        }
        Ok(())
    }

    fn read_error(&self, source: Box<dyn std::error::Error + Send + Sync>) -> KinesisError {
        KinesisError::Read {
            stream: self.stream().to_owned(),
            shard: self.shard().to_owned(),
            source,
        }
    }

    /// Renews the lease when it is due. A lost lease stops the reader without checkpointing: the
    /// keeper has moved the shard's gate, and the new owner reads from the last checkpoint.
    async fn renew(&mut self) -> Result<(), Stop> {
        self.keeper
            .renew_if_due()
            .await
            .map_err(|Lost| Stop::Fenced)?;
        self.renew_at = Instant::now() + RENEW_CHECK;
        Ok(())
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
    /// so the coordinator starts the shard's children, and stops the reader. `Ok` is a seek
    /// granted while waiting, which reads the closed shard again.
    async fn finish(&mut self) -> Result<Moved, Stop> {
        let subscription = self.subscription;
        while !self.tracker.drained() {
            let seek = tokio::select! {
                biased;
                () = subscription.out.closed() => return Err(Stop::Closed),
                seek = self.seeks.recv() => Some(seek),
                () = tokio::time::sleep(DRAIN_CHECK) => None,
            };
            if let Some(seek) = seek
                && let Some(moved) = self.seeks.apply(seek).await
            {
                return Ok(moved);
            }
            self.renew().await?;
        }
        let (store, owner) = (&subscription.store, &subscription.owner);
        let ended = store.checkpoint(self.lease, owner, SHARD_END).await;
        let _ = store.release(self.lease, owner).await;
        if matches!(ended, Ok(true)) {
            subscription.bus.shard_ended(self.lease.shard());
        }
        Err(Stop::Finished)
    }

    /// Hands the shard back as `stop` requires, and says where its next reader opens.
    async fn stopped(self, stop: Stop) -> Option<Reading> {
        let reading = self.before_landing.unwrap_or(self.reading);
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
                Some(reading)
            }
            Stop::Fenced => Some(reading),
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
        ShardStart::Stream(StreamStart::Timestamp(millis)) | ShardStart::TipAsked(millis) => {
            builder
                .r#type(ShardIteratorType::AtTimestamp)
                .timestamp(DateTime::from_millis(
                    i64::try_from(*millis).unwrap_or(i64::MAX),
                ))
        }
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
    use std::sync::atomic::{AtomicBool, AtomicI32, AtomicUsize};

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
        Frame, json, refused, replay_client, starting_positions, subscription,
    };
    use crate::lease::{LeaseError, LeaseState, LeaseStore, MemoryLeaseStore};
    use crate::message::KinesisMessage;
    use crate::renewal::LEASE_TTL;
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
        /// Set, the next first record of a reading is refused as if the lease were gone.
        refuse_opening: AtomicBool,
        /// Set, the next checkpoint write is refused as if the lease were gone.
        refuse_checkpoint: AtomicBool,
        /// Set, the next renewal is refused as if the lease were gone.
        lose_lease: AtomicBool,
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
            if self.lose_lease.swap(false, Ordering::Relaxed) {
                return Box::pin(async { Ok(false) });
            }
            self.inner.renew(key, owner, ttl)
        }

        fn checkpoint<'a>(
            &'a self,
            key: &'a LeaseKey,
            owner: &'a str,
            sequence: &'a str,
        ) -> BoxFuture<'a, Result<bool, LeaseError>> {
            if self.refuse_checkpoint.swap(false, Ordering::Relaxed) {
                return Box::pin(async { Ok(false) });
            }
            self.inner.checkpoint(key, owner, sequence)
        }

        fn record_opened_at<'a>(
            &'a self,
            key: &'a LeaseKey,
            owner: &'a str,
            sequence: &'a str,
        ) -> BoxFuture<'a, Result<bool, LeaseError>> {
            if self.refuse_opening.swap(false, Ordering::Relaxed) {
                return Box::pin(async { Ok(false) });
            }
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

    /// The iterator the service hands out for a position it grants.
    fn granted() -> ReplayEvent {
        json(200, r#"{"ShardIterator":"at-the-sought-position"}"#)
    }

    /// One fan-out reader on one leased shard, answered by recorded responses.
    struct Reader {
        replay: StaticReplayClient,
        store: Arc<Counted>,
        key: Arc<LeaseKey>,
        deliveries: mpsc::Receiver<Stamped>,
        seeks: mpsc::UnboundedSender<ShardSeek>,
        task: JoinHandle<Option<Reading>>,
    }

    impl Reader {
        /// Starts the reader with a delivery channel of `capacity`, on a shard opened at the tip.
        async fn start(responses: Vec<ReplayEvent>, capacity: usize) -> Self {
            let store = Arc::new(Counted::default());
            Self::over(store, None, None, responses, capacity).await
        }

        /// As [`Reader::start`], over `store`, with what the shard's previous reader left and
        /// the position it opens at, if it is given one.
        async fn over(
            store: Arc<Counted>,
            rewind: Option<Reading>,
            from: Option<ShardStart>,
            responses: Vec<ReplayEvent>,
            capacity: usize,
        ) -> Self {
            let opening = Opening {
                lineage: Lineage::Opens,
                rewind,
                from,
                hold: None,
                started: None,
            };
            Self::opening(store, opening, responses, capacity).await
        }

        /// A reader over `store` that takes the shard up as `opening` says.
        async fn opening(
            store: Arc<Counted>,
            opening: Opening,
            responses: Vec<ReplayEvent>,
            capacity: usize,
        ) -> Self {
            let replay = StaticReplayClient::new(responses);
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
                gate,
                seek_rx,
                opening,
            ));
            Self {
                replay,
                store,
                key,
                deliveries,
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
        async fn finished(&mut self) -> Option<Reading> {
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

    /// A store whose row for the shard holds the checkpoint of an earlier run.
    async fn run_before() -> Arc<Counted> {
        let store = Arc::new(Counted::default());
        let key = LeaseKey::new(Arc::from("orders"), SHARD);
        let minute = Duration::from_mins(1);
        assert!(store.acquire(&key, OWNER, minute).await.expect("acquire"));
        let written = store.checkpoint(&key, OWNER, "300").await;
        assert!(written.expect("checkpoint"));
        store
    }

    /// Seeks a reader to the horizon before it subscribes.
    fn seek_to_horizon(reader: &Reader) {
        let (done, _landed) = oneshot::channel();
        let start = ShardStart::Stream(StreamStart::Horizon);
        let sent = reader.seeks.send(ShardSeek {
            start,
            done: done.into(),
        });
        assert!(sent.is_ok(), "the reader takes seeks");
    }

    /// Two records up to exactly the checkpoint of the earlier run, then as many refusals as a
    /// reader takes to give up.
    fn up_to_the_old_checkpoint() -> Vec<ReplayEvent> {
        let event = Frame::Event(&[("101", "a"), ("300", "b")], Some("300"));
        let mut responses = vec![subscription(&[event])];
        responses.extend((0..=MAX_FAILURES).map(|_| refused("InternalFailureException")));
        responses
    }

    /// Where the reader after `left` asks to read.
    async fn goes_on_at(store: Arc<Counted>, left: Option<Reading>) -> Vec<String> {
        let responses = vec![subscription(&[Frame::Event(&[], None)])];
        let mut next = Reader::over(store, left, None, responses, 8).await;
        next.finished().await;
        starting_positions(&next.replay)
    }

    #[tokio::test(start_paused = true)]
    async fn a_sought_reading_that_writes_the_old_checkpoint_again_goes_on_after_it() {
        let store = run_before().await;
        let mut responses = vec![granted()];
        responses.extend(up_to_the_old_checkpoint());
        let mut first = Reader::over(Arc::clone(&store), None, None, responses, 8).await;
        seek_to_horizon(&first);
        assert_eq!(first.ack_next().await, b"a");
        assert_eq!(first.ack_next().await, b"b");
        while first.deliveries.recv().await.is_some() {}
        let left = first.finished().await;

        assert_eq!(goes_on_at(store, left).await, ["AFTER_SEQUENCE_NUMBER 300"]);
    }

    #[tokio::test(start_paused = true)]
    async fn a_started_reading_that_writes_the_old_checkpoint_again_goes_on_after_it() {
        let store = run_before().await;
        let start = Some(ShardStart::Stream(StreamStart::Horizon));
        let responses = up_to_the_old_checkpoint();
        let mut first = Reader::over(Arc::clone(&store), None, start, responses, 8).await;
        first.ack_next().await;
        first.ack_next().await;
        while first.deliveries.recv().await.is_some() {}
        let left = first.finished().await;

        assert_eq!(goes_on_at(store, left).await, ["AFTER_SEQUENCE_NUMBER 300"]);
    }

    #[tokio::test(start_paused = true)]
    async fn a_reading_that_wrote_the_old_checkpoint_keeps_it_after_a_lost_lease() {
        let store = run_before().await;
        let event = Frame::Event(&[("101", "a"), ("300", "b")], Some("300"));
        let mut responses = vec![granted(), subscription(&[event])];
        responses.extend((0..3).map(|_| subscription(&[Frame::Event(&[], Some("300"))])));
        let mut first = Reader::over(Arc::clone(&store), None, None, responses, 8).await;
        seek_to_horizon(&first);
        first.ack_next().await;
        first.ack_next().await;
        store.lose_lease.store(true, Ordering::Relaxed);
        let left = first.finished().await;

        assert_eq!(goes_on_at(store, left).await, ["AFTER_SEQUENCE_NUMBER 300"]);
    }

    #[tokio::test(start_paused = true)]
    async fn a_refused_checkpoint_leaves_the_next_reader_at_the_position() {
        let store = run_before().await;
        store.refuse_checkpoint.store(true, Ordering::Relaxed);
        let mut responses = vec![granted()];
        responses.extend(up_to_the_old_checkpoint());
        let mut first = Reader::over(Arc::clone(&store), None, None, responses, 8).await;
        seek_to_horizon(&first);
        first.ack_next().await;
        while first.deliveries.recv().await.is_some() {}
        let left = first.finished().await;

        assert_eq!(goes_on_at(store, left).await, ["TRIM_HORIZON"]);
    }

    #[tokio::test(start_paused = true)]
    async fn the_reader_after_one_that_gave_up_keeps_the_position() {
        let store = run_before().await;
        // The seek lands, and the subscription ends before it brings a record.
        let mut responses = vec![granted(), subscription(&[])];
        responses.extend((0..=MAX_FAILURES).map(|_| refused("InternalFailureException")));
        let mut first = Reader::over(Arc::clone(&store), None, None, responses, 8).await;
        seek_to_horizon(&first);
        while first.deliveries.recv().await.is_some() {}
        let left = first.finished().await;

        let responses = vec![subscription(&[Frame::Event(&[], None)])];
        let mut next = Reader::over(store, left, None, responses, 8).await;
        next.finished().await;

        assert_eq!(starting_positions(&next.replay), ["TRIM_HORIZON"]);
    }

    #[tokio::test(start_paused = true)]
    async fn the_reader_after_one_given_a_start_keeps_it() {
        let store = run_before().await;
        let responses: Vec<_> = (0..=MAX_FAILURES)
            .map(|_| refused("InternalFailureException"))
            .collect();
        let start = Some(ShardStart::Stream(StreamStart::Horizon));
        let mut first = Reader::over(Arc::clone(&store), None, start, responses, 8).await;
        while first.deliveries.recv().await.is_some() {}
        let left = first.finished().await;

        let responses = vec![subscription(&[Frame::Event(&[], None)])];
        let mut next = Reader::over(store, left, None, responses, 8).await;
        next.finished().await;

        assert_eq!(starting_positions(&next.replay), ["TRIM_HORIZON"]);
    }

    #[tokio::test(start_paused = true)]
    async fn the_reader_after_one_that_lost_its_lease_keeps_the_position() {
        let store = run_before().await;
        store.refuse_opening.store(true, Ordering::Relaxed);
        let responses = vec![
            granted(),
            subscription(&[Frame::Event(&[("101", "a")], Some("101"))]),
        ];
        let mut first = Reader::over(Arc::clone(&store), None, None, responses, 8).await;
        seek_to_horizon(&first);
        let left = first.finished().await;

        let responses = vec![subscription(&[Frame::Event(&[], None)])];
        let mut next = Reader::over(store, left, None, responses, 8).await;
        next.finished().await;

        assert_eq!(starting_positions(&next.replay), ["TRIM_HORIZON"]);
    }

    /// A reader that waits for its turn is sought to a record behind the checkpoint of an earlier
    /// run, and loses its lease before the turn comes.
    #[tokio::test(start_paused = true)]
    async fn the_reader_after_one_that_lost_its_lease_in_the_wait_keeps_a_sought_record() {
        let store = run_before().await;
        let opening = Opening {
            lineage: Lineage::Continues,
            rewind: None,
            from: None,
            hold: Some(Hold::new(Vec::new(), false, true)),
            started: None,
        };
        let mut first = Reader::opening(Arc::clone(&store), opening, vec![granted()], 8).await;
        let (done, landed) = oneshot::channel();
        let start = ShardStart::At("101".to_owned());
        let sent = first.seeks.send(ShardSeek {
            start,
            done: done.into(),
        });
        assert!(sent.is_ok(), "the reader takes seeks");
        let answer = landed.await.expect("the seek is answered");
        answer.expect("the record is granted");
        store.lose_lease.store(true, Ordering::Relaxed);
        let left = first.finished().await;

        assert_eq!(goes_on_at(store, left).await, ["AT_SEQUENCE_NUMBER 101"]);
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
        assert!(reader.finished().await.is_none());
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
        assert!(reader.finished().await.is_none());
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
        assert!(reader.finished().await.is_none());
        assert_eq!(
            starting_positions(&reader.replay),
            ["LATEST", "AT_TIMESTAMP"]
        );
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
        assert!(reader.finished().await.is_none());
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
        assert!(reader.finished().await.is_none());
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
        assert!(reader.finished().await.is_none());
        assert_eq!(reader.releases(), 1);
        assert_eq!(
            starting_positions(&reader.replay).len(),
            1,
            "a stream or a consumer that is gone is not subscribed to again"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_tip_that_reported_no_record_is_subscribed_again_from_when_it_was_asked_for() {
        let mut reader = Reader::start(
            vec![
                subscription(&[Frame::Event(&[], Some(NO_CONTINUATION))]),
                subscription(&[Frame::Event(&[], None)]),
            ],
            8,
        )
        .await;
        assert!(reader.finished().await.is_none());
        assert_eq!(
            starting_positions(&reader.replay),
            ["LATEST", "AT_TIMESTAMP"]
        );
    }

    /// A closed shard waits for its records to settle, and a seek made meanwhile, from the
    /// handler of one of them, has to be taken: that record settles only after it.
    #[tokio::test(start_paused = true)]
    async fn a_seek_lands_while_a_closed_shard_drains() {
        let mut reader = Reader::start(
            vec![
                subscription(&[Frame::Event(&[("101", "a")], None)]),
                granted(),
                subscription(&[Frame::Event(&[("101", "a")], None)]),
            ],
            8,
        )
        .await;
        // Held, as the handler that seeks holds its own delivery.
        let _held = reader.next().await;
        tokio::time::sleep(Duration::from_secs(1)).await;

        let (done, landed) = oneshot::channel();
        reader
            .seeks
            .send(ShardSeek {
                start: ShardStart::Stream(StreamStart::Horizon),
                done: done.into(),
            })
            .expect("the reader takes seeks");
        let answered = tokio::time::timeout(Duration::from_secs(600), landed).await;
        assert!(
            matches!(answered, Ok(Ok(Ok(())))),
            "the seek has not landed within ten minutes; the lease was renewed {} times",
            reader.store.renewals.load(Ordering::Relaxed),
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_seek_resubscribes_at_the_sought_position_and_lands_with_it() {
        let mut reader = Reader::start(
            vec![
                subscription(&[Frame::Event(&[("101", "a")], Some("101"))]),
                granted(),
                subscription(&[Frame::Event(&[("100", "z")], None)]),
            ],
            8,
        )
        .await;
        assert_eq!(reader.ack_next().await, b"a");
        let (done, landed) = oneshot::channel();
        reader
            .seeks
            .send(ShardSeek {
                start: ShardStart::Stream(StreamStart::Horizon),
                done: done.into(),
            })
            .expect("the reader takes seeks");
        landed
            .await
            .expect("the seek is answered")
            .expect("the seek lands");
        assert_eq!(reader.ack_next().await, b"z");
        assert!(reader.finished().await.is_none());
        assert_eq!(
            starting_positions(&reader.replay),
            ["LATEST", "TRIM_HORIZON"]
        );
    }

    /// While a seek waits for its subscription, nothing takes a delivery: the handler that would
    /// is the one waiting. A subscription that fails meanwhile is retried without a report that
    /// would wait for room.
    #[tokio::test(start_paused = true)]
    async fn a_seek_lands_after_a_failed_subscription_with_the_channel_full() {
        let reader = Reader::start(
            vec![
                subscription(&[Frame::Event(&[("101", "a"), ("102", "b")], Some("102"))]),
                granted(),
                refused("InternalFailureException"),
                subscription(&[Frame::Event(&[("101", "a")], None)]),
            ],
            1,
        )
        .await;
        tokio::time::sleep(Duration::from_secs(1)).await;
        let (done, landed) = oneshot::channel();
        reader
            .seeks
            .send(ShardSeek {
                start: ShardStart::Stream(StreamStart::Horizon),
                done: done.into(),
            })
            .expect("the reader takes seeks");

        let answered = tokio::time::timeout(Duration::from_secs(600), landed).await;

        assert!(
            matches!(answered, Ok(Ok(Ok(())))),
            "the seek has not landed"
        );
    }

    /// Sends a seek to the horizon and waits for its answer. An answer dropped unsent reads as
    /// success to a seek of the whole stream, so it is a failure here.
    async fn sought(reader: &Reader) -> Result<(), KinesisError> {
        let (done, landed) = oneshot::channel();
        reader
            .seeks
            .send(ShardSeek {
                start: ShardStart::Stream(StreamStart::Horizon),
                done: done.into(),
            })
            .expect("the reader takes seeks");
        tokio::time::timeout(Duration::from_secs(600), landed)
            .await
            .expect("the seek is answered within ten minutes")
            .expect("the seek is answered, not dropped")
    }

    /// The reader hands the shard back without a subscription at the sought position: the seek
    /// moved nothing, and its caller has to hear so.
    #[tokio::test(start_paused = true)]
    async fn a_seek_whose_subscription_never_opens_is_an_error() {
        for (code, times) in [
            ("InternalFailureException", MAX_FAILURES as usize + 1),
            ("ResourceNotFoundException", 1),
        ] {
            let mut responses = vec![
                subscription(&[Frame::Event(&[("101", "a")], Some("101"))]),
                granted(),
            ];
            responses.extend((0..times).map(|_| refused(code)));
            let mut reader = Reader::start(responses, 8).await;
            assert_eq!(reader.ack_next().await, b"a");

            let answer = sought(&reader).await;

            assert!(matches!(answer, Err(KinesisError::Read { .. })), "{code}");
            let reported = reader.next().await;
            assert!(
                matches!(reported.item, Err(KinesisError::Read { .. })),
                "{code}: what stopped the reader is reported too"
            );
            reader.finished().await;
        }
    }

    /// The caller was told the seek failed, so the shard's next reader goes on where this one was,
    /// not at the position: at the tip it would skip what is still to be read.
    #[tokio::test(start_paused = true)]
    async fn the_reader_after_a_seek_that_never_landed_goes_on_from_the_checkpoint() {
        let store = Arc::new(Counted::default());
        let mut responses = vec![
            subscription(&[Frame::Event(&[("101", "a")], Some("101"))]),
            granted(),
        ];
        responses.extend((0..=MAX_FAILURES).map(|_| refused("InternalFailureException")));
        let mut first = Reader::over(Arc::clone(&store), None, None, responses, 8).await;
        assert_eq!(first.ack_next().await, b"a");
        let (done, landed) = oneshot::channel();
        let sent = first.seeks.send(ShardSeek {
            start: ShardStart::Stream(StreamStart::Latest),
            done: done.into(),
        });
        assert!(sent.is_ok(), "the reader takes seeks");
        let answer = landed.await.expect("the seek is answered");
        assert!(matches!(answer, Err(KinesisError::Read { .. })));
        let left = first.finished().await;

        assert_eq!(goes_on_at(store, left).await, ["AFTER_SEQUENCE_NUMBER 101"]);
    }

    /// A seek granted while the last report waits for room has no reader left to land it.
    #[tokio::test(start_paused = true)]
    async fn a_seek_taken_by_a_reader_that_stops_is_an_error() {
        let mut reader = Reader::start(
            vec![
                subscription(&[Frame::Event(&[("101", "a")], Some("101"))]),
                refused("ResourceNotFoundException"),
                granted(),
            ],
            1,
        )
        .await;
        // The first record fills the channel, and the refusal's report waits behind it.
        tokio::time::sleep(2 * RESUBSCRIBE_GAP).await;

        let answer = sought(&reader).await;

        assert!(matches!(answer, Err(KinesisError::Read { .. })));
        reader.finished().await;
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
        assert!(reader.finished().await.is_none());
    }
}
