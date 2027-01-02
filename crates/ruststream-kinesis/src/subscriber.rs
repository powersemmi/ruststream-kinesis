//! [`KinesisSubscriber`]: shard discovery, leasing, and per-shard readers.
//!
//! The substantial work of this crate: a coordinator task lists the stream's shards, gates
//! children on their parents being fully consumed, takes leases through the store, and runs
//! one reader task per owned shard; readers poll `GetRecords`, feed the shared delivery
//! channel, renew their lease between reads and while they wait for room (stopping immediately
//! when fenced, with what they queued dropped), and close their shard at `SHARD_END` once every
//! delivery has settled.

use std::collections::{HashMap, HashSet};
use std::mem;
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::Duration;

use std::sync::atomic::{AtomicBool, AtomicI32, AtomicU64, Ordering};
use std::sync::{Mutex, MutexGuard, OnceLock};

use aws_sdk_kinesis::operation::get_records::GetRecordsError;
use aws_sdk_kinesis::types::Shard;
use futures::FutureExt;
use futures::Stream;
#[cfg(feature = "testing")]
use futures::future::Either;
use futures::future::join_all;
use ruststream::{BatchStream, BatchSubscriber, BufferedSubscriber, Subscriber};
use tokio::runtime::Handle;
use tokio::sync::{mpsc, oneshot, watch};
use tokio::task::JoinHandle;
use tokio::time::Instant;

use crate::broker::Core;
use crate::claim::StreamClaim;
use crate::clock::ServerClock;
use crate::cursor::{
    Lineage, PassedOver, Reading, Reopened, ShardStart, StreamStart, iterator_at, rewind_to,
};
use crate::envelope::{Envelope, Rsk};
use crate::error::{KinesisError, sdk_err};
use crate::fan_out::reader::{self as fan_out, FanOutReader};
use crate::hold::{Hold, Polled};
#[cfg(feature = "testing")]
use crate::in_process::{LogDeliveries, LogSeeker};
use crate::lease::{LeaseError, LeaseKey, LeaseState, LeaseStore, SHARD_END};
use crate::message::{
    KPL_MAGIC, KinesisMessage, KinesisPosition, Opened, Received, SettleVia, Settlement,
};
use crate::renewal::{Halt, LEASE_TTL, LeaseKeeper};
use crate::replay;
use crate::reposition::{Moved, Seeks};
use crate::stream::KinesisStream;
use crate::track::Watermark;

/// How often the coordinator re-lists shards (splits and merges change the set over time).
const SHARD_SYNC: Duration = Duration::from_secs(10);
/// How many deliveries may sit between the readers and the consumer.
const CHANNEL_CAPACITY: usize = 64;
/// Records one `GetRecords` call asks for while the subscription delivers single messages. A
/// batch subscription replaces it with the size its mount site named.
const DEFAULT_READ_LIMIT: i32 = 1000;
/// The service's own cap on one read.
const MAX_READ_LIMIT: i32 = 10_000;
/// How long a partial batch waits for more records when its descriptor names no wait. It is short
/// next to the second the reader waits between reads of an idle shard.
pub(crate) const BATCH_FILL_WINDOW: Duration = Duration::from_millis(50);

/// A repositioning request delivered to one shard's reader.
pub(crate) struct ShardSeek {
    pub(crate) start: ShardStart,
    pub(crate) done: Answer,
}

/// The answer a seek waits for.
///
/// A reader that stops without giving it drops it, and a position of the whole stream is then left
/// to the shard's next reader. That is done here and not by the caller, who may look at the answer
/// only after the next reader has started.
pub(crate) struct Answer {
    /// Taken by the answer.
    caller: Option<oneshot::Sender<Result<(), KinesisError>>>,
    left: Option<Left>,
}

/// A position of the whole stream on its way to one shard.
struct Left {
    bus: SeekBus,
    shard: String,
    start: StreamStart,
    /// When the seek was made, which a seek to the tip opens at.
    asked: u64,
}

impl Answer {
    /// Answers the caller, who may be gone.
    pub(crate) fn send(mut self, answer: Result<(), KinesisError>) {
        if let Some(caller) = self.caller.take() {
            let _ = caller.send(answer);
        }
    }
}

impl Drop for Answer {
    fn drop(&mut self) {
        // Left before the caller sees the channel closed: the fields drop after this.
        if self.caller.is_some()
            && let Some(Left {
                bus,
                shard,
                start,
                asked,
            }) = &self.left
        {
            bus.leave(shard, *start, *asked);
        }
    }
}

/// An answer to a seek of one shard, which nobody takes up once its reader stops.
impl From<oneshot::Sender<Result<(), KinesisError>>> for Answer {
    fn from(caller: oneshot::Sender<Result<(), KinesisError>>) -> Self {
        Self {
            caller: Some(caller),
            left: None,
        }
    }
}

/// One shard's live seek surface: its reader's command channel.
pub(crate) type ShardHandle = mpsc::UnboundedSender<ShardSeek>;

/// The subscription's seek surface, shared by the seeker, the coordinator, and every reader.
pub(crate) struct SeekState {
    /// The connection the subscription reads over. A seeker outlives its broker's `shutdown`,
    /// and a seek through it then must fail rather than reposition readers on a closed
    /// connection.
    core: Arc<Core>,
    /// Set when the subscription is dropped: a seeker outlives it too, and nothing is left for a
    /// seek to move.
    dropped: AtomicBool,
    /// The readers that can be repositioned right now, by shard id.
    shards: Mutex<Shards>,
    /// The delivery generation of every shard read here. The shard's readers share it one after
    /// another, so a seek also makes stale what a reader that gave up had queued or handed out.
    gates: Mutex<HashMap<String, Arc<AtomicU64>>>,
    /// The stream-wide positions sought. A seek moves the readers that are live when it lands; a
    /// reader that starts later opens at the last position only when its shard has neither a
    /// checkpoint nor a recorded opening, so a shard taken over mid-run resumes where its previous
    /// owner stopped.
    positions: Mutex<Positions>,
    /// Set once the subscription's stream is polled: every start position has been sought by now.
    polled: watch::Sender<bool>,
    /// Set once the coordinator has decided what a start position in history reaches, which ends
    /// every [`Hold`].
    released: watch::Sender<bool>,
    /// The finished shards being read again. Until one reaches its end here it is not read, for
    /// all that its lease row says.
    replaying: Mutex<HashSet<String>>,
    /// The parents the latest listing names and no longer holds: retention removed them, so
    /// only a reader still live here has anything of theirs to hand out.
    trimmed: Mutex<HashSet<String>>,
    /// The shards the subscription's first listing held closed, each with the parents it names.
    closed_at_open: OnceLock<HashMap<String, Vec<String>>>,
    /// The shards the start position has yet to reach, as their reader stopped before it did, each
    /// with its lease row as first seen under another instance since.
    unopened: Mutex<HashMap<String, Option<LeaseState>>>,
    /// The shards sought to the tip between two readers, each with when it was.
    tipped: Mutex<HashMap<String, u64>>,
    /// The service's clock, as the shard listings tell it.
    clock: Arc<ServerClock>,
    /// The shards another instance holds, each with the seek that was the last one when it was
    /// first seen to, and its lease row then. Filled under the lock of `shards`, as a seek is
    /// installed, so a seek either finds a shard there or counts as made while it was away.
    away: Mutex<HashMap<String, (u64, LeaseState)>>,
    /// Told of every shard read to its end, which is what a waiting child waits for.
    ends: watch::Sender<()>,
}

pub(crate) type SeekBus = Arc<SeekState>;

/// The stream-wide positions of a subscription: the last one granted, or none yet, and after it
/// those whose seeks the shards have still to answer. The last of all is the subscription's.
///
/// Seeks overlap and are answered in any order, so a refused one takes out its own entry and
/// leaves the others as they are.
struct Positions {
    /// Never empty: the first is never withdrawn.
    sought: Vec<Position>,
    /// The number the next seek gets.
    next: u64,
}

#[derive(Clone, Copy)]
struct Position {
    /// Which seek it is, counted from one; zero is the subscription's opening.
    seek: u64,
    start: Option<StreamStart>,
    /// When the tip of the stream was last asked for: at the subscription's opening, then by
    /// each seek to the tip.
    tip_asked: Asked,
}

impl Positions {
    fn new() -> Self {
        Self {
            sought: vec![Position {
                seek: 0,
                start: None,
                tip_asked: Asked::Here(Instant::now()),
            }],
            next: 1,
        }
    }

    fn last(&self) -> Position {
        *self.sought.last().expect("the first position stays")
    }
}

/// When the tip was asked for.
#[derive(Debug, Clone, Copy)]
enum Asked {
    /// By this process's clock, while the service has not told its own.
    Here(Instant),
    /// By the service's clock, in milliseconds since the epoch.
    Told(u64),
}

/// The shards this instance has had a reader on, with the live reader's seek surface.
type Shards = HashMap<String, Option<ShardHandle>>;

impl SeekState {
    pub(crate) fn new(core: Arc<Core>) -> Self {
        Self {
            core,
            dropped: AtomicBool::new(false),
            shards: Mutex::default(),
            gates: Mutex::default(),
            positions: Mutex::new(Positions::new()),
            polled: watch::Sender::new(false),
            released: watch::Sender::new(false),
            replaying: Mutex::default(),
            trimmed: Mutex::default(),
            closed_at_open: OnceLock::new(),
            unopened: Mutex::default(),
            tipped: Mutex::default(),
            clock: Arc::default(),
            away: Mutex::default(),
            ends: watch::Sender::new(()),
        }
    }

    /// Whether a seek still has a subscription to move, over a connection that is still open.
    fn ensure_seekable(&self) -> Result<(), KinesisError> {
        if self.dropped.load(Ordering::Acquire) {
            return Err(KinesisError::NotConnected);
        }
        self.core.ensure_open()
    }

    fn register(&self, shard: String, handle: ShardHandle) {
        self.lock_shards().insert(shard, Some(handle));
    }

    /// The reader of `shard` stopped. The shard stays this instance's until another one is seen
    /// holding it.
    pub(crate) fn deregister(&self, shard: &str) {
        if let Some(handle) = self.lock_shards().get_mut(shard) {
            *handle = None;
        }
    }

    /// The delivery gate of `shard`, for its next reader.
    fn gate(&self, shard: &str) -> Arc<AtomicU64> {
        let mut gates = self.gates.lock().expect("seek state mutex poisoned");
        Arc::clone(gates.entry(shard.to_owned()).or_default())
    }

    fn handle(&self, shard: &str) -> Option<ShardHandle> {
        self.lock_shards().get(shard).cloned().flatten()
    }

    /// Makes `start` the subscription's position, and returns the number of its seek.
    fn install(&self, start: StreamStart) -> u64 {
        let mut positions = Self::lock(&self.positions);
        let seek = positions.next;
        positions.next += 1;
        let tip_asked = if start == StreamStart::Latest {
            Asked::Here(Instant::now())
        } else {
            positions.last().tip_asked
        };
        positions.sought.push(Position {
            seek,
            start: Some(start),
            tip_asked,
        });
        drop(positions);
        self.fix_tip_asked();
        seek
    }

    /// The position of `seek` stands: no later refusal goes back past it.
    fn grant(&self, seek: u64) {
        let mut positions = Self::lock(&self.positions);
        if let Some(at) = positions
            .sought
            .iter()
            .position(|sought| sought.seek == seek)
        {
            positions.sought.drain(..at);
        }
    }

    /// Takes the refused position of `seek` back. A seek made meanwhile keeps its own.
    fn withdraw(&self, seek: u64) {
        Self::lock(&self.positions)
            .sought
            .retain(|sought| sought.seek != seek);
    }

    /// The lease row of `shard` as first seen under another instance, if a position of the whole
    /// stream was sought while that one held it, and not refused. This instance has taken the
    /// shard again.
    fn take_sought_away(&self, shard: &str) -> Option<LeaseState> {
        let (seek, row) = Self::lock(&self.away).remove(shard)?;
        (Self::lock(&self.positions).last().seek > seek).then_some(row)
    }

    /// The service's clock, which dates every read from the tip.
    pub(crate) fn clock(&self) -> &Arc<ServerClock> {
        &self.clock
    }

    /// The service's time when the tip of the stream was last asked for.
    fn tip_asked(&self) -> u64 {
        let asked = Self::lock(&self.positions).last().tip_asked;
        match asked {
            Asked::Here(then) => self.clock.at(then),
            Asked::Told(millis) => millis,
        }
    }

    /// Fixes the time the tip was asked for once the service has told its clock. Counted back from
    /// a later answer it would come out too late by whatever this machine slept in between, as its
    /// monotonic clock stands still then.
    fn fix_tip_asked(&self) {
        if !self.clock.is_told() {
            return;
        }
        for position in &mut Self::lock(&self.positions).sought {
            if let Asked::Here(then) = position.tip_asked {
                position.tip_asked = Asked::Told(self.clock.at(then));
            }
        }
    }

    pub(crate) fn installed(&self) -> Option<StreamStart> {
        Self::lock(&self.positions).last().start
    }

    /// Marks the subscription polled.
    fn poll(&self) {
        self.polled
            .send_if_modified(|polled| !mem::replace(polled, true));
    }

    async fn until_polled(&self) {
        // The sender lives in `self`, so the wait ends by the value alone.
        let _ = self.polled.subscribe().wait_for(|polled| *polled).await;
    }

    /// Ends the holds.
    fn release(&self) {
        self.released
            .send_if_modified(|released| !mem::replace(released, true));
    }

    pub(crate) fn released(&self) -> bool {
        *self.released.borrow()
    }

    pub(crate) async fn until_released(&self) {
        let _ = self
            .released
            .subscribe()
            .wait_for(|released| *released)
            .await;
    }

    /// The installed position, when it reaches behind the tip and so into closed shards.
    pub(crate) fn history(&self) -> Option<StreamStart> {
        self.installed()
            .filter(|start| *start != StreamStart::Latest)
    }

    fn replay(&self, shards: HashSet<String>) {
        *Self::lock(&self.replaying) = shards;
    }

    /// Whether `shard` is a finished one still being read again.
    pub(crate) fn replaying(&self, shard: &str) -> bool {
        Self::lock(&self.replaying).contains(shard)
    }

    /// Takes a successful listing: a parent gone from it and not read to its end is waited for
    /// only while its reader here is live. A waiting child sees it at its next look.
    fn listed(&self, shards: &[Shard]) {
        let ids: HashSet<&str> = shards.iter().map(Shard::shard_id).collect();
        self.closed_at_open.get_or_init(|| {
            shards
                .iter()
                .filter(|shard| is_closed(shard))
                .map(|shard| (shard.shard_id().to_owned(), named_parents(shard)))
                .collect()
        });
        *Self::lock(&self.trimmed) = shards
            .iter()
            .flat_map(parent_ids)
            .filter(|parent| !ids.contains(parent))
            .map(str::to_owned)
            .collect();
        // A shard gone from the listing gets no other reader; a live one holds its gate itself.
        self.gates
            .lock()
            .expect("seek state mutex poisoned")
            .retain(|shard, _| ids.contains(shard.as_str()));
        Self::lock(&self.away).retain(|shard, _| ids.contains(shard.as_str()));
    }

    /// The parents of `shard`, if the subscription's first listing held it closed.
    fn closed_at_open(&self, shard: &str) -> Option<&[String]> {
        self.closed_at_open
            .get()
            .and_then(|closed| closed.get(shard))
            .map(Vec::as_slice)
    }

    fn is_trimmed(&self, shard: &str) -> bool {
        Self::lock(&self.trimmed).contains(shard)
    }

    /// Leaves a sought position to the next reader of `shard`, if the shard is not finished. After
    /// a seek to the tip that one goes on from the checkpoint, or without one from the time of the
    /// seek: the tip has moved on by then, and opening there would skip records.
    fn leave(&self, shard: &str, start: StreamStart, asked: u64) {
        if start == StreamStart::Latest {
            Self::lock(&self.tipped).insert(shard.to_owned(), asked);
        } else {
            self.owe(shard);
        }
        // What the stopped reader queued or handed out is stale once the seek returns.
        self.gate(shard).fetch_add(1, Ordering::Release);
    }

    /// Leaves `shard` to open at the start position, by its next reader.
    pub(crate) fn owe(&self, shard: &str) {
        self.lock_unopened().insert(shard.to_owned(), None);
    }

    /// Another instance holds `shard`, whose lease row is `row`: no seek made here finds a reader
    /// of it.
    fn held_elsewhere(&self, shard: &str, row: LeaseState) {
        {
            let mut shards = self.lock_shards();
            let seek = Self::lock(&self.positions).last().seek;
            Self::lock(&self.away)
                .entry(shard.to_owned())
                .or_insert_with(|| (seek, row.clone()));
            shards.remove(shard);
        }
        if let Some(seen) = self.lock_unopened().get_mut(shard) {
            seen.get_or_insert(row);
        }
    }

    /// Whether the start position has yet to reach `shard`, whose lease row is `row`. A row that
    /// another instance moved on says where the shard goes on instead.
    fn take_owed(&self, shard: &str, row: &LeaseState) -> bool {
        self.lock_unopened()
            .remove(shard)
            .is_some_and(|seen| seen.is_none_or(|seen| seen == *row))
    }

    /// When a seek to the tip was made while `shard` was between two readers, if one was.
    fn take_tipped(&self, shard: &str) -> Option<u64> {
        Self::lock(&self.tipped).remove(shard)
    }

    /// `shard` was read to its end.
    pub(crate) fn shard_ended(&self, shard: &str) {
        // No next reader is to come, so a later seek has nothing to leave it.
        self.lock_shards().remove(shard);
        Self::lock(&self.replaying).remove(shard);
        self.ends.send_replace(());
    }

    pub(crate) fn ends(&self) -> watch::Receiver<()> {
        self.ends.subscribe()
    }

    fn lock<Held>(mutex: &Mutex<Held>) -> MutexGuard<'_, Held> {
        mutex.lock().expect("seek state mutex poisoned")
    }

    fn lock_unopened(&self) -> MutexGuard<'_, HashMap<String, Option<LeaseState>>> {
        self.unopened.lock().expect("seek state mutex poisoned")
    }

    fn lock_shards(&self) -> MutexGuard<'_, Shards> {
        self.shards.lock().expect("seek state mutex poisoned")
    }
}

/// One channel item: the delivery (or error) plus its generation stamp. A seek the reader takes up
/// bumps the shard's gate, and items stamped under an older generation are discarded on the way
/// out.
pub(crate) struct Stamped {
    stamp: Option<(u64, Arc<AtomicU64>)>,
    pub(crate) item: Result<Received, KinesisError>,
}

impl Stamped {
    pub(crate) fn live(
        epoch: u64,
        gate: &Arc<AtomicU64>,
        item: Result<Received, KinesisError>,
    ) -> Self {
        Self {
            stamp: Some((epoch, Arc::clone(gate))),
            item,
        }
    }

    pub(crate) fn unstamped(item: Result<Received, KinesisError>) -> Self {
        Self { stamp: None, item }
    }

    fn current(&self) -> bool {
        self.stamp
            .as_ref()
            .is_none_or(|(epoch, gate)| *epoch == gate.load(Ordering::Acquire))
    }
}

/// A subscription to one Kinesis stream; yields [`KinesisMessage`]s from every owned shard.
///
/// Deliveries arrive one record at a time, because acknowledgement is a per-record checkpoint
/// against the shard's watermark, and a batch mount groups them: the size the mount site named
/// becomes the `GetRecords` limit every reader asks with, so a read never fetches more than one
/// batch's worth, and the batch itself is closed by that size or, when the shards had less to
/// give, by the descriptor's [`batch_wait`](crate::KinesisStream::batch_wait) after its first
/// record, 50 ms by default. One batch mixes records from every shard this instance
/// holds, and each record settles on its own against its shard's checkpoint.
///
/// A read the service throttles is not a delivery failure: the reader waits one
/// [`poll_interval`](crate::KinesisStream::poll_interval) and reads again from where it stopped.
///
/// A reader that loses its shard iterator, or starts again after a failure, goes on from the
/// shard's checkpoint, or without one from where its reading began. After a seek or a start
/// position the checkpoint counts once this reading has written it or another instance has moved
/// it; until then the reader goes back to where it was put, and one whose iterator expired to its
/// first unsettled record. A failure costs a redelivery, never a skipped record.
///
/// A reading at the tip that has read nothing has no record to go back to, so it goes back to the
/// time it asked for the tip. So does a shard the subscription's first pass could not open,
/// whether its lease table or the listing failed or another instance held it: it opens at the time
/// the subscription began, or of a later seek to the tip. That time is the service's: the `Date`
/// of its answer to the latest shard listing, plus what has passed here since, rounded down to the
/// second. It may be a couple of seconds early, so a record published just before the subscription
/// opened may be delivered too. A restart of the service is not a failure of this kind: a shard
/// without a checkpoint opens at the tip again, past what was published while the service was
/// down.
///
/// Dropping the subscriber stops the coordinator and every reader; unsettled records
/// redeliver from the last checkpoint when the leases are next taken.
///
/// # Examples
///
/// A handler that takes a slice consumes batches, and `batch(n)` at the mount site names the
/// size every read asks for:
///
/// ```
/// # mod demo {
/// use std::time::Duration;
///
/// use ruststream_kinesis::prelude::*;
/// use serde::Deserialize;
///
/// #[derive(Deserialize)]
/// struct Order {
///     id: u64,
/// }
///
/// #[subscriber(KinesisStream::new("orders"))]
/// async fn digest(batch: &[Order]) -> HandlerOutcome {
///     for order in batch {
///         tracing::info!(order.id, "digested");
///     }
///     HandlerOutcome::ack()
/// }
///
/// #[ruststream::app]
/// fn app() -> impl App {
///     RustStream::new(AppInfo::new("orders", "0.1.0")).with_broker(KinesisBroker::new(), |b| {
///         // The framework's word first, this crate's read settings after it.
///         b.include(
///             digest
///                 .batch(nonzero!(500))
///                 .poll_interval(Duration::from_millis(500)),
///         )
///     })
/// }
/// # }
/// # fn main() {}
/// ```
pub struct KinesisSubscriber<Env = Rsk> {
    stream: String,
    /// The live `GetRecords` limit, shared with every reader. This is how the mount site's batch
    /// size reaches the wire: [`BatchSubscriber::batches`] stores it before the first batch.
    limit: Arc<AtomicI32>,
    deliveries: BufferedSubscriber<Opened<Env>>,
    /// Given back when the subscription is dropped, so the broker may open the stream again.
    _claim: StreamClaim,
}

impl<Env> std::fmt::Debug for KinesisSubscriber<Env> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("KinesisSubscriber")
            .field("stream", &self.stream)
            .finish_non_exhaustive()
    }
}

impl<Env: Envelope> KinesisSubscriber<Env> {
    /// The stream this subscription consumes from.
    #[must_use]
    pub fn stream_name(&self) -> &str {
        &self.stream
    }

    /// Opens the subscription and returns once it reads: every shard it took on the
    /// coordinator's first pass has a reader with its starting cursor, so a record published
    /// after this returns is one the subscription reads, and a seek made now reaches the reader
    /// of the shard it names.
    pub(crate) async fn open(
        core: &Arc<Core>,
        descriptor: KinesisStream,
        claim: StreamClaim,
        envelope: Env,
    ) -> Self {
        Self::open_with(core, descriptor, claim, envelope, ShardReader::Poll).await
    }

    /// Opens the subscription with `reader` reading each shard it takes.
    pub(crate) async fn open_with(
        core: &Arc<Core>,
        descriptor: KinesisStream,
        claim: StreamClaim,
        envelope: Env,
        reader: ShardReader,
    ) -> Self {
        let (tx, rx) = mpsc::channel(CHANNEL_CAPACITY);
        let stream = descriptor.stream().to_owned();
        let batch_wait = descriptor.batch_wait_value();
        let bus: SeekBus = Arc::new(SeekState::new(Arc::clone(core)));
        let limit = Arc::new(AtomicI32::new(DEFAULT_READ_LIMIT));
        let (reading, first_pass) = oneshot::channel();
        let coordinator = coordinate(
            Arc::new(Subscription {
                runtime: core.runtime.clone(),
                // The coordinator and its readers run on the runtime `connect` ran on, whose client
                // this is.
                client: core.client.home().clone(),
                store: Arc::clone(&core.store),
                owner: Arc::from(core.owner.as_str()),
                descriptor,
                out: tx,
                bus: Arc::clone(&bus),
                limit: Arc::clone(&limit),
                reader,
            }),
            reading,
        );
        core.runtime.spawn(coordinator);
        // A coordinator that stops before its first pass drops the sender, which ends this wait
        // too; whatever stopped it is reported on the subscription's stream.
        let _ = first_pass.await;
        Self {
            stream,
            limit,
            deliveries: BufferedSubscriber::new(Opened {
                deliveries: Deliveries::Shards(ShardDeliveries { rx, bus }),
                envelope,
            })
            .max_wait(batch_wait),
            _claim: claim,
        }
    }

    /// A subscription on the in-process transport, batching on the client with the same deadline
    /// the service's subscription uses.
    #[cfg(feature = "testing")]
    pub(crate) fn in_process(
        stream: String,
        deliveries: LogDeliveries,
        claim: StreamClaim,
        envelope: Env,
        batch_wait: Duration,
    ) -> Self {
        Self {
            stream,
            limit: Arc::new(AtomicI32::new(DEFAULT_READ_LIMIT)),
            deliveries: BufferedSubscriber::new(Opened {
                deliveries: Deliveries::InProcess(deliveries),
                envelope,
            })
            .max_wait(batch_wait),
            _claim: claim,
        }
    }
}

/// One delivery at a time, from whichever transport the broker was connected to: everything
/// above it batches on the client.
///
/// Without the `testing` feature the shard readers' channel is the only variant, so the type is
/// that channel and the `match` in [`stream`](Self::stream) resolves at compile time.
pub(crate) enum Deliveries {
    Shards(ShardDeliveries),
    #[cfg(feature = "testing")]
    InProcess(LogDeliveries),
}

#[cfg(not(feature = "testing"))]
const _: () = assert!(size_of::<Deliveries>() == size_of::<ShardDeliveries>());

impl std::fmt::Debug for Deliveries {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Deliveries").finish_non_exhaustive()
    }
}

impl Deliveries {
    pub(crate) fn seeker(&self) -> KinesisSeeker {
        match self {
            Self::Shards(shards) => shards.seeker(),
            #[cfg(feature = "testing")]
            Self::InProcess(log) => log.seeker(),
        }
    }

    pub(crate) fn stream(
        &mut self,
    ) -> impl Stream<Item = Result<Received, KinesisError>> + Send + '_ {
        match self {
            #[cfg(not(feature = "testing"))]
            Self::Shards(shards) => shards.stream(),
            #[cfg(feature = "testing")]
            Self::Shards(shards) => Either::Left(shards.stream()),
            #[cfg(feature = "testing")]
            Self::InProcess(log) => Either::Right(log.stream()),
        }
    }
}

/// The subscription's raw delivery stream: the one channel every owned shard's reader feeds.
///
/// Kept apart from [`KinesisSubscriber`] so the framework's batch adapter can wrap it - the
/// adapter owns what it groups, and the public subscriber keeps its name and its stream-wide
/// surface.
pub(crate) struct ShardDeliveries {
    rx: mpsc::Receiver<Stamped>,
    bus: SeekBus,
}

impl Drop for ShardDeliveries {
    fn drop(&mut self) {
        // Runs before `rx` is dropped, so it is set by the time any reader sees the channel closed.
        self.bus.dropped.store(true, Ordering::Release);
    }
}

impl std::fmt::Debug for ShardDeliveries {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ShardDeliveries").finish_non_exhaustive()
    }
}

/// The mount site's batch size as a `GetRecords` limit.
///
/// The service caps one read at 10000 records, so a larger batch is filled from several reads or
/// closes short when the descriptor's `batch_wait` elapses: a batch carrying fewer records than the size
/// asked for is what the contract permits, one carrying more is not.
fn read_limit(size: NonZeroUsize) -> i32 {
    i32::try_from(size.get())
        .unwrap_or(MAX_READ_LIMIT)
        .min(MAX_READ_LIMIT)
}

/// Repositions a [`KinesisSubscriber`] while its stream runs; minted by
/// [`Seekable::seeker`](ruststream::Seekable::seeker).
///
/// A stream-wide position ([`KinesisPosition::Horizon`], [`Latest`](KinesisPosition::Latest),
/// [`Timestamp`](KinesisPosition::Timestamp)) moves the shards this instance holds when the seek
/// lands, including a shard whose reader is restarting. Such a reader takes up the horizon or a
/// timestamp, and after a seek to the tip goes on from the checkpoint, or without one from its last
/// reading's place, which may deliver records again and skips none. A reading at the tip that has
/// read nothing has its place in the time of the seek, or of the subscription's opening, so records
/// published after it are delivered however the reading breaks. A shard another instance has
/// taken over and read on is not moved. A shard another instance held at the seek opens, once
/// taken here, at its checkpoint, or else at the first record its last reading read, and at the
/// position only when it has neither. It also opens at the horizon or a timestamp when an earlier
/// seek had moved it here and nothing has been settled or read on since. A captured
/// [`Sequence`](KinesisPosition::Sequence) position moves the one shard it names. Either way
/// the affected shards drop their watermark bookkeeping: once the seek has returned,
/// acknowledgements of records delivered before it no longer checkpoint, and what was read before
/// it no longer reaches the handler. A position the service refuses is the call's error, and the
/// shard reads on from where it was. A stream-wide seek is not atomic: one shard may refuse while
/// the others have moved, and the call returns the error.
///
/// After the broker's `shutdown`, and after the subscription is dropped, every seek returns
/// [`KinesisError::NotConnected`].
///
/// On a broker the test harness connected in process, the same handle re-reads that transport's
/// retained log instead, so a handler that repositions its subscription is the same code in a
/// test and against the service.
///
/// # Examples
///
/// ```
/// # mod demo {
/// use ruststream_kinesis::prelude::*;
/// use serde::Deserialize;
///
/// #[derive(Deserialize)]
/// struct Job {
///     id: u64,
/// }
///
/// /// Replays the retained backlog; on the marker record it abandons the rest of it and follows
/// /// the tip instead.
/// #[subscriber(KinesisStream::new("jobs"), start_at(KinesisPosition::horizon()))]
/// async fn replay(job: &Job, Ctx(seeker): Ctx<SeekHandle>) -> HandlerOutcome {
///     if job.id == 999 && seeker.seek(KinesisPosition::latest()).await.is_err() {
///         return HandlerOutcome::retry();
///     }
///     tracing::info!(job.id, "replayed");
///     HandlerOutcome::ack()
/// }
///
/// #[ruststream::app]
/// fn app() -> impl App {
///     RustStream::new(AppInfo::new("jobs", "0.1.0")).with_broker(KinesisBroker::new(), |b| {
///         b.include(replay)
///     })
/// }
/// # }
/// # fn main() {}
/// ```
#[derive(Clone)]
pub struct KinesisSeeker {
    target: SeekTarget,
}

/// What this handle repositions. The two transports reposition different things, and an enum is
/// what keeps that from being a nullable field with only some combinations legal.
#[derive(Clone)]
enum SeekTarget {
    /// The service: one command channel per owned shard, behind a shared seek bus.
    Shards(ShardSeeker),
    /// The in-process transport: one retained log per stream.
    #[cfg(feature = "testing")]
    Log(LogSeeker),
}

#[cfg(not(feature = "testing"))]
const _: () = assert!(size_of::<SeekTarget>() == size_of::<ShardSeeker>());

impl std::fmt::Debug for KinesisSeeker {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("KinesisSeeker").finish_non_exhaustive()
    }
}

impl KinesisSeeker {
    /// Mints a handle onto one live subscription's seek surface: a reference-count bump, so the
    /// delivery path can carry one per record.
    pub(crate) fn shards(bus: SeekBus) -> Self {
        Self {
            target: SeekTarget::Shards(ShardSeeker { bus }),
        }
    }

    /// Mints a handle onto one in-process subscription's retained log.
    #[cfg(feature = "testing")]
    pub(crate) fn in_process(log: LogSeeker) -> Self {
        Self {
            target: SeekTarget::Log(log),
        }
    }
}

/// The service's half of [`KinesisSeeker`]: the shard readers a reposition is broadcast to.
#[derive(Clone)]
struct ShardSeeker {
    bus: SeekBus,
}

impl ShardSeeker {
    /// Repositions the one shard the captured position names.
    async fn seek_shard(&self, shard: String, start: ShardStart) -> Result<(), KinesisError> {
        let Some(handle) = self.bus.handle(&shard) else {
            return Err(KinesisError::Read {
                stream: String::new(),
                shard,
                source: Box::from("no live reader for this shard (not owned, or finished)"),
            });
        };
        let (done, wait) = oneshot::channel();
        handle
            .send(ShardSeek {
                start,
                done: done.into(),
            })
            .map_err(|_| KinesisError::Read {
                stream: String::new(),
                shard: shard.clone(),
                source: Box::from("the shard reader has shut down"),
            })?;
        wait.await.map_err(|_| KinesisError::Read {
            stream: String::new(),
            shard,
            source: Box::from("the shard reader has shut down"),
        })?
    }

    /// Repositions the shards this instance holds; a shard taken later with no place of its own
    /// in the lease table opens here too.
    async fn seek_stream(&self, start: StreamStart) -> Result<(), KinesisError> {
        let asked = self.bus.clock.now();
        // A block, so the guard is gone before the answers are awaited.
        let (sought, waits) = {
            let mut waits = Vec::new();
            // Held over the whole broadcast: a shard between two readers is left the position before
            // its next reader can register and ask for it.
            let shards = self.bus.lock_shards();
            // Installed before the broadcast, so a reader the coordinator starts while the seek is
            // under way, on a shard with no checkpoint, opens at the position instead of at the
            // tip.
            let sought = self.bus.install(start);
            for (shard, handle) in shards.iter() {
                let (done, wait) = oneshot::channel();
                let seek = ShardSeek {
                    start: ShardStart::Stream(start),
                    done: Answer {
                        caller: Some(done),
                        left: Some(Left {
                            bus: Arc::clone(&self.bus),
                            shard: shard.clone(),
                            start,
                            asked,
                        }),
                    },
                };
                // With no reader to take it, the seek is dropped here, which leaves the position.
                if let Some(handle) = handle {
                    let _ = handle.send(seek);
                }
                waits.push(wait);
            }
            drop(shards);
            (sought, waits)
        };
        // An unanswered seek has left its position to the shard's next reader.
        let answers = join_all(
            waits
                .into_iter()
                .map(async |wait| wait.await.unwrap_or(Ok(()))),
        )
        .await;
        // Refused by every shard, it moved nothing, and a shard opened later must not open there:
        // it would skip what the caller was told is still being read.
        if !answers.is_empty() && answers.iter().all(Result::is_err) {
            self.bus.withdraw(sought);
        } else {
            self.bus.grant(sought);
        }
        answers.into_iter().collect()
    }
}

impl ShardSeeker {
    async fn seek(&self, to: KinesisPosition) -> Result<(), KinesisError> {
        self.bus.ensure_seekable()?;
        let answer = match to {
            KinesisPosition::Horizon => self.seek_stream(StreamStart::Horizon).await,
            KinesisPosition::Latest => self.seek_stream(StreamStart::Latest).await,
            KinesisPosition::Timestamp(millis) => {
                self.seek_stream(StreamStart::Timestamp(millis)).await
            }
            KinesisPosition::Sequence { shard, sequence } => {
                self.seek_shard(shard, ShardStart::At(sequence)).await
            }
        };
        // Asked again: a reader stopping under the seek leaves it unanswered, which counts as
        // granted only while there is a next reader to come.
        self.bus.ensure_seekable()?;
        answer
    }
}

impl ruststream::Seeker for KinesisSeeker {
    type Position = KinesisPosition;
    type Error = KinesisError;

    async fn seek(&self, to: KinesisPosition) -> Result<(), KinesisError> {
        match &self.target {
            SeekTarget::Shards(shards) => shards.seek(to).await,
            // Nothing here leaves the process, so the reposition resolves without awaiting.
            #[cfg(feature = "testing")]
            SeekTarget::Log(log) => log.seek(&to),
        }
    }
}

impl ShardDeliveries {
    fn seeker(&self) -> KinesisSeeker {
        KinesisSeeker::shards(Arc::clone(&self.bus))
    }

    fn stream(&mut self) -> impl Stream<Item = Result<Received, KinesisError>> + Send + '_ {
        // Poll the channel in place rather than wrapping it in an owning stream, so `stream`
        // can be called again after the returned stream is dropped (the runtime and the
        // conformance helpers re-enter it per call). Items stamped under an older generation
        // (before a seek) are discarded here.
        self.bus.poll();
        futures::stream::poll_fn(move |cx| {
            loop {
                match self.rx.poll_recv(cx) {
                    std::task::Poll::Ready(Some(stamped)) => {
                        if stamped.current() {
                            return std::task::Poll::Ready(Some(stamped.item));
                        }
                    }
                    std::task::Poll::Ready(None) => return std::task::Poll::Ready(None),
                    std::task::Poll::Pending => return std::task::Poll::Pending,
                }
            }
        })
    }
}

/// Repositioning reaches through the batch buffer to the readers, so a batch subscription opens
/// at a chosen position and repositions from a handler exactly as a single-message one does.
impl<Env: Envelope> ruststream::Seekable for KinesisSubscriber<Env> {
    type Seeker = KinesisSeeker;

    fn seeker(&self) -> KinesisSeeker {
        ruststream::Seekable::seeker(&self.deliveries)
    }
}

impl<Env: Envelope> Subscriber for KinesisSubscriber<Env> {
    type Message = KinesisMessage<Env>;
    type Error = KinesisError;

    const DELIVERS_BATCHES: bool = true;
    const READS_HEADERS: bool = Env::CARRIES_HEADERS;

    fn stream(
        &mut self,
    ) -> impl Stream<Item = Result<KinesisMessage<Env>, KinesisError>> + Send + '_ {
        self.deliveries.stream()
    }
}

impl<Env: Envelope> BatchSubscriber for KinesisSubscriber<Env> {
    type Batch = Vec<KinesisMessage<Env>>;

    /// # Cancel safety
    ///
    /// Cancel-safe between polls: a batch being filled lives inside the returned stream and
    /// survives a cancelled poll. Dropping the stream abandons that batch's records unsettled,
    /// so the shard replays them from its checkpoint when its lease is next taken.
    fn batches(
        &mut self,
        size: NonZeroUsize,
    ) -> impl BatchStream<Self::Batch, Error = KinesisError> + Send + '_ {
        // The batch size is the read limit: from the readers' next call on, one read fetches at
        // most one batch's worth. A read already in flight under the previous limit can still
        // return more, which is why the batch itself is capped below rather than here.
        self.limit.store(read_limit(size), Ordering::Relaxed);
        self.deliveries.batches(size)
    }
}

async fn list_all_shards(
    client: &aws_sdk_kinesis::Client,
    stream: &str,
    bus: &SeekState,
) -> Result<Vec<Shard>, KinesisError> {
    // No paginator exists for ListShards, and a continuation call may carry ONLY the token.
    let mut shards = Vec::new();
    let mut token: Option<String> = None;
    loop {
        let request = token.take().map_or_else(
            || client.list_shards().stream_name(stream),
            |t| client.list_shards().next_token(t),
        );
        // This call alone, not one per read: it is made before any reader opens, and again every
        // listing period.
        let request = request.customize().interceptor(bus.clock().listener());
        let answer = request.send().await;
        bus.fix_tip_asked();
        let output = answer.map_err(|e| KinesisError::Stream {
            stream: stream.to_owned(),
            source: sdk_err(&e),
        })?;
        shards.extend(output.shards().iter().cloned());
        match output.next_token() {
            Some(t) => token = Some(t.to_owned()),
            None => return Ok(shards),
        }
    }
}

fn is_closed(shard: &Shard) -> bool {
    shard
        .sequence_number_range()
        .and_then(|r| r.ending_sequence_number())
        .is_some()
}

/// What one subscription's coordinator and every reader it spawns work from: one allocation per
/// subscription, one reference-count bump per reader.
pub(crate) struct Subscription {
    /// The runtime the broker connected on, where the coordinator starts every reader.
    pub(crate) runtime: Handle,
    pub(crate) client: aws_sdk_kinesis::Client,
    pub(crate) store: Arc<dyn LeaseStore>,
    /// This instance's lease-owner id, shared with every record a reader forwards.
    pub(crate) owner: Arc<str>,
    pub(crate) descriptor: KinesisStream,
    pub(crate) out: mpsc::Sender<Stamped>,
    pub(crate) bus: SeekBus,
    pub(crate) limit: Arc<AtomicI32>,
    pub(crate) reader: ShardReader,
}

/// How each shard of a subscription is read: the two subscription forms differ only here.
pub(crate) enum ShardReader {
    /// `GetRecords` in a loop, for [`KinesisStream`].
    Poll,
    /// One `SubscribeToShard` stream at a time, for [`KinesisFanOut`](crate::KinesisFanOut).
    FanOut(FanOutReader),
}

/// Runs one subscription's shard discovery for as long as the subscription is open.
///
/// `reading` is answered once the first pass is over and every reader it started has fetched its
/// starting cursor: until then a record published to a shard without a checkpoint could land
/// ahead of the tip the reader opens at, and be skipped. Errors of the first pass are reported
/// after that answer, since nothing reads the stream before `subscribe` returns. A first pass
/// whose listing fails is made again, so a start position given meanwhile still has its shards.
async fn coordinate(subscription: Arc<Subscription>, reading: oneshot::Sender<()>) {
    let Subscription {
        client,
        store,
        owner,
        descriptor,
        out,
        bus,
        ..
    } = subscription.as_ref();
    // Leases are the stream's and the shard's together: shard ids repeat across streams.
    let stream: Arc<str> = Arc::from(descriptor.stream());
    let mut readers: HashMap<String, JoinHandle<Option<Reading>>> = HashMap::new();
    // The reading of a reader that gave up, for the shard's next reader.
    let mut rewinds: HashMap<String, Reading> = HashMap::new();
    let mut reading = Some(reading);
    // Filled on the first pass only: the errors held back until `subscribe` has returned, and what
    // a start position may reach.
    let mut held = Vec::new();
    let mut opened = FirstPass::default();
    let mut first = true;
    // Set once a pass is over, the first listing's failure included: a shard opened from then on
    // is one `subscribe` answered for without opening it.
    let mut late = false;
    loop {
        forget_finished(&mut readers, &mut rewinds);

        match list_all_shards(client, &stream, bus).await {
            Ok(shards) => {
                bus.listed(&shards);
                for shard in &shards {
                    let id = shard.shard_id().to_owned();
                    if readers.contains_key(&id) {
                        continue;
                    }
                    let Startable {
                        key,
                        lineage,
                        finished,
                        row,
                    } = match startable(bus, &stream, shard, store.as_ref()).await {
                        Ok(Some(startable)) => startable,
                        Ok(None) => continue,
                        Err(err) => {
                            report(out, &mut held, first, err).await;
                            continue;
                        }
                    };
                    match store.acquire(&key, owner, LEASE_TTL).await {
                        Ok(true) => {
                            let started = first.then(|| opened.awaits_cursor());
                            let parents = named_parents(shard);
                            let waits = finished || !parents.is_empty() || is_closed(shard);
                            if first {
                                opened.taken.insert(id.clone(), finished);
                                // A position given after a failed listing had no reader to take
                                // it. It is for the shards taken now: one that waits for its
                                // parents gets it with its turn, and one held elsewhere never.
                                if reading.is_none() && bus.history().is_some() {
                                    bus.owe(&id);
                                }
                            }
                            let reader = start_reader(&subscription, key, |bus| {
                                let (from, rewind) =
                                    next_reading(bus, &id, &row, finished, &mut rewinds, late);
                                Opening {
                                    lineage,
                                    from,
                                    rewind,
                                    hold: (waits && !bus.released())
                                        .then(|| Hold::new(parents, finished, finished)),
                                    started,
                                }
                            });
                            readers.insert(id, reader);
                        }
                        // Another instance owns it.
                        Ok(false) => {
                            bus.held_elsewhere(&id, row);
                            if first {
                                opened.elsewhere.insert(id);
                            }
                        }
                        Err(err) => {
                            report(out, &mut held, first, lease_error(&key, err)).await;
                        }
                    }
                }
                if first {
                    first = false;
                    opened.listed = shards;
                    let opening = FirstPassEnd {
                        held: mem::take(&mut held),
                        opened: mem::take(&mut opened),
                        reading: reading.take(),
                    };
                    opening.finish(&subscription, &mut readers).await;
                }
            }
            Err(err) => {
                // `subscribe` returns with nothing read yet.
                drop(reading.take());
                report(out, &mut held, false, err).await;
            }
        }

        late = true;
        tokio::select! {
            () = out.closed() => break,
            () = tokio::time::sleep(SHARD_SYNC) => {}
        }
    }
    // Readers watch the same channel and stop on their own.
}

/// What is left to do once the first pass is over.
struct FirstPassEnd {
    held: Vec<KinesisError>,
    opened: FirstPass,
    /// `None` once a failed listing has answered it.
    reading: Option<oneshot::Sender<()>>,
}

impl FirstPassEnd {
    /// Answers `subscribe`, then settles what a start position reaches once the stream is polled.
    async fn finish(
        mut self,
        subscription: &Arc<Subscription>,
        readers: &mut HashMap<String, JoinHandle<Option<Reading>>>,
    ) {
        let Subscription { out, bus, .. } = subscription.as_ref();
        for cursor in mem::take(&mut self.opened.positioned) {
            // A reader that stopped before its cursor drops the sender; either way it is no
            // longer about to read.
            let _ = cursor.await;
        }
        drop(self.reading);
        for err in self.held {
            let _ = out.send(Stamped::unstamped(Err(err))).await;
        }
        // A subscription nobody polls within a listing period has no start position coming: its
        // readers read, well inside the five minutes a cursor lives.
        tokio::select! {
            () = out.closed() => return,
            () = bus.until_polled() => {}
            () = tokio::time::sleep(SHARD_SYNC) => {}
        }
        let failed = reach_back(subscription, self.opened, readers).await;
        bus.release();
        for err in failed {
            let _ = out.send(Stamped::unstamped(Err(err))).await;
        }
    }
}

/// Where a shard's next reader opens, over whatever its lease row says: a shard being read again,
/// still marked finished there, opens where its previous reader did, and a shard the start position
/// has yet to reach opens there first of all: the position is the later word of the two. A seek to
/// the tip is later than a position the previous reader was moved to and settled nothing from,
/// which is dropped for the row's checkpoint or first record. A row with neither opens at the time
/// of the seek: the tip has moved on since, and opening there would skip records. Unless `sought`:
/// a later seek, made while another instance held the shard, takes the place of that time.
fn opening_position(
    bus: &SeekState,
    shard: &str,
    row: &LeaseState,
    finished: bool,
    sought: bool,
    previous: &mut Option<Reading>,
) -> Option<ShardStart> {
    let placed = row.checkpoint.is_some() || row.opened_at.is_some();
    // The mark is taken whatever the row says.
    match bus.take_tipped(shard) {
        Some(_) if placed => {
            previous.take_if(|reading| reading.passed_over.is_some());
        }
        Some(asked) if !sought => {
            previous.get_or_insert_default().rewind = Some(ShardStart::TipAsked(asked));
        }
        _ => {}
    }
    let owed = bus.take_owed(shard, row);
    let at_position = || bus.installed().map(ShardStart::Stream);
    let reached = at_position().filter(|_| owed && bus.history().is_some());
    if finished && bus.released() {
        reached
            .or_else(|| previous.as_ref().and_then(|reading| reading.rewind.clone()))
            .or_else(at_position)
    } else {
        reached
    }
}

/// Where a shard this instance took opens, and the reading it starts from.
///
/// A seek of the whole stream made while another instance held the shard is later than the reading
/// this instance had of it, which is dropped: the lease row says where the shard goes on, and the
/// position does when the row names no record. It does too over a row the dropped reading had been
/// moved off, unless the other instance has read on since.
fn next_reading(
    bus: &SeekState,
    shard: &str,
    row: &LeaseState,
    finished: bool,
    rewinds: &mut HashMap<String, Reading>,
    late: bool,
) -> (Option<ShardStart>, Option<Reading>) {
    let mut previous = rewinds.remove(shard);
    let seen = bus.take_sought_away(shard);
    let sought = seen.is_some();
    if let Some(seen) = seen {
        // The later seek takes the place of that reading. One a seek had moved, and that settled
        // nothing, had left the row's place behind, and so does the seek after it.
        let moved = previous.take().is_some_and(|reading| reading.is_moved(row));
        if moved && seen == *row {
            bus.owe(shard);
        }
    }
    let mut rewind = previous_reading(bus, previous, late);
    let from = opening_position(bus, shard, row, finished, sought, &mut rewind);
    (from, rewind)
}

/// What a shard's reader starts from: the reading of the previous one, if this instance had one,
/// and, after the first pass, the time that stands for the tip.
fn previous_reading(bus: &SeekState, previous: Option<Reading>, late: bool) -> Option<Reading> {
    if !late {
        return previous;
    }
    let mut reading = previous.unwrap_or_default();
    reading.missed = Some(bus.tip_asked());
    Some(reading)
}

/// What the first pass saw, which is what a start position in history is decided over.
#[derive(Default)]
struct FirstPass {
    listed: Vec<Shard>,
    /// Each ends once a reader has its starting cursor.
    positioned: Vec<oneshot::Receiver<()>>,
    /// The shards this subscription took, and whether each was finished.
    taken: HashMap<String, bool>,
    /// The shards another instance holds.
    elsewhere: HashSet<String>,
}

impl FirstPass {
    /// Where a reader of this pass says it has its starting cursor, by dropping it.
    fn awaits_cursor(&mut self) -> oneshot::Sender<()> {
        let (started, cursor) = oneshot::channel();
        self.positioned.push(cursor);
        started
    }
}

/// Decides, once, what a start position in history reaches. The shards of the opening that waited
/// for their parents are taken here too, so no other instance reads them beside their parents,
/// and the finished shards to read again are named. Returns the failures on the way.
async fn reach_back(
    subscription: &Arc<Subscription>,
    mut opened: FirstPass,
    readers: &mut HashMap<String, JoinHandle<Option<Reading>>>,
) -> Vec<KinesisError> {
    let Subscription {
        store,
        owner,
        descriptor,
        bus,
        ..
    } = subscription.as_ref();
    let mut failed = Vec::new();
    if bus.history().is_none() {
        return failed;
    }
    for id in opened.taken.keys() {
        // Its reader stopped, perhaps before the position reached it.
        if bus.handle(id).is_none() {
            bus.owe(id);
        }
    }
    let stream: Arc<str> = Arc::from(descriptor.stream());
    for shard in &opened.listed {
        let id = shard.shard_id();
        if opened.taken.contains_key(id) || opened.elsewhere.contains(id) {
            continue;
        }
        let key = LeaseKey::new(Arc::clone(&stream), id);
        let taken = match store.read(&key).await {
            Ok(state) => match store.acquire(&key, owner, LEASE_TTL).await {
                Ok(true) => Ok(Some(state.checkpoint.as_deref() == Some(SHARD_END))),
                Ok(false) => Ok(None),
                Err(err) => Err(err),
            },
            Err(err) => Err(err),
        };
        match taken {
            Ok(Some(finished)) => {
                opened.taken.insert(id.to_owned(), finished);
                let opening = Opening {
                    lineage: Lineage::Continues,
                    rewind: None,
                    from: None,
                    hold: Some(Hold::new(named_parents(shard), finished, true)),
                    started: None,
                };
                readers.insert(id.to_owned(), start_reader(subscription, key, |_| opening));
            }
            Ok(None) => {}
            Err(err) => {
                // Its next reader opens it at the position.
                bus.owe(id);
                failed.push(lease_error(&key, err));
            }
        }
    }
    bus.replay(replay::read_again(&opened.listed, &opened.taken));
    failed
}

/// Gives a shard this subscription took its seek surface and its reader.
fn start_reader(
    subscription: &Arc<Subscription>,
    key: LeaseKey,
    opening: impl FnOnce(&SeekState) -> Opening,
) -> JoinHandle<Option<Reading>> {
    let (seek_tx, seek_rx) = mpsc::unbounded_channel();
    subscription.bus.register(key.shard().to_owned(), seek_tx);
    // Asked only now: a stream-wide seek either sends to the surface registered above or has
    // left the shard its position by now.
    let opening = opening(&subscription.bus);
    let gate = subscription.bus.gate(key.shard());
    if opening.from.is_some() {
        // The shard opens at a position, as after a seek: what its previous reader read is stale.
        gate.fetch_add(1, Ordering::Release);
    }
    spawn_reader(subscription, key, gate, seek_rx, opening)
}

/// Starts the reader of one shard the subscription took, of the form the subscription reads with.
fn spawn_reader(
    subscription: &Arc<Subscription>,
    key: LeaseKey,
    gate: Arc<AtomicU64>,
    seeks: mpsc::UnboundedReceiver<ShardSeek>,
    opening: Opening,
) -> JoinHandle<Option<Reading>> {
    let (runtime, key) = (&subscription.runtime, Arc::new(key));
    match &subscription.reader {
        ShardReader::Poll => runtime.spawn(read_shard(
            Arc::clone(subscription),
            key,
            gate,
            seeks,
            opening,
        )),
        ShardReader::FanOut(fan) => runtime.spawn(fan_out::read_shard(
            fan.clone(),
            Arc::clone(subscription),
            key,
            gate,
            seeks,
            opening,
        )),
    }
}

/// Drops the readers that stopped, keeping the reading of each one that gave up.
fn forget_finished(
    readers: &mut HashMap<String, JoinHandle<Option<Reading>>>,
    rewinds: &mut HashMap<String, Reading>,
) {
    readers.retain(|shard, handle| {
        if !handle.is_finished() {
            return true;
        }
        if let Some(Ok(Some(rewind))) = handle.now_or_never() {
            rewinds.insert(shard.clone(), rewind);
        }
        false
    });
}

/// Reports a coordinator error on the subscription's stream, or, on the first pass, holds it until
/// `subscribe` has returned: the stream has no reader before that, and a full channel would stall
/// the pass `subscribe` waits for.
async fn report(
    out: &mpsc::Sender<Stamped>,
    held: &mut Vec<KinesisError>,
    first: bool,
    err: KinesisError,
) {
    if first {
        held.push(err);
    } else {
        let _ = out.send(Stamped::unstamped(Err(err))).await;
    }
}

/// A shard this instance may take a lease on and read.
struct Startable {
    key: LeaseKey,
    lineage: Lineage,
    /// The lease table marks it read to its end, so only a start position reads it.
    finished: bool,
    /// Its lease row, read before the lease was asked for.
    row: LeaseState,
}

/// Whether `shard` may start now. A finished shard gets a reader only while a start position may
/// still be on its way.
async fn startable(
    bus: &SeekState,
    stream: &Arc<str>,
    shard: &Shard,
    store: &dyn LeaseStore,
) -> Result<Option<Startable>, KinesisError> {
    let lineage = match parents(bus, stream, &named_parents(shard), store).await {
        Parents::Pending => return Ok(None),
        Parents::Consumed => Lineage::Continues,
        Parents::Skipped => Lineage::Opens,
    };
    let key = LeaseKey::new(Arc::clone(stream), shard.shard_id());
    let row = store.read(&key).await.map_err(|e| lease_error(&key, e))?;
    let finished = row.checkpoint.as_deref() == Some(SHARD_END);
    if finished && bus.released() && !bus.replaying(shard.shard_id()) {
        return Ok(None);
    }
    Ok(Some(Startable {
        key,
        lineage,
        finished,
        row,
    }))
}

/// Where a shard's parents stand, which decides whether its reader may start and where a shard
/// with no checkpoint opens.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Parents {
    /// A parent still has records to deliver: the child waits, which is what keeps per-key
    /// ordering across a split.
    Pending,
    /// A parent was read under this lease table, to its end or until retention removed it, so the
    /// child continues that reading.
    Consumed,
    /// The shard has no parent to wait for: none at all, one trimmed before anybody read it, or one
    /// whose history a start at the tip skips (closed in the subscription's first listing, with no
    /// record of it ever handed out, and itself not the continuation of a parent that was read).
    Skipped,
}

pub(crate) fn parent_ids(shard: &Shard) -> impl Iterator<Item = &str> {
    [shard.parent_shard_id(), shard.adjacent_parent_shard_id()]
        .into_iter()
        .flatten()
}

/// The parents `shard` names. [`parents`] decides which of them it waits for.
fn named_parents(shard: &Shard) -> Vec<String> {
    parent_ids(shard).map(str::to_owned).collect()
}

pub(crate) async fn parents(
    bus: &SeekState,
    stream: &str,
    named: &[String],
    store: &dyn LeaseStore,
) -> Parents {
    parents_past(bus, stream, named, store, &mut HashSet::new()).await
}

/// [`parents`], past the closed ancestors in `skipped`, which this walk has already found to hold
/// nothing back. A split that is merged again leads to the same ancestor twice, so without them
/// the walk would double with every such round.
async fn parents_past(
    bus: &SeekState,
    stream: &str,
    named: &[String],
    store: &dyn LeaseStore,
    skipped: &mut HashSet<String>,
) -> Parents {
    let mut outcome = Parents::Skipped;
    let history = bus.history().is_some();
    for parent in named {
        if skipped.contains(parent) {
            continue;
        }
        // Retention removes a parent from the listing while its reader here may still have
        // fetched records to hand out, so it holds the child back until that reader is gone.
        // Looked at before the row: a reader marks its shard read before it deregisters.
        let gone = bus.is_trimmed(parent) && bus.handle(parent).is_none();
        // A parent being read again stays marked finished until its first record settles, and
        // its reader may give up before that.
        if !gone && bus.replaying(parent) {
            return Parents::Pending;
        }
        let key = LeaseKey::new(stream, parent.as_str());
        let state = match store.read(&key).await {
            Ok(state) => state,
            // Nobody takes an expired shard, so no reader of it reports a row that never reads,
            // and waiting for it would hold the child back for good. It may have been read: the
            // child then opens at its oldest record, past which nothing is skipped.
            Err(err) if gone => {
                tracing::warn!(
                    stream,
                    shard = parent.as_str(),
                    error = %err,
                    "the lease row of an expired parent shard cannot be read; its child does not \
                     wait for it",
                );
                outcome = Parents::Consumed;
                continue;
            }
            // The parent's own start reports it.
            Err(_) => return Parents::Pending,
        };
        match state.checkpoint.as_deref() {
            // Also once it is trimmed: what reached the child since follows what was read.
            Some(SHARD_END) => outcome = Parents::Consumed,
            // Nobody is left to read it. What retention left of a reading that had begun is in
            // the child, so the child continues it instead of opening at the tip.
            None if gone && state.opened_at.is_none() => {}
            _ if gone => outcome = Parents::Consumed,
            // History skipped by request: the parent was closed before this subscription saw the
            // stream, and nobody ever handed a record of it out. A shard split since then is read
            // to its end first, or the child would start beside it, at a tip taken past what
            // reached the child meanwhile. So is one that continues a parent of its own: its
            // reader opens at its beginning, not at the tip.
            None if !history && state.opened_at.is_none() => {
                let Some(before) = bus.closed_at_open(parent) else {
                    return Parents::Pending;
                };
                let above = Box::pin(parents_past(bus, stream, before, store, skipped)).await;
                if above != Parents::Skipped {
                    return Parents::Pending;
                }
                skipped.insert(parent.clone());
            }
            _ => return Parents::Pending,
        }
    }
    outcome
}

/// The crate's error for a lease store failure on `key`, naming the stream and the shard.
pub(crate) fn lease_error(key: &LeaseKey, source: LeaseError) -> KinesisError {
    KinesisError::Lease {
        stream: key.stream().to_owned(),
        shard: key.shard().to_owned(),
        source,
    }
}

/// How one reader takes up its shard.
pub(crate) struct Opening {
    pub(crate) lineage: Lineage,
    /// The reading of the shard's previous reader, which gave up.
    pub(crate) rewind: Option<Reading>,
    /// The start position of a shard that waited for its parents: it opens there, whatever its
    /// lease row says.
    pub(crate) from: Option<ShardStart>,
    pub(crate) hold: Option<Hold>,
    /// Dropped once the reader has its cursor, which `subscribe` waits for.
    pub(crate) started: Option<oneshot::Sender<()>>,
}

/// Fetches a reader's iterator from scratch: when it starts, and when it lost the one it had.
///
/// `from` names the position outright. Otherwise the stored checkpoint wins. A sought position
/// reaches the readers that are live when the seek lands, `start_at(..)` included, since a
/// subscription opens only once every reader of its first pass has its cursor; a reader that
/// starts later, on a shard taken over from another instance or after a reader gave up, continues
/// where the shard's last owner stopped instead of replaying the shard or skipping what was left
/// unread. Without a checkpoint, the shard opens where its latest reading opened, as the lease row
/// records it, or else where this instance started reading it. A reading a seek or a start
/// position moved goes by its own place until the row's checkpoint changes (see
/// [`Reading::reopen`]). `reading` is updated to the cursor the new iterator opens at, and says
/// whether that reading is still to be recorded in the lease row.
async fn initial_iterator(
    client: &aws_sdk_kinesis::Client,
    key: &LeaseKey,
    bus: &SeekState,
    store: &dyn LeaseStore,
    lineage: Lineage,
    from: Option<ShardStart>,
    reading: &mut Reading,
) -> Result<Option<String>, KinesisError> {
    let (stream, shard) = (key.stream(), key.shard());
    let Reopened { start, recorded } = if let Some(start) = from {
        Reopened {
            start,
            recorded: false,
        }
    } else {
        let row = store.read(key).await.map_err(|e| lease_error(key, e))?;
        let Some(reopened) = reading.reopen(row, lineage, bus.installed()) else {
            return Ok(None);
        };
        reopened
    };
    let rewind = rewind_to(&start, bus.clock());
    // Kept whether or not the service answers: the shard's next attempt asks from this one.
    if matches!(rewind, ShardStart::TipAsked(_)) {
        reading.rewind = Some(rewind.clone());
    }
    let request = iterator_at(
        client
            .get_shard_iterator()
            .stream_name(stream)
            .shard_id(shard),
        &start,
    );
    let output = request.send().await.map_err(|e| KinesisError::Read {
        stream: stream.to_owned(),
        shard: shard.to_owned(),
        source: sdk_err(&e),
    })?;
    reading.rewind = Some(rewind);
    reading.unrecorded = !recorded;
    Ok(output.shard_iterator().map(str::to_owned))
}

/// The polling reader's side of a granted seek: the new iterator, a fresh watermark, and a reading
/// of its own, whose first record becomes the place the shard's next owner opens at.
fn take_up(
    moved: Moved,
    iterator: &mut String,
    tracker: &mut Arc<Watermark>,
    reading: &mut Reading,
) {
    *iterator = moved.iterator;
    *reading = Reading {
        rewind: Some(moved.rewind),
        unrecorded: true,
        passed_over: Some(moved.passed_over),
        missed: None,
    };
    *tracker = reading.watermark();
    moved.done.send(Ok(()));
}

#[allow(clippy::too_many_lines)]
async fn read_shard(
    subscription: Arc<Subscription>,
    lease: Arc<LeaseKey>,
    gate: Arc<AtomicU64>,
    commands: mpsc::UnboundedReceiver<ShardSeek>,
    opening: Opening,
) -> Option<Reading> {
    // Every exit path must deregister this shard's seek surface.
    struct BusGuard {
        bus: SeekBus,
        shard: Arc<str>,
    }
    impl Drop for BusGuard {
        fn drop(&mut self) {
            self.bus.deregister(&self.shard);
        }
    }
    let Subscription {
        client,
        store,
        owner,
        descriptor,
        out,
        bus,
        limit,
        ..
    } = subscription.as_ref();
    let shard = lease.shard_shared();
    let _bus_guard = BusGuard {
        bus: Arc::clone(bus),
        shard: Arc::clone(shard),
    };
    // Minted once, before the first delivery: every record carries a clone so a handler can
    // reposition the subscription from its per-delivery context.
    let seeker = KinesisSeeker::shards(Arc::clone(bus));
    let stream = descriptor.stream();
    let Opening {
        lineage,
        rewind,
        from,
        mut hold,
        started,
    } = opening;
    let mut reading = rewind.unwrap_or_default();
    // A start position moves the reading, so the row's checkpoint is not its own.
    if from.is_some() {
        reading.passed_over = Some(PassedOver::look(store.as_ref(), &lease).await);
    }
    let mut tracker = reading.watermark();
    // A reader that waits for its turn fetches its cursor when the turn comes.
    let initial = if hold.as_ref().is_some_and(Hold::parked) {
        Ok(None)
    } else {
        initial_iterator(
            client,
            &lease,
            bus,
            store.as_ref(),
            lineage,
            from.clone(),
            &mut reading,
        )
        .await
    };
    // The cursor is fixed, so the tip this shard opens at is the one `subscribe` promised.
    drop(started);
    let mut seeks = Seeks::new(client, store.as_ref(), &lease, &gate, bus.clock(), commands);
    let mut iterator = match initial {
        Ok(Some(iterator)) => iterator,
        // Empty until the hold gives the reader its turn.
        Ok(None) if hold.is_some() => String::new(),
        Ok(None) => return None,
        Err(err) => {
            // A seek waiting for this reader is answered now, not after the report found room.
            drop(seeks);
            // The place of a previous reader stays in the reading.
            if from.is_some() && from == bus.installed().map(ShardStart::Stream) {
                bus.owe(shard);
            }
            let _ = out.send(Stamped::unstamped(Err(err))).await;
            return Some(reading);
        }
    };
    // Renewed between reads and while the reader waits, so a consumer slower than the lease does
    // not hand the shard to another instance while this one still holds its records.
    let mut keeper = LeaseKeeper::new(store.as_ref(), &lease, owner, &gate);
    let mut failures: u32 = 0;

    if let Some(hold) = &mut hold {
        let turn = loop {
            match hold
                .until_polled(&mut seeks, &mut keeper, bus, out, shard)
                .await
            {
                Ok(Polled::Seek(seek)) => {
                    if let Some(moved) = seeks.apply(seek).await {
                        hold.sought(&moved);
                        take_up(moved, &mut iterator, &mut tracker, &mut reading);
                    }
                }
                Ok(Polled::Read) if !iterator.is_empty() => break None,
                Ok(Polled::Waits) => break Some(()),
                Ok(Polled::Read | Polled::Finished) | Err(Halt::Closed) => {
                    let _ = store.release(&lease, owner).await;
                    return None;
                }
                Err(Halt::Lost) => {
                    if hold.parked() {
                        hold.leave(bus, shard, &mut reading);
                    }
                    return Some(reading);
                }
            }
        };
        if turn.is_some() {
            let start = match hold.turn(&mut seeks, &mut keeper, bus, out, &lease).await {
                Ok(start) => start,
                Err(Halt::Closed) => {
                    let _ = store.release(&lease, owner).await;
                    return None;
                }
                Err(Halt::Lost) => {
                    hold.leave(bus, shard, &mut reading);
                    return Some(reading);
                }
            };
            reading.passed_over = Some(PassedOver::look(store.as_ref(), &lease).await);
            tracker = reading.watermark();
            match initial_iterator(
                client,
                &lease,
                bus,
                store.as_ref(),
                lineage,
                Some(start),
                &mut reading,
            )
            .await
            {
                Ok(Some(fresh)) => iterator = fresh,
                Ok(None) => return None,
                Err(err) => {
                    drop(seeks);
                    hold.leave(bus, shard, &mut reading);
                    let _ = out.send(Stamped::unstamped(Err(err))).await;
                    return Some(reading);
                }
            }
        }
    }

    'reading: loop {
        if out.is_closed() {
            let _ = store.release(&lease, owner).await;
            return None;
        }
        while let Some(seek) = seeks.try_recv() {
            if let Some(moved) = seeks.apply(seek).await {
                take_up(moved, &mut iterator, &mut tracker, &mut reading);
            }
        }
        // Fenced: stop immediately, without checkpointing - the new owner replays from the last
        // checkpoint, which at-least-once permits.
        if keeper.renew_if_due().await.is_err() {
            return Some(reading);
        }

        // The generation these deliveries are read under. Only this reader moves it on a seek, so
        // none lands between here and the read unnoticed.
        let epoch = gate.load(Ordering::Acquire);
        let response = client
            .get_records()
            .shard_iterator(&iterator)
            .limit(limit.load(Ordering::Relaxed))
            .send()
            .await;
        match response {
            Ok(mut output) => {
                failures = 0;
                // The records are taken out of the response, so each delivery keeps the data the
                // SDK decoded rather than a copy of it.
                let records = mem::take(&mut output.records);
                let idle = records.is_empty();
                for record in records {
                    reading.first_record(record.sequence_number());
                    if reading.unrecorded {
                        // Recorded before the record is handed out: an owner that takes the shard
                        // over after this point opens at this record, not at its own start.
                        match store
                            .record_opened_at(&lease, owner, record.sequence_number())
                            .await
                        {
                            Ok(true) => reading.unrecorded = false,
                            // Fenced, or the store cannot say: stop as a failed renew does, and
                            // hand the shard's next reader the place this one started.
                            Ok(false) | Err(_) => return Some(reading),
                        }
                    }
                    let data = record.data.as_ref();
                    if data.len() > 4 && data[0..4] == KPL_MAGIC {
                        let aggregated = Stamped::live(
                            epoch,
                            &gate,
                            Err(KinesisError::AggregatedRecord {
                                shard: shard.to_string(),
                            }),
                        );
                        match seeks.send(&mut keeper, out, aggregated).await {
                            Ok(None) => continue,
                            Ok(Some(moved)) => {
                                take_up(moved, &mut iterator, &mut tracker, &mut reading);
                                continue 'reading;
                            }
                            Err(Halt::Closed) => return None,
                            Err(Halt::Lost) => return Some(reading),
                        }
                    }
                    let settlement = SettleVia::Checkpoint(Settlement {
                        tracker: Arc::clone(&tracker),
                        index: tracker.deliver(record.sequence_number()),
                        store: Arc::clone(store),
                        lease: Arc::clone(&lease),
                        owner: Arc::clone(owner),
                        epoch,
                        gate: Arc::clone(&gate),
                    });
                    let message = Received {
                        sequence: Arc::from(record.sequence_number.as_str()),
                        data: record.data.into_inner(),
                        // The service stamps every record with the key it was put under; the
                        // SDK's model only types the field as optional.
                        partition_key: record.partition_key.unwrap_or_default(),
                        seeker: seeker.clone(),
                        settlement,
                    };
                    match seeks
                        .send(&mut keeper, out, Stamped::live(epoch, &gate, Ok(message)))
                        .await
                    {
                        Ok(None) => {}
                        // The rest of this batch was read before the seek.
                        Ok(Some(moved)) => {
                            take_up(moved, &mut iterator, &mut tracker, &mut reading);
                            continue 'reading;
                        }
                        Err(Halt::Closed) => {
                            let _ = store.release(&lease, owner).await;
                            return None;
                        }
                        Err(Halt::Lost) => return Some(reading),
                    }
                }

                let Some(next) = output.next_shard_iterator() else {
                    // SHARD_END. Wait for every delivery to settle, then mark the shard
                    // finished so the coordinator may start its children.
                    while !tracker.drained() && !out.is_closed() {
                        if keeper.renew_if_due().await.is_err() {
                            return Some(reading);
                        }
                        tokio::select! {
                            // A seek here comes from a handler whose delivery the shard waits
                            // for; a granted one reads the closed shard again.
                            seek = seeks.recv() => {
                                if let Some(moved) = seeks.apply(seek).await {
                                    take_up(moved, &mut iterator, &mut tracker, &mut reading);
                                    continue 'reading;
                                }
                            }
                            () = tokio::time::sleep(Duration::from_millis(100)) => {}
                        }
                    }
                    let ended = tracker.drained()
                        && matches!(store.checkpoint(&lease, owner, SHARD_END).await, Ok(true));
                    let _ = store.release(&lease, owner).await;
                    if ended {
                        bus.shard_ended(shard);
                    }
                    return None;
                };
                iterator = next.to_owned();
                if idle {
                    tokio::select! {
                        () = out.closed() => {}
                        seek = seeks.recv() => {
                            if let Some(moved) = seeks.apply(seek).await {
                                take_up(moved, &mut iterator, &mut tracker, &mut reading);
                            }
                        }
                        () = tokio::time::sleep(descriptor.poll_value()) => {}
                    }
                }
            }
            Err(err) => {
                let expired = err
                    .as_service_error()
                    .is_some_and(GetRecordsError::is_expired_iterator_exception);
                let fatal = err
                    .as_service_error()
                    .is_some_and(GetRecordsError::is_resource_not_found_exception);
                // Throttling is the service asking for a slower cadence, not a failed read:
                // the iterator is still good, so the reader waits and reuses it. Reporting it
                // would put an error in front of a handler that did nothing wrong, and the
                // recovery below would rewind the shard to its checkpoint and redeliver
                // everything since. A batch smaller than a read's natural size makes this the
                // common answer to a backlog, so it must not cost either.
                if err
                    .as_service_error()
                    .is_some_and(GetRecordsError::is_provisioned_throughput_exceeded_exception)
                {
                    tokio::time::sleep(descriptor.poll_value()).await;
                    continue;
                }
                if !expired {
                    let failed = Stamped::unstamped(Err(KinesisError::Read {
                        stream: stream.to_owned(),
                        shard: shard.to_string(),
                        source: sdk_err(&err),
                    }));
                    match seeks.send(&mut keeper, out, failed).await {
                        Ok(None) => {}
                        Ok(Some(moved)) => {
                            take_up(moved, &mut iterator, &mut tracker, &mut reading);
                            continue;
                        }
                        Err(Halt::Closed) => return None,
                        Err(Halt::Lost) => return Some(reading),
                    }
                }
                if fatal {
                    let _ = store.release(&lease, owner).await;
                    return None;
                }
                failures += 1;
                if failures > 10 {
                    let _ = store.release(&lease, owner).await;
                    // The coordinator hands this to the shard's next reader, which would
                    // otherwise open at the tip and skip what this one read and left unsettled.
                    return Some(reading);
                }
                tokio::time::sleep(Duration::from_secs(1)).await;
                // A failed read leaves the iterator good, so the reader retries it. An expired
                // one is refetched from the first record not settled yet; with none, where
                // `Reading::reopen` says. Never the tip, which would skip what was not yet read.
                if expired {
                    match initial_iterator(
                        client,
                        &lease,
                        bus,
                        store.as_ref(),
                        lineage,
                        tracker.unsettled().map(ShardStart::At),
                        &mut reading,
                    )
                    .await
                    {
                        Ok(Some(fresh)) => {
                            iterator = fresh;
                            // The records are delivered again, so they are tracked again: one that
                            // was retried never settles in the old watermark, and would hold the
                            // checkpoint and the shard's end back for good.
                            tracker = reading.watermark();
                        }
                        Ok(None) => return None,
                        Err(_) => {}
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use aws_config::{BehaviorVersion, SdkConfig};
    use futures::FutureExt;

    use super::*;
    use crate::clients::{Overrides, RuntimeClients};
    use crate::lease::MemoryLeaseStore;

    fn bus() -> SeekBus {
        let runtime = Handle::current();
        let config = SdkConfig::builder()
            .behavior_version(BehaviorVersion::latest())
            .build();
        Arc::new(SeekState::new(Arc::new(Core {
            client: RuntimeClients::homed(config, Overrides::default(), &runtime),
            store: Arc::new(MemoryLeaseStore::default()),
            owner: "instance-a".to_owned(),
            closed: false.into(),
            runtime,
        })))
    }

    /// A seek and the coordinator seeing the shard under another instance meet on two threads.
    /// Whichever comes first, the position is left to the shard or the shard counts as sought.
    #[tokio::test]
    async fn a_seek_made_as_the_shard_is_seen_elsewhere_is_not_lost() {
        let bus = bus();
        let start = std::sync::Barrier::new(2);
        let done = std::sync::Barrier::new(2);
        let rounds = 20_000;
        let lost = std::thread::scope(|scope| {
            scope.spawn(|| {
                let seeker = ShardSeeker {
                    bus: Arc::clone(&bus),
                };
                for _ in 0..rounds {
                    start.wait();
                    // No reader is live, so nothing is awaited.
                    let sought = seeker.seek(KinesisPosition::Horizon).now_or_never();
                    done.wait();
                    assert!(matches!(sought, Some(Ok(()))));
                }
            });
            let mut lost = 0;
            for round in 0..rounds {
                bus.lock_shards().insert("s".to_owned(), None);
                start.wait();
                // Moves the meeting point over the whole of the seek.
                for _ in 0..round % 500 {
                    std::hint::spin_loop();
                }
                bus.held_elsewhere("s", LeaseState::default());
                done.wait();
                let counted = bus.take_sought_away("s").is_some();
                let owed = bus.take_owed("s", &LeaseState::default());
                lost += u32::from(!counted && !owed);
            }
            lost
        });
        assert_eq!(lost, 0, "of {rounds} seeks");
    }

    /// A shard read to its end keeps no seek surface, so a later seek leaves it nothing.
    #[tokio::test]
    async fn a_seek_leaves_a_finished_shard_no_position() {
        let bus = bus();
        for shard in ["ended", "restarting"] {
            bus.register(shard.to_owned(), mpsc::unbounded_channel().0);
        }
        bus.shard_ended("ended");
        bus.deregister("ended");
        bus.deregister("restarting");

        let seeker = ShardSeeker {
            bus: Arc::clone(&bus),
        };
        seeker
            .seek(KinesisPosition::Horizon)
            .await
            .expect("granted");

        assert!(bus.take_owed("restarting", &LeaseState::default()));
        assert!(!bus.take_owed("ended", &LeaseState::default()));
    }

    /// A seek of the whole stream over the one live shard, left waiting for `answer`.
    struct Pending {
        seek: JoinHandle<Result<(), KinesisError>>,
        answer: Answer,
    }

    impl Pending {
        async fn new(
            bus: &SeekBus,
            reader: &mut mpsc::UnboundedReceiver<ShardSeek>,
            to: KinesisPosition,
        ) -> Self {
            let seeker = ShardSeeker {
                bus: Arc::clone(bus),
            };
            let seek = tokio::spawn(async move { seeker.seek(to).await });
            let answer = reader.recv().await.expect("the seek is sent").done;
            Self { seek, answer }
        }

        async fn refused(self) {
            self.answer.send(Err(KinesisError::NotConnected));
            let answer = self.seek.await.expect("the seek ends");
            assert!(answer.is_err(), "the seek is refused");
        }

        async fn granted(self) {
            self.answer.send(Ok(()));
            let answer = self.seek.await.expect("the seek ends");
            answer.expect("the seek is granted");
        }
    }

    /// Handlers on several workers seek at the same time, and the service refuses some of them.
    /// Only the granted seeks leave a position, whatever order the answers come in.
    #[tokio::test]
    async fn a_refused_seek_takes_back_its_own_position_and_no_other() {
        let bus = bus();
        let (surface, mut reader) = mpsc::unbounded_channel();
        bus.register("s".to_owned(), surface);
        let horizon = KinesisPosition::Horizon;

        let first = Pending::new(&bus, &mut reader, KinesisPosition::Timestamp(1_000)).await;
        let second = Pending::new(&bus, &mut reader, KinesisPosition::Latest).await;
        first.refused().await;
        second.refused().await;
        assert_eq!(bus.installed(), None, "both were refused");

        let first = Pending::new(&bus, &mut reader, horizon.clone()).await;
        let second = Pending::new(&bus, &mut reader, horizon).await;
        second.granted().await;
        first.refused().await;
        assert_eq!(bus.installed(), Some(StreamStart::Horizon));
    }

    /// A refused seek made while another instance held the shard leaves this instance's reading of
    /// it alone: taken again, the shard goes on from the record it had been sought to.
    #[tokio::test]
    async fn a_refused_seek_does_not_count_for_a_shard_held_elsewhere() {
        let bus = bus();
        let (surface, mut reader) = mpsc::unbounded_channel();
        bus.register("s".to_owned(), surface);
        bus.held_elsewhere("away", LeaseState::default());

        let seek = Pending::new(&bus, &mut reader, KinesisPosition::Horizon).await;
        seek.refused().await;

        assert!(bus.take_sought_away("away").is_none());
    }
}
