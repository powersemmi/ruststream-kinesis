//! Moving a shard's reader to a sought position.
//!
//! A shard moves only by its reader's hand. A seek reaches the reader as a command, the reader
//! asks the service for an iterator at the position, and only a granted one makes what was read
//! before stale and starts a new reading. A refused seek answers its caller and changes nothing.
//! Every wait of a reader serves these commands, the wait for room in the delivery channel and the
//! wait for a closed shard to drain included: the handler that seeks is often the one the reader
//! is waiting for.

use std::error::Error;
use std::future;
use std::sync::atomic::{AtomicU64, Ordering};

use aws_sdk_kinesis::error::DisplayErrorContext;
use tokio::sync::mpsc;

use crate::clock::ServerClock;
use crate::cursor::{PassedOver, ShardStart, iterator_at, rewind_to};
use crate::error::{KinesisError, sdk_err};
use crate::lease::{LeaseKey, LeaseStore};
use crate::renewal::{Halt, LeaseKeeper};
use crate::subscriber::{Answer, ShardSeek};

/// A seek the service granted, for the reader to take up.
pub(crate) struct Moved {
    /// An iterator at the sought position.
    pub(crate) iterator: String,
    pub(crate) start: ShardStart,
    /// Where the new reading goes back to while it has read nothing.
    pub(crate) rewind: ShardStart,
    /// What the lease row held when the reading moved.
    pub(crate) passed_over: PassedOver,
    /// Answered by the reader once it reads from the position.
    pub(crate) done: Answer,
}

/// What a look past a sought tip found.
pub(crate) enum PastTip {
    /// Nothing yet, or the look failed and may be repeated: look again with this iterator.
    Quiet(String),
    /// The first record after the tip, by its sequence number.
    Record(String),
    /// The shard is closed and holds nothing after the tip.
    End,
    /// The iterator is of no more use, so where the tip was is not known any more.
    Unknown,
}

/// The seek commands of one shard's reader, and what granting one takes.
pub(crate) struct Seeks<'a> {
    client: &'a aws_sdk_kinesis::Client,
    store: &'a dyn LeaseStore,
    lease: &'a LeaseKey,
    /// The shard's delivery generation, which a granted seek moves on.
    gate: &'a AtomicU64,
    clock: &'a ServerClock,
    commands: mpsc::UnboundedReceiver<ShardSeek>,
}

impl<'a> Seeks<'a> {
    pub(crate) fn new(
        client: &'a aws_sdk_kinesis::Client,
        store: &'a dyn LeaseStore,
        lease: &'a LeaseKey,
        gate: &'a AtomicU64,
        clock: &'a ServerClock,
        commands: mpsc::UnboundedReceiver<ShardSeek>,
    ) -> Self {
        Self {
            client,
            store,
            lease,
            gate,
            clock,
            commands,
        }
    }

    /// The next command; pends for good once no seeker can reach this reader.
    ///
    /// # Cancel safety
    ///
    /// Cancel-safe: a command is taken only by the call that returns it.
    pub(crate) async fn recv(&mut self) -> ShardSeek {
        match self.commands.recv().await {
            Some(seek) => seek,
            None => future::pending().await,
        }
    }

    /// A command already waiting.
    pub(crate) fn try_recv(&mut self) -> Option<ShardSeek> {
        self.commands.try_recv().ok()
    }

    /// Asks the service for the position. Granted, everything read before is stale from here on;
    /// refused, the caller has its error and the reading is as it was.
    ///
    /// # Cancel safety
    ///
    /// Not cancel-safe: a cancelled call drops the command, and its caller gets an error.
    pub(crate) async fn apply(&self, seek: ShardSeek) -> Option<Moved> {
        let (stream, shard) = (self.lease.stream(), self.lease.shard());
        let request = self
            .client
            .get_shard_iterator()
            .stream_name(stream)
            .shard_id(shard);
        // Before the request: a seek to the tip goes back to when it asked.
        let rewind = rewind_to(&seek.start, self.clock);
        let source = match iterator_at(request, &seek.start).send().await {
            Ok(output) => match output.shard_iterator {
                Some(iterator) => {
                    self.gate.fetch_add(1, Ordering::Release);
                    return Some(Moved {
                        iterator,
                        start: seek.start,
                        rewind,
                        passed_over: PassedOver::look(self.store, self.lease).await,
                        done: seek.done,
                    });
                }
                None => Box::from("the service returned no iterator for the position"),
            },
            Err(err) => sdk_err(&err),
        };
        self.refuse(seek, source);
        None
    }

    /// Looks for the first record after a tip `iterator` was granted at, for a reader that cannot
    /// read from it yet. The tip moves, so only that record names the place later on.
    pub(crate) async fn past_tip(&self, iterator: String) -> PastTip {
        let request = self.client.get_records().shard_iterator(&iterator).limit(1);
        match request.send().await {
            Ok(output) => match (
                output.records.into_iter().next(),
                output.next_shard_iterator,
            ) {
                (Some(record), _) => PastTip::Record(record.sequence_number),
                (None, Some(next)) => PastTip::Quiet(next),
                (None, None) => PastTip::End,
            },
            // Throttled, failed inside the service, or never answered: the iterator is still good,
            // and once it expires the service says so.
            Err(err)
                if err
                    .raw_response()
                    .is_some_and(|response| response.status().is_server_error())
                    || err.as_service_error().is_none_or(|err| {
                        err.is_provisioned_throughput_exceeded_exception()
                            || err.is_kms_throttling_exception()
                            || err.is_internal_failure_exception()
                    }) =>
            {
                PastTip::Quiet(iterator)
            }
            Err(err) => {
                tracing::warn!(
                    stream = self.lease.stream(),
                    shard = self.lease.shard(),
                    error = %DisplayErrorContext(&err),
                    "a shard waiting for its parents lost the tip it was sought to; it opens at \
                     its oldest record",
                );
                PastTip::Unknown
            }
        }
    }

    /// Answers `seek` with an error that names the shard; the reading is as it was.
    pub(crate) fn refuse(&self, seek: ShardSeek, source: impl Into<Box<dyn Error + Send + Sync>>) {
        seek.done.send(Err(KinesisError::Read {
            stream: self.lease.stream().to_owned(),
            shard: self.lease.shard().to_owned(),
            source: source.into(),
        }));
    }

    /// Sends `item` once the channel has room, serving seeks while it waits.
    ///
    /// `Some` is a granted seek: the item was read before it and is dropped. A refused seek leaves
    /// the item waiting for room.
    ///
    /// # Errors
    ///
    /// As [`LeaseKeeper::send`].
    pub(crate) async fn send<T>(
        &mut self,
        keeper: &mut LeaseKeeper<'_>,
        out: &mpsc::Sender<T>,
        mut item: T,
    ) -> Result<Option<Moved>, Halt> {
        // Room, the ordinary case, takes the item here: no command is looked at and no second
        // future is built for it.
        if let Ok(permit) = out.try_reserve() {
            permit.send(item);
            return Ok(None);
        }
        while let Some((seek, unsent)) = keeper.send(out, item, &mut self.commands).await? {
            if let Some(moved) = self.apply(seek).await {
                return Ok(Some(moved));
            }
            item = unsent;
        }
        Ok(None)
    }
}
