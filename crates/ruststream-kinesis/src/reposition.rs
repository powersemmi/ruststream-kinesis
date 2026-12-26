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

use tokio::sync::{mpsc, oneshot};

use crate::cursor::{ShardStart, iterator_at};
use crate::error::{KinesisError, sdk_err};
use crate::lease::LeaseKey;
use crate::renewal::{Halt, LeaseKeeper};
use crate::subscriber::ShardSeek;

/// A seek the service granted, for the reader to take up.
pub(crate) struct Moved {
    /// An iterator at the sought position.
    pub(crate) iterator: String,
    pub(crate) start: ShardStart,
    /// Answered by the reader once it reads from the position.
    pub(crate) done: oneshot::Sender<Result<(), KinesisError>>,
}

/// The seek commands of one shard's reader, and what granting one takes.
pub(crate) struct Seeks<'a> {
    client: &'a aws_sdk_kinesis::Client,
    lease: &'a LeaseKey,
    /// The shard's delivery generation, which a granted seek moves on.
    gate: &'a AtomicU64,
    commands: mpsc::UnboundedReceiver<ShardSeek>,
}

impl<'a> Seeks<'a> {
    pub(crate) fn new(
        client: &'a aws_sdk_kinesis::Client,
        lease: &'a LeaseKey,
        gate: &'a AtomicU64,
        commands: mpsc::UnboundedReceiver<ShardSeek>,
    ) -> Self {
        Self {
            client,
            lease,
            gate,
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
        let source = match iterator_at(request, &seek.start).send().await {
            Ok(output) => match output.shard_iterator {
                Some(iterator) => {
                    self.gate.fetch_add(1, Ordering::Release);
                    return Some(Moved {
                        iterator,
                        start: seek.start,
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

    /// Answers `seek` with an error that names the shard; the reading is as it was.
    pub(crate) fn refuse(&self, seek: ShardSeek, source: impl Into<Box<dyn Error + Send + Sync>>) {
        let _ = seek.done.send(Err(KinesisError::Read {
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
