//! The streams one broker reads, so that it reads each of them once.
//!
//! A broker leases and checkpoints a stream's shards under its one owner id, keyed by stream and
//! shard. Two subscriptions of one broker to one stream would take the same leases: each would
//! overwrite the other's checkpoints, and one finishing a shard would stop the other mid-shard.
//! The broker therefore refuses the second subscription when it opens, on either transport.

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, RwLock};

use crate::envelope::Framing;
use crate::error::KinesisError;

/// The envelope each stream is read in, as far as a subscription of this broker has said.
///
/// An entry outlives its subscription, because a retry copy that waits for its delay past the end
/// of it is still owed to that reader; it changes when the stream is opened again.
#[derive(Debug, Default)]
pub(crate) struct ReadEnvelopes {
    /// Set while some stream is read in an envelope other than the broker's, so a publish on a
    /// broker whose subscriptions all read its own envelope costs one load.
    other: AtomicBool,
    /// The streams read in another envelope than the broker's.
    streams: RwLock<HashMap<String, Framing>>,
}

impl ReadEnvelopes {
    /// Records the envelope a subscription that has opened reads `stream` in.
    pub(crate) fn record(&self, stream: &str, framing: Framing) {
        let mut streams = self.streams.write().unwrap_or_else(PoisonError::into_inner);
        let replaced = match framing {
            Framing::Own => streams.remove(stream),
            framing => streams.insert(stream.to_owned(), framing),
        };
        self.other.store(!streams.is_empty(), Ordering::Relaxed);
        // The service's envelope may be behind the replaced entry, and its drop is not run
        // under the lock.
        drop(streams);
        drop(replaced);
    }

    /// The envelope `stream` is read in: the broker's own, unless a subscription said otherwise.
    ///
    /// The entry is handed out by value, so no code of a service's envelope runs under the
    /// table's lock.
    pub(crate) fn envelope_of(&self, stream: &str) -> Framing {
        if !self.other.load(Ordering::Relaxed) {
            return Framing::Own;
        }
        self.streams
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .get(stream)
            .cloned()
            .unwrap_or(Framing::Own)
    }
}

/// The streams a connected broker has an open subscription to.
#[derive(Debug, Default)]
pub(crate) struct ReadStreams {
    streams: Mutex<HashSet<String>>,
}

impl ReadStreams {
    /// Records that a subscription to `stream` opens, or refuses it when one is already open.
    pub(crate) fn claim(self: &Arc<Self>, stream: &str) -> Result<StreamClaim, KinesisError> {
        if !self.lock().insert(stream.to_owned()) {
            return Err(KinesisError::AlreadySubscribed {
                stream: stream.to_owned(),
            });
        }
        Ok(StreamClaim {
            streams: Arc::clone(self),
            stream: stream.to_owned(),
        })
    }

    fn lock(&self) -> MutexGuard<'_, HashSet<String>> {
        // A panic while the set is held leaves it consistent: every operation is one insert or
        // one remove.
        self.streams.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// One subscription's hold on its stream, given back when the subscription is dropped, so the
/// stream can be opened again on the same broker.
#[derive(Debug)]
pub(crate) struct StreamClaim {
    streams: Arc<ReadStreams>,
    stream: String,
}

impl Drop for StreamClaim {
    fn drop(&mut self) {
        self.streams.lock().remove(&self.stream);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_stream_is_read_in_the_envelope_recorded_last() {
        let envelopes = ReadEnvelopes::default();
        assert!(matches!(envelopes.envelope_of("orders"), Framing::Own));
        envelopes.record("orders", Framing::NoOp);
        envelopes.record("audit", Framing::Rsk);
        assert!(matches!(envelopes.envelope_of("orders"), Framing::NoOp));
        assert!(matches!(envelopes.envelope_of("other"), Framing::Own));
        envelopes.record("orders", Framing::Own);
        assert!(matches!(envelopes.envelope_of("orders"), Framing::Own));
        assert!(matches!(envelopes.envelope_of("audit"), Framing::Rsk));
    }

    #[test]
    fn a_stream_is_claimed_once_until_its_claim_is_dropped() {
        let streams = Arc::new(ReadStreams::default());
        let first = streams.claim("orders").expect("the first claim holds");
        assert!(matches!(
            streams.claim("orders"),
            Err(KinesisError::AlreadySubscribed { stream }) if stream == "orders"
        ));
        let other = streams
            .claim("audit")
            .expect("another stream is claimed on its own");
        drop(first);
        let again = streams
            .claim("orders")
            .expect("a dropped claim frees the stream");
        drop((other, again));
    }
}
