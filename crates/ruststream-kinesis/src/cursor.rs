//! The cursors a shard's reader opens at, and the iterator request each one becomes.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use aws_sdk_kinesis::operation::get_shard_iterator::builders::GetShardIteratorFluentBuilder;
use aws_sdk_kinesis::primitives::DateTime;
use aws_sdk_kinesis::types::ShardIteratorType;

use crate::lease::{LeaseKey, LeaseState, LeaseStore, SHARD_END};

#[cfg(doc)]
use crate::message::KinesisPosition;
use crate::track::Watermark;

/// A position every shard of the subscription can open at: the stream-wide half of
/// [`KinesisPosition`]. Kept apart from the shard-scoped forms so that "install this for the
/// whole subscription" cannot be handed a position that only one shard understands.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum StreamStart {
    Horizon,
    Latest,
    Timestamp(u64),
}

/// The cursor one shard's reader opens with, in the shapes the service's iterator types take.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum ShardStart {
    /// A position shared by the whole subscription.
    Stream(StreamStart),
    /// Redelivers exactly this record: a captured, pinned position.
    At(String),
    /// Resumes after this record: a stored checkpoint.
    After(String),
}

/// Whether a shard's reader picks up a reading its parents left off, or opens one of its own.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Lineage {
    /// The shard opens at the subscription's position: the stored checkpoint, a sought position,
    /// or the tip.
    Opens,
    /// A parent was read, to its end or until retention removed it, so whatever landed on this
    /// shard since the split follows what was delivered. Without a checkpoint the shard opens at
    /// its own beginning, as the vendor's consumer library opens a child: opening it at the tip
    /// would skip every record written to it before its reader started.
    Continues,
}

/// Where a shard's current reading started, as far as its reader knows, and whether the lease row
/// still has to learn it. One per reader, so it costs nothing per record beyond the flag's check.
#[derive(Debug, Default)]
pub(crate) struct Reading {
    /// The cursor that reads the shard again from where this reader started (see [`rewind_to`]).
    pub(crate) rewind: Option<ShardStart>,
    /// Whether the first record this reading reads is still to be recorded in the lease row, for
    /// the shard's next owner (see [`reopen_at`]).
    pub(crate) unrecorded: bool,
    /// Set for a reading a seek or a start position moved, while the lease row may still hold an
    /// earlier reading's checkpoint, which says nothing about this one (see [`reopen`]).
    ///
    /// [`reopen`]: Reading::reopen
    pub(crate) passed_over: Option<PassedOver>,
}

/// What a moved reading knows of the row's checkpoint.
#[derive(Debug, Clone)]
pub(crate) struct PassedOver {
    found: Found,
    /// Set once a checkpoint write of this reading has landed, by the settlement that made it
    /// (see [`Watermark::checkpoint_written`]). The row's value cannot tell that on its own: a
    /// reading may settle up to exactly the checkpoint it found.
    written: Arc<AtomicBool>,
}

/// The row's checkpoint as the reading found it.
#[derive(Debug, Clone)]
enum Found {
    Row(Option<String>),
    /// The store did not answer, so no checkpoint of the row is known to be this reading's. It
    /// reads again from its own place, which costs a redelivery and skips nothing.
    Unread,
}

impl PassedOver {
    /// Reads the row once, when a reading is moved.
    pub(crate) async fn look(store: &dyn LeaseStore, lease: &LeaseKey) -> Self {
        let found = store
            .read(lease)
            .await
            .map_or(Found::Unread, |row| Found::Row(row.checkpoint));
        Self {
            found,
            written: Arc::default(),
        }
    }

    /// Whether `checkpoint` is still an earlier reading's: this one has written none, and no
    /// other owner of the shard has moved the row on.
    fn still_holds(&self, checkpoint: Option<&String>) -> bool {
        !self.written.load(Ordering::Acquire)
            && match &self.found {
                Found::Row(seen) => seen.as_ref() == checkpoint,
                Found::Unread => true,
            }
    }
}

impl Reading {
    /// The watermark this reading's records are delivered under.
    pub(crate) fn watermark(&self) -> Arc<Watermark> {
        let written = self.passed_over.as_ref();
        Arc::new(Watermark::marking(
            written.map(|passed| Arc::clone(&passed.written)),
        ))
    }

    /// Where the shard opens again, given its lease row; `None` when it is finished.
    ///
    /// Until a moved reading has written a checkpoint and while it finds the row as it was,
    /// neither the checkpoint nor the opening there is its own, and it goes back to where it was
    /// put or to its first record. A checkpoint it wrote, or one another owner of the shard moved,
    /// wins as any does (see [`reopen_at`]).
    pub(crate) fn reopen(
        &mut self,
        row: LeaseState,
        lineage: Lineage,
        installed: Option<StreamStart>,
    ) -> Option<Reopened> {
        if let (Some(passed), Some(rewind)) = (&self.passed_over, &self.rewind)
            && passed.still_holds(row.checkpoint.as_ref())
        {
            return Some(Reopened {
                start: rewind.clone(),
                recorded: false,
            });
        }
        // A reading at the tip that read nothing names no place to go back to: the row's
        // checkpoint, behind the tip, costs a redelivery, and the tip would skip records.
        self.passed_over = None;
        if row.checkpoint.as_deref() == Some(SHARD_END) {
            return None;
        }
        // A shard with a checkpoint resumes from it whatever the row says of the opening, and one
        // that reopens at the recorded opening has it recorded already.
        let recorded = row.checkpoint.is_some() || row.opened_at.is_some();
        let start = reopen_at(
            row.checkpoint,
            row.opened_at,
            self.rewind.as_ref(),
            lineage,
            installed,
        );
        Some(Reopened { start, recorded })
    }
}

/// Where [`Reading::reopen`] opens the shard.
pub(crate) struct Reopened {
    pub(crate) start: ShardStart,
    /// Whether the lease row already names a place for the shard's next owner.
    pub(crate) recorded: bool,
}

/// Points a `GetShardIterator` request at a cursor.
pub(crate) fn iterator_at(
    request: GetShardIteratorFluentBuilder,
    start: &ShardStart,
) -> GetShardIteratorFluentBuilder {
    match start {
        ShardStart::Stream(StreamStart::Latest) => {
            request.shard_iterator_type(ShardIteratorType::Latest)
        }
        ShardStart::Stream(StreamStart::Horizon) => {
            request.shard_iterator_type(ShardIteratorType::TrimHorizon)
        }
        ShardStart::Stream(StreamStart::Timestamp(millis)) => request
            .shard_iterator_type(ShardIteratorType::AtTimestamp)
            .timestamp(DateTime::from_millis(
                i64::try_from(*millis).unwrap_or(i64::MAX),
            )),
        ShardStart::At(sequence) => request
            .shard_iterator_type(ShardIteratorType::AtSequenceNumber)
            .starting_sequence_number(sequence),
        ShardStart::After(sequence) => request
            .shard_iterator_type(ShardIteratorType::AfterSequenceNumber)
            .starting_sequence_number(sequence),
    }
}

/// The cursor a shard's reader opens at: when it starts, and when it lost its iterator.
///
/// The stored checkpoint wins: what was settled is not read again. Without one, the shard opens at
/// the first record its latest reading read (`opened_at`, kept in the lease row), so a takeover by
/// another instance loses none of what the previous owner read and had not settled. A reading
/// that has not recorded one yet goes back to where this reader started reading (`rewind`). Only a
/// shard nobody read falls to its lineage: a child of a consumed parent opens at its own
/// beginning, any other shard at the subscription's position or the tip.
fn reopen_at(
    checkpoint: Option<String>,
    opened_at: Option<String>,
    rewind: Option<&ShardStart>,
    lineage: Lineage,
    installed: Option<StreamStart>,
) -> ShardStart {
    match (checkpoint, opened_at, rewind, lineage, installed) {
        (Some(sequence), ..) => ShardStart::After(sequence),
        (None, Some(sequence), ..) => ShardStart::At(sequence),
        (None, None, Some(rewind), ..) => rewind.clone(),
        (None, None, None, Lineage::Continues, Some(StreamStart::Timestamp(millis))) => {
            ShardStart::Stream(StreamStart::Timestamp(millis))
        }
        (None, None, None, Lineage::Continues, _) => ShardStart::Stream(StreamStart::Horizon),
        (None, None, None, Lineage::Opens, installed) => {
            ShardStart::Stream(installed.unwrap_or(StreamStart::Latest))
        }
    }
}

/// The cursor that reads the shard again from `start` later on, if there is one.
///
/// The tip moves, so a reader that opened there has no position to go back to until it reads its
/// first record; every other cursor names the same place each time it is fetched.
pub(crate) fn rewind_to(start: &ShardStart) -> Option<ShardStart> {
    match start {
        ShardStart::Stream(StreamStart::Latest) => None,
        other => Some(other.clone()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A reader that opened at the tip and lost its iterator before any record was settled has no
    /// checkpoint to go back to. The tip has moved on since it opened, so reopening there would
    /// skip every record it had not yet handed out; it goes back to the first record it read.
    #[test]
    fn a_reader_without_a_checkpoint_reopens_at_the_first_record_it_read() {
        let first =
            ShardStart::At("49590338271490256608559692538361571095921575989136588898".into());
        assert_eq!(
            reopen_at(None, None, Some(&first), Lineage::Opens, None),
            first
        );
        assert_eq!(
            reopen_at(
                None,
                None,
                Some(&first),
                Lineage::Opens,
                Some(StreamStart::Latest)
            ),
            first
        );
    }

    /// What was settled is not read again: the checkpoint wins over where the reader started.
    #[test]
    fn the_checkpoint_wins_over_where_the_reader_started() {
        let first = ShardStart::At("1".into());
        assert_eq!(
            reopen_at(
                Some("7".into()),
                Some("3".into()),
                Some(&first),
                Lineage::Opens,
                None
            ),
            ShardStart::After("7".into())
        );
    }

    /// Another instance read the shard and stopped before it checkpointed. The lease row says
    /// where that reading opened, and the new owner opens there: neither the tip of a `latest`
    /// subscription, which would skip what the previous owner read, nor the horizon, which would
    /// replay the whole shard.
    #[test]
    fn a_takeover_without_a_checkpoint_opens_where_the_previous_reading_opened() {
        for installed in [None, Some(StreamStart::Latest), Some(StreamStart::Horizon)] {
            assert_eq!(
                reopen_at(None, Some("17".into()), None, Lineage::Opens, installed),
                ShardStart::At("17".into())
            );
        }
        assert_eq!(
            reopen_at(None, Some("17".into()), None, Lineage::Continues, None),
            ShardStart::At("17".into())
        );
    }

    /// A row written before the opening was recorded reads as none: the shard opens as it did.
    #[test]
    fn a_row_without_an_opening_opens_at_the_subscription_position() {
        assert_eq!(
            reopen_at(None, None, None, Lineage::Opens, None),
            ShardStart::Stream(StreamStart::Latest)
        );
        assert_eq!(
            reopen_at(None, None, None, Lineage::Opens, Some(StreamStart::Horizon)),
            ShardStart::Stream(StreamStart::Horizon)
        );
    }

    /// The tip is where a reader is told to start, not a place it can return to.
    #[test]
    fn the_tip_is_no_place_to_rewind_to() {
        assert_eq!(rewind_to(&ShardStart::Stream(StreamStart::Latest)), None);
        assert_eq!(
            rewind_to(&ShardStart::Stream(StreamStart::Horizon)),
            Some(ShardStart::Stream(StreamStart::Horizon))
        );
        assert_eq!(
            rewind_to(&ShardStart::After("7".into())),
            Some(ShardStart::After("7".into()))
        );
    }
}
