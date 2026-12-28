//! The cursors a shard's reader opens at, and the iterator request each one becomes.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use aws_sdk_kinesis::operation::get_shard_iterator::builders::GetShardIteratorFluentBuilder;
use aws_sdk_kinesis::primitives::DateTime;
use aws_sdk_kinesis::types::ShardIteratorType;

use crate::clock::ServerClock;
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
    /// The tip, asked for at this time of the service's clock, in milliseconds since the epoch:
    /// where a reading at the tip reopens while it has read nothing.
    TipAsked(u64),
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
    /// Where the shard is read again from while its lease row names no later place: the sequence
    /// or the stream position this reading opened at; for one that opened at the tip, the time
    /// the tip was asked for, then the first record it read. `None` before the first open, the
    /// tip excepted, whose time is kept before the service answers.
    pub(crate) rewind: Option<ShardStart>,
    /// Set for a shard the subscription's first pass left unopened: when the tip was asked for,
    /// which it opens at instead of the tip.
    pub(crate) missed: Option<u64>,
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
    /// The first record of a reading at the tip is where it started, a better place to go back
    /// to than the time it was asked for.
    pub(crate) fn first_record(&mut self, sequence: &str) {
        if matches!(self.rewind, Some(ShardStart::TipAsked(_))) {
            self.rewind = Some(ShardStart::At(sequence.to_owned()));
        }
    }

    /// Whether a seek or a start position moved this reading off the checkpoint of `row` and
    /// nothing has settled since.
    pub(crate) fn is_moved(&self, row: &LeaseState) -> bool {
        self.passed_over
            .as_ref()
            .is_some_and(|passed| passed.still_holds(row.checkpoint.as_ref()))
    }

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
        // The row has moved on since the reading was moved, so it says where the shard goes on.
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
        let start = match (start, self.missed) {
            (ShardStart::Stream(StreamStart::Latest), Some(asked)) => ShardStart::TipAsked(asked),
            (start, _) => start,
        };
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
        ShardStart::Stream(StreamStart::Timestamp(millis)) | ShardStart::TipAsked(millis) => {
            request
                .shard_iterator_type(ShardIteratorType::AtTimestamp)
                .timestamp(DateTime::from_millis(
                    i64::try_from(*millis).unwrap_or(i64::MAX),
                ))
        }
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

/// Where a reading that opened at `start` goes back to while it has read nothing. The tip is no
/// place, so it is the time it is asked for: taken before the request, so that an attempt the
/// service refuses, or never answers, has it too.
pub(crate) fn rewind_to(start: &ShardStart, clock: &ServerClock) -> ShardStart {
    match start {
        ShardStart::Stream(StreamStart::Latest) => ShardStart::TipAsked(clock.now()),
        other => other.clone(),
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

    /// The tip is no place to come back to, so a reading at it goes back to when it was asked
    /// for. Everything else is its own place.
    #[test]
    fn the_tip_is_gone_back_to_by_the_time_it_was_asked_for() {
        let clock = ServerClock::default();
        assert!(matches!(
            rewind_to(&ShardStart::Stream(StreamStart::Latest), &clock),
            ShardStart::TipAsked(_)
        ));
        for start in [
            ShardStart::Stream(StreamStart::Horizon),
            ShardStart::After("7".into()),
            ShardStart::TipAsked(5),
        ] {
            assert_eq!(rewind_to(&start, &clock), start);
        }
    }

    /// A shard the first pass left unopened has the time in place of the tip, and of nothing
    /// else: a start position of the user's and a split's child open as they would have.
    #[test]
    fn a_missed_shard_takes_the_time_only_in_place_of_the_tip() {
        let opened = |lineage, installed| {
            let mut reading = Reading {
                missed: Some(5),
                ..Reading::default()
            };
            let reopened = reading.reopen(LeaseState::default(), lineage, installed);
            reopened.expect("an unfinished shard").start
        };
        assert_eq!(opened(Lineage::Opens, None), ShardStart::TipAsked(5));
        let horizon = ShardStart::Stream(StreamStart::Horizon);
        assert_eq!(opened(Lineage::Opens, Some(StreamStart::Horizon)), horizon);
        assert_eq!(opened(Lineage::Continues, None), horizon);
    }

    /// The first record takes the place of the time of a tip, and of nothing else.
    #[test]
    fn the_first_record_replaces_the_time_of_the_tip() {
        let at = |rewind| {
            let mut reading = Reading {
                rewind: Some(rewind),
                ..Reading::default()
            };
            reading.first_record("101");
            reading.first_record("102");
            reading.rewind
        };
        assert_eq!(
            at(ShardStart::TipAsked(5)),
            Some(ShardStart::At("101".into()))
        );
        let time = ShardStart::Stream(StreamStart::Timestamp(5));
        assert_eq!(at(time.clone()), Some(time));
    }
}

/// A read from the tip that has read nothing keeps the time it was asked for, whatever breaks it.
#[cfg(test)]
mod tip {
    use std::pin::pin;
    use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    use aws_config::{BehaviorVersion, Region, SdkConfig};
    use aws_sdk_kinesis::config::{Credentials, SharedCredentialsProvider};
    use aws_sdk_kinesis::primitives::{DateTime, DateTimeFormat};
    use aws_smithy_http_client::test_util::infallible_client_fn;
    use aws_smithy_types::base64;
    use aws_smithy_types::body::SdkBody;
    use aws_smithy_types::retry::RetryConfig;
    use futures::future::BoxFuture;
    use futures::{Stream, StreamExt};
    use ruststream::{IncomingMessage, Seekable, Seeker, Settle, Subscriber};
    use serde_json::{Value, json};
    use tokio::runtime::Handle;
    use tokio::time::{Instant, sleep, timeout};

    use crate::broker::Core;
    use crate::claim::ReadStreams;
    use crate::clients::{Overrides, RuntimeClients};
    use crate::envelope::NoOp;
    use crate::error::KinesisError;
    use crate::fan_out::reader::FanOutReader;
    use crate::fan_out::recordings::{Frame, subscribed};
    use crate::lease::{LeaseError, LeaseKey, LeaseState, LeaseStore, MemoryLeaseStore};
    use crate::message::KinesisPosition;
    use crate::stream::KinesisStream;
    use crate::subscriber::{KinesisSubscriber, ShardReader};

    /// The service's time when a test begins, in milliseconds.
    const SERVER_EPOCH: u64 = 1_000_000_000_000;

    /// The two ways a shard is read.
    #[derive(Debug, Clone, Copy)]
    enum Form {
        Polling,
        FanOut,
    }

    fn json_response(status: u16, body: &Value) -> http::Response<SdkBody> {
        http::Response::builder()
            .status(status)
            .header("content-type", "application/x-amz-json-1.1")
            .body(SdkBody::from(body.to_string()))
            .expect("a response builds")
    }

    /// What `stream` delivers until it has been quiet for `quiet`, acknowledged if `ack`.
    async fn drained<Delivery: IncomingMessage + Settle>(
        stream: &mut (impl Stream<Item = Result<Delivery, KinesisError>> + Unpin),
        quiet: Duration,
        ack: bool,
    ) -> Vec<String> {
        let mut seen = Vec::new();
        while let Ok(Some(delivery)) = timeout(quiet, stream.next()).await {
            let Ok(delivery) = delivery else { continue };
            seen.push(String::from_utf8_lossy(delivery.payload()).into_owned());
            if ack {
                delivery.ack().await.expect("the checkpoint is written");
            }
        }
        seen
    }

    /// Waits for the reader of `s` to let its lease go, and takes and releases it as `owner`.
    async fn taken(store: &MemoryLeaseStore, owner: &str) {
        let key = LeaseKey::new("orders", "s");
        let taking = async {
            while !store
                .acquire(&key, owner, Duration::from_mins(1))
                .await
                .expect("the store answers")
            {
                sleep(Duration::from_millis(100)).await;
            }
        };
        timeout(Duration::from_secs(60), taking)
            .await
            .expect("the reader lets go");
        store.release(&key, owner).await.expect("released");
    }

    /// A quiet shard `s` whose service publishes one record, and refuses calls, at exact calls of
    /// one operation. A record's sequence number is `100 + n`, and the tip is the last of them.
    struct Quiet {
        /// The operation whose calls are counted.
        op: &'static str,
        /// The calls of it that are refused, with this error.
        refused: std::ops::Range<usize>,
        error: &'static str,
        /// The call of it before whose answer the record is published.
        publish_at: Option<usize>,
        /// A quiet subscription at the tip reports the continuation "0".
        zero_continuation: bool,
        calls: AtomicUsize,
        published: AtomicUsize,
        starts: Mutex<Vec<String>>,
        /// The next read of records finds its iterator expired.
        expire: AtomicBool,
        /// When the service's clock stood at [`SERVER_EPOCH`].
        since: Instant,
        /// How long this machine slept, in milliseconds: the service's clock alone moved on.
        slept: AtomicU64,
        /// The service's time of the record.
        published_at: AtomicU64,
    }

    impl Quiet {
        fn new(op: &'static str) -> Self {
            Self {
                op,
                refused: 0..0,
                error: "InvalidArgumentException",
                publish_at: None,
                zero_continuation: false,
                calls: AtomicUsize::new(0),
                published: AtomicUsize::new(0),
                starts: Mutex::default(),
                expire: AtomicBool::new(false),
                since: Instant::now(),
                slept: AtomicU64::new(0),
                published_at: AtomicU64::new(0),
            }
        }

        /// The service's clock, in milliseconds: years away from the clock of this process.
        fn now(&self) -> u64 {
            SERVER_EPOCH
                + u64::try_from(self.since.elapsed().as_millis()).expect("a short test")
                + self.slept.load(Ordering::SeqCst)
        }

        fn publish(&self) {
            self.published_at.store(self.now(), Ordering::SeqCst);
            self.published.store(1, Ordering::SeqCst);
        }

        /// The one answer every call gets, dated by the service's clock.
        fn answer(&self, request: &http::Request<SdkBody>) -> http::Response<SdkBody> {
            let seconds = i64::try_from(self.now() / 1000).expect("a date");
            let date = DateTime::from_secs(seconds)
                .fmt(DateTimeFormat::HttpDate)
                .expect("a date formats");
            let mut response = self.undated(request);
            response
                .headers_mut()
                .insert("date", date.parse().expect("a header value"));
            response
        }

        /// How many records precede the position of `kind` and `sequence`.
        fn read_from(&self, kind: &Value, sequence: &Value, timestamp: &Value) -> usize {
            let kind = kind.as_str().expect("a position has a type");
            let sequence = sequence.as_str();
            // Seconds since the epoch, with a fraction.
            let asked = timestamp
                .as_f64()
                .map(|at| Duration::from_secs_f64(at).as_millis());
            let at = sequence
                .map(str::to_owned)
                .or_else(|| asked.map(|at| at.to_string()));
            self.starts
                .lock()
                .expect("the log")
                .push(at.map_or_else(|| kind.to_owned(), |at| format!("{kind} {at}")));
            let number = || {
                sequence
                    .expect("a sequence")
                    .parse::<usize>()
                    .expect("a number")
            };
            match kind {
                "LATEST" => self.published.load(Ordering::SeqCst),
                "AT_SEQUENCE_NUMBER" => number() - 101,
                "AFTER_SEQUENCE_NUMBER" => number() - 100,
                "AT_TIMESTAMP" => {
                    let asked = asked.expect("a time");
                    let published_at = u128::from(self.published_at.load(Ordering::SeqCst));
                    if asked <= published_at {
                        0
                    } else {
                        self.published.load(Ordering::SeqCst)
                    }
                }
                _ => 0,
            }
        }

        fn undated(&self, request: &http::Request<SdkBody>) -> http::Response<SdkBody> {
            let target = request.headers()["x-amz-target"].to_str().expect("text");
            let op = target.rsplit('.').next().expect("an operation");
            if op == "ListShards" {
                if op == self.op
                    && self
                        .refused
                        .contains(&self.calls.fetch_add(1, Ordering::SeqCst))
                {
                    return json_response(400, &json!({ "__type": self.error }));
                }
                let shard = json!({
                    "ShardId": "s",
                    "HashKeyRange": { "StartingHashKey": "0", "EndingHashKey": "9" },
                    "SequenceNumberRange": { "StartingSequenceNumber": "1" },
                });
                return json_response(200, &json!({ "Shards": [shard] }));
            }
            let body: Value = serde_json::from_slice(request.body().bytes().expect("JSON"))
                .expect("a request is JSON");
            // Logged before the call may be refused: a refused attempt asked for a position too.
            let read = match op {
                "GetShardIterator" => Some(self.read_from(
                    &body["ShardIteratorType"],
                    &body["StartingSequenceNumber"],
                    &body["Timestamp"],
                )),
                "SubscribeToShard" => {
                    let position = &body["StartingPosition"];
                    Some(self.read_from(
                        &position["Type"],
                        &position["SequenceNumber"],
                        &position["Timestamp"],
                    ))
                }
                _ => None,
            };
            if op == self.op {
                let call = self.calls.fetch_add(1, Ordering::SeqCst);
                if self.publish_at == Some(call) {
                    self.publish();
                }
                if self.refused.contains(&call) {
                    return json_response(400, &json!({ "__type": self.error }));
                }
            }
            if op == "GetRecords" && self.expire.swap(false, Ordering::SeqCst) {
                return json_response(400, &json!({ "__type": "ExpiredIteratorException" }));
            }
            if op == "GetShardIterator" {
                let read = read.expect("a position");
                return json_response(200, &json!({ "ShardIterator": read.to_string() }));
            }
            let published = self.published.load(Ordering::SeqCst);
            if op == "GetRecords" {
                let read: usize = body["ShardIterator"]
                    .as_str()
                    .and_then(|read| read.parse().ok())
                    .expect("an iterator");
                let records: Vec<Value> = (read < published)
                    .then(|| {
                        json!({
                            "SequenceNumber": "101",
                            "Data": base64::encode("1"),
                            "PartitionKey": "k",
                        })
                    })
                    .into_iter()
                    .collect();
                return json_response(
                    200,
                    &json!({ "Records": records, "NextShardIterator": published.to_string() }),
                );
            }
            let read = read.expect("a position");
            let records: &'static [(&str, &str)] = if read < published {
                &[("101", "1")]
            } else {
                &[]
            };
            let continuation = if published > 0 {
                "101"
            } else if self.zero_continuation {
                "0"
            } else {
                "100"
            };
            subscribed(&[Frame::Event(records, Some(continuation))])
        }
    }

    async fn over_quiet<Store: LeaseStore + 'static>(
        form: Form,
        store: &Arc<Store>,
        shard: &Arc<Quiet>,
    ) -> KinesisSubscriber<NoOp> {
        let shard = Arc::clone(shard);
        let config = SdkConfig::builder()
            .behavior_version(BehaviorVersion::latest())
            .region(Region::new("us-east-1"))
            .credentials_provider(SharedCredentialsProvider::new(Credentials::new(
                "test", "test", None, None, "test",
            )))
            .retry_config(RetryConfig::disabled())
            .http_client(infallible_client_fn(move |request| shard.answer(&request)))
            .build();
        let runtime = Handle::current();
        let core = Arc::new(Core {
            client: RuntimeClients::homed(config, Overrides::default(), &runtime),
            store: Arc::clone(store) as Arc<dyn LeaseStore>,
            owner: "instance-a".to_owned(),
            closed: false.into(),
            runtime,
        });
        let claim = Arc::new(ReadStreams::default())
            .claim("orders")
            .expect("the stream is free");
        let reader = match form {
            Form::Polling => ShardReader::Poll,
            Form::FanOut => ShardReader::FanOut(FanOutReader::new(
                core.client.home().clone(),
                "arn:aws:kinesis:us-east-1:000000000000:stream/orders/consumer/billing:1".into(),
            )),
        };
        KinesisSubscriber::open_with(&core, KinesisStream::new("orders"), claim, NoOp, reader).await
    }

    /// Reads for a minute: the one published record has to arrive.
    async fn arrives(form: Form, shard: Quiet) {
        let shard = Arc::new(shard);
        let store = Arc::new(MemoryLeaseStore::default());
        let mut subscriber = over_quiet(form, &store, &shard).await;
        let mut stream = pin!(subscriber.stream());
        let seen = drained(&mut stream, Duration::from_secs(60), true).await;
        let starts = shard.starts.lock().expect("the log").clone();
        assert_eq!(shard.published.load(Ordering::SeqCst), 1, "published");
        assert_eq!(seen, ["1"], "{form:?}: opened at {starts:?}");
    }

    #[tokio::test(start_paused = true)]
    async fn quiet_renewed_subscription_with_a_continuation() {
        let mut shard = Quiet::new("SubscribeToShard");
        shard.publish_at = Some(1);
        arrives(Form::FanOut, shard).await;
    }

    #[tokio::test(start_paused = true)]
    async fn quiet_renewed_subscription_with_a_zero_continuation() {
        let mut shard = Quiet::new("SubscribeToShard");
        shard.publish_at = Some(1);
        shard.zero_continuation = true;
        arrives(Form::FanOut, shard).await;
    }

    #[tokio::test(start_paused = true)]
    async fn quiet_polling_reader_retries_a_failed_read() {
        let mut shard = Quiet::new("GetRecords");
        (shard.refused, shard.publish_at) = (1..2, Some(1));
        arrives(Form::Polling, shard).await;
    }

    #[tokio::test(start_paused = true)]
    async fn quiet_polling_reader_with_an_expired_iterator() {
        let mut shard = Quiet::new("GetRecords");
        (shard.refused, shard.publish_at) = (1..2, Some(1));
        shard.error = "ExpiredIteratorException";
        arrives(Form::Polling, shard).await;
    }

    #[tokio::test(start_paused = true)]
    async fn quiet_polling_reader_that_gave_up() {
        let mut shard = Quiet::new("GetRecords");
        (shard.refused, shard.publish_at) = (1..12, Some(11));
        arrives(Form::Polling, shard).await;
    }

    #[tokio::test(start_paused = true)]
    async fn quiet_fan_out_reader_that_gave_up() {
        let mut shard = Quiet::new("SubscribeToShard");
        (shard.refused, shard.publish_at) = (1..12, Some(11));
        arrives(Form::FanOut, shard).await;
    }

    #[tokio::test(start_paused = true)]
    async fn quiet_polling_reader_refused_its_first_iterator() {
        let mut shard = Quiet::new("GetShardIterator");
        (shard.refused, shard.publish_at) = (0..1, Some(0));
        arrives(Form::Polling, shard).await;
    }

    #[tokio::test(start_paused = true)]
    async fn quiet_fan_out_reader_refused_its_first_subscription() {
        let mut shard = Quiet::new("SubscribeToShard");
        (shard.refused, shard.publish_at) = (0..1, Some(0));
        shard.error = "LimitExceededException";
        arrives(Form::FanOut, shard).await;
    }

    /// A store whose first renewal finds the lease gone, as the record is published.
    struct LostOnce {
        store: MemoryLeaseStore,
        lost: AtomicBool,
        shard: Arc<Quiet>,
    }

    impl LeaseStore for LostOnce {
        fn acquire<'a>(
            &'a self,
            key: &'a LeaseKey,
            owner: &'a str,
            ttl: Duration,
        ) -> BoxFuture<'a, Result<bool, LeaseError>> {
            self.store.acquire(key, owner, ttl)
        }

        fn renew<'a>(
            &'a self,
            key: &'a LeaseKey,
            owner: &'a str,
            ttl: Duration,
        ) -> BoxFuture<'a, Result<bool, LeaseError>> {
            if !self.lost.swap(true, Ordering::SeqCst) {
                self.shard.publish();
                return Box::pin(async move {
                    self.store.release(key, owner).await?;
                    Ok(false)
                });
            }
            self.store.renew(key, owner, ttl)
        }

        fn checkpoint<'a>(
            &'a self,
            key: &'a LeaseKey,
            owner: &'a str,
            sequence: &'a str,
        ) -> BoxFuture<'a, Result<bool, LeaseError>> {
            self.store.checkpoint(key, owner, sequence)
        }

        fn record_opened_at<'a>(
            &'a self,
            key: &'a LeaseKey,
            owner: &'a str,
            sequence: &'a str,
        ) -> BoxFuture<'a, Result<bool, LeaseError>> {
            self.store.record_opened_at(key, owner, sequence)
        }

        fn read<'a>(&'a self, key: &'a LeaseKey) -> BoxFuture<'a, Result<LeaseState, LeaseError>> {
            self.store.read(key)
        }

        fn release<'a>(
            &'a self,
            key: &'a LeaseKey,
            owner: &'a str,
        ) -> BoxFuture<'a, Result<(), LeaseError>> {
            self.store.release(key, owner)
        }
    }

    /// The same instance loses the lease and takes the shard again. The record is published at
    /// the loss, after the reading that is lost had opened.
    async fn arrives_after_a_lost_lease(form: Form) {
        let shard = Arc::new(Quiet::new("none"));
        let store = Arc::new(LostOnce {
            store: MemoryLeaseStore::default(),
            lost: AtomicBool::new(false),
            shard: Arc::clone(&shard),
        });
        let mut subscriber = over_quiet(form, &store, &shard).await;
        let mut stream = pin!(subscriber.stream());
        let seen = drained(&mut stream, Duration::from_secs(60), true).await;
        let starts = shard.starts.lock().expect("the log").clone();
        assert!(store.lost.load(Ordering::SeqCst), "the lease was lost");
        // A polling reader may have read the record before the renewal; a skip shows as none.
        assert_eq!(seen, ["1"], "{form:?}: opened at {starts:?}");
    }

    #[tokio::test(start_paused = true)]
    async fn quiet_polling_reader_that_lost_its_lease() {
        arrives_after_a_lost_lease(Form::Polling).await;
    }

    #[tokio::test(start_paused = true)]
    async fn quiet_fan_out_reader_that_lost_its_lease() {
        arrives_after_a_lost_lease(Form::FanOut).await;
    }

    /// Another run over the same durable rows: a shard with no checkpoint opens at the end, so
    /// what was published while none was up is not read.
    #[tokio::test(start_paused = true)]
    async fn quiet_shard_taken_up_by_the_next_run() {
        for form in [Form::Polling, Form::FanOut] {
            let shard = Arc::new(Quiet::new("none"));
            let store = Arc::new(MemoryLeaseStore::default());
            {
                let mut first = over_quiet(form, &store, &shard).await;
                let mut stream = pin!(first.stream());
                let early = drained(&mut stream, Duration::from_secs(2), true).await;
                assert!(early.is_empty(), "{early:?}");
            }
            taken(&store, "probe").await;
            shard.publish();
            shard.starts.lock().expect("the log").clear();
            let mut next = over_quiet(form, &store, &shard).await;
            let mut stream = pin!(next.stream());
            let seen = drained(&mut stream, Duration::from_secs(60), true).await;
            let starts = shard.starts.lock().expect("the log").clone();
            assert!(seen.is_empty(), "{form:?}: {seen:?}, opened at {starts:?}");
            assert_eq!(
                starts.first().map(String::as_str),
                Some("LATEST"),
                "{form:?}"
            );
        }
    }

    /// Every attempt after the first asks for the time of the first one: neither a later refusal
    /// nor the attempt that succeeds moves it.
    #[tokio::test(start_paused = true)]
    async fn the_tip_is_asked_again_from_the_time_of_the_first_attempt() {
        for (form, op) in [
            (Form::Polling, "GetShardIterator"),
            (Form::FanOut, "SubscribeToShard"),
        ] {
            let mut shard = Quiet::new(op);
            (shard.refused, shard.publish_at) = (0..3, Some(2));
            shard.zero_continuation = true;
            let shard = Arc::new(shard);
            let store = Arc::new(MemoryLeaseStore::default());
            let mut subscriber = over_quiet(form, &store, &shard).await;
            let mut stream = pin!(subscriber.stream());
            let seen = drained(&mut stream, Duration::from_secs(60), true).await;
            let starts = shard.starts.lock().expect("the log").clone();
            assert_eq!(seen, ["1"], "{form:?}: opened at {starts:?}");
            let asked = format!("AT_TIMESTAMP {SERVER_EPOCH}");
            assert_eq!(starts[0], "LATEST", "{form:?}");
            assert_eq!(starts[1..4], [asked.as_str(); 3], "{form:?}");
        }
    }

    /// A seek to the tip asks for the tip anew, so what a later break reopens at is the time of
    /// the seek, not the time the subscription opened.
    #[tokio::test(start_paused = true)]
    async fn a_seek_to_the_tip_takes_the_time_of_the_seek() {
        for form in [Form::Polling, Form::FanOut] {
            let mut shard = Quiet::new("none");
            shard.zero_continuation = true;
            let shard = Arc::new(shard);
            let store = Arc::new(MemoryLeaseStore::default());
            let mut subscriber = over_quiet(form, &store, &shard).await;
            let seeker = subscriber.seeker();
            let mut stream = pin!(subscriber.stream());
            let early = drained(&mut stream, Duration::from_secs(100), true).await;
            assert!(early.is_empty(), "{early:?}");
            seeker
                .seek(KinesisPosition::Latest)
                .await
                .expect("the service takes the tip");
            shard.starts.lock().expect("the log").clear();
            shard.expire.store(true, Ordering::SeqCst);
            let quiet = drained(&mut stream, Duration::from_secs(30), true).await;
            assert!(quiet.is_empty(), "{quiet:?}");
            let starts = shard.starts.lock().expect("the log").clone();
            let times: Vec<u64> = starts
                .iter()
                .filter_map(|start| start.strip_prefix("AT_TIMESTAMP "))
                .map(|at| at.parse().expect("a time"))
                .collect();
            let sought = SERVER_EPOCH + 100_000..SERVER_EPOCH + 110_000;
            assert!(
                !times.is_empty() && times.iter().all(|at| sought.contains(at)),
                "{form:?}: opened at {starts:?}"
            );
        }
    }

    /// A store that fails one call of its `read` or its `acquire`, counted from the first.
    struct FailsOnce {
        store: MemoryLeaseStore,
        op: &'static str,
        at: usize,
        calls: AtomicUsize,
    }

    impl FailsOnce {
        fn fails(&self, op: &str) -> bool {
            op == self.op && self.calls.fetch_add(1, Ordering::SeqCst) == self.at
        }
    }

    impl LeaseStore for FailsOnce {
        fn acquire<'a>(
            &'a self,
            key: &'a LeaseKey,
            owner: &'a str,
            ttl: Duration,
        ) -> BoxFuture<'a, Result<bool, LeaseError>> {
            if self.fails("acquire") {
                return Box::pin(async { Err(LeaseError::from("the table is away")) });
            }
            self.store.acquire(key, owner, ttl)
        }

        fn renew<'a>(
            &'a self,
            key: &'a LeaseKey,
            owner: &'a str,
            ttl: Duration,
        ) -> BoxFuture<'a, Result<bool, LeaseError>> {
            self.store.renew(key, owner, ttl)
        }

        fn checkpoint<'a>(
            &'a self,
            key: &'a LeaseKey,
            owner: &'a str,
            sequence: &'a str,
        ) -> BoxFuture<'a, Result<bool, LeaseError>> {
            self.store.checkpoint(key, owner, sequence)
        }

        fn record_opened_at<'a>(
            &'a self,
            key: &'a LeaseKey,
            owner: &'a str,
            sequence: &'a str,
        ) -> BoxFuture<'a, Result<bool, LeaseError>> {
            self.store.record_opened_at(key, owner, sequence)
        }

        fn read<'a>(&'a self, key: &'a LeaseKey) -> BoxFuture<'a, Result<LeaseState, LeaseError>> {
            if self.fails("read") {
                return Box::pin(async { Err(LeaseError::from("the table is away")) });
            }
            self.store.read(key)
        }

        fn release<'a>(
            &'a self,
            key: &'a LeaseKey,
            owner: &'a str,
        ) -> BoxFuture<'a, Result<(), LeaseError>> {
            self.store.release(key, owner)
        }
    }

    /// `subscribe` answers `Ok` whatever kept the first pass from opening a shard, so what is
    /// published from then on is read once the shard is opened: it asks for the time of the
    /// subscription, not for a tip that has moved past it.
    #[tokio::test(start_paused = true)]
    async fn a_shard_the_first_pass_did_not_open_is_read_from_when_the_subscription_began() {
        // What fails, and on which of its calls: the row read before the lease, the row read
        // for the iterator or the subscription, the lease, the listing.
        for (op, at) in [("read", 0), ("read", 1), ("acquire", 0), ("ListShards", 0)] {
            for form in [Form::Polling, Form::FanOut] {
                let mut shard = Quiet::new(op);
                if op == "ListShards" {
                    shard.refused = 0..1;
                }
                let shard = Arc::new(shard);
                let store = Arc::new(FailsOnce {
                    store: MemoryLeaseStore::default(),
                    op,
                    at,
                    calls: AtomicUsize::new(0),
                });
                let mut subscriber = over_quiet(form, &store, &shard).await;
                shard.publish();
                let mut stream = pin!(subscriber.stream());
                let seen = drained(&mut stream, Duration::from_secs(60), true).await;
                let starts = shard.starts.lock().expect("the log").clone();
                assert_eq!(seen, ["1"], "{form:?} {op} {at}: opened at {starts:?}");
                assert_eq!(
                    starts[0],
                    format!("AT_TIMESTAMP {SERVER_EPOCH}"),
                    "{form:?} {op} {at}"
                );
            }
        }
    }

    /// The same for a shard another instance held at the start and let go without a word in its
    /// row: it read nothing. A seek to the tip meanwhile is where the shard opens instead.
    #[tokio::test(start_paused = true)]
    async fn a_shard_another_instance_held_at_the_start_is_read_from_when_the_tip_was_asked() {
        for seek in [false, true] {
            for form in [Form::Polling, Form::FanOut] {
                let shard = Arc::new(Quiet::new("none"));
                let store = Arc::new(MemoryLeaseStore::default());
                let key = LeaseKey::new("orders", "s");
                assert!(
                    store
                        .acquire(&key, "other", Duration::from_hours(1))
                        .await
                        .expect("the store answers")
                );
                let mut subscriber = over_quiet(form, &store, &shard).await;
                let seeker = subscriber.seeker();
                let mut stream = pin!(subscriber.stream());
                let mut asked = SERVER_EPOCH;
                if seek {
                    let early = drained(&mut stream, Duration::from_secs(100), true).await;
                    assert_eq!(early, Vec::<String>::new());
                    seeker
                        .seek(KinesisPosition::latest())
                        .await
                        .expect("the service takes the tip");
                    asked += 100_000;
                }
                shard.publish();
                store.release(&key, "other").await.expect("released");
                let seen = drained(&mut stream, Duration::from_secs(60), true).await;
                let starts = shard.starts.lock().expect("the log").clone();
                assert_eq!(seen, ["1"], "{form:?}: opened at {starts:?}");
                assert_eq!(starts[0], format!("AT_TIMESTAMP {asked}"), "{form:?}");
            }
        }
    }

    /// A shard read from the tip, lost to another instance and sought meanwhile: the seek is the
    /// later word, so the shard opens at its position and not at the time of the reading before it.
    #[tokio::test(start_paused = true)]
    async fn a_seek_while_another_instance_holds_the_shard_wins_over_the_reading_before_it() {
        let before = SERVER_EPOCH - 5_000;
        for (start_at, position, opens, expected) in [
            (
                None,
                KinesisPosition::horizon(),
                "TRIM_HORIZON".to_owned(),
                1,
            ),
            (
                None,
                KinesisPosition::timestamp(before),
                format!("AT_TIMESTAMP {before}"),
                1,
            ),
            (
                None,
                KinesisPosition::latest(),
                format!("AT_TIMESTAMP {}", SERVER_EPOCH + 100_000),
                0,
            ),
            (
                Some(KinesisPosition::timestamp(before)),
                KinesisPosition::horizon(),
                "TRIM_HORIZON".to_owned(),
                1,
            ),
            (
                Some(KinesisPosition::sequence("s", "102")),
                KinesisPosition::horizon(),
                "TRIM_HORIZON".to_owned(),
                1,
            ),
        ] {
            for form in [Form::Polling, Form::FanOut] {
                let shard = Arc::new(Quiet::new("none"));
                let store = Arc::new(MemoryLeaseStore::default());
                let key = LeaseKey::new("orders", "s");
                let mut subscriber = over_quiet(form, &store, &shard).await;
                let seeker = subscriber.seeker();
                if let Some(start_at) = &start_at {
                    seeker.seek(start_at.clone()).await.expect("granted");
                }
                let mut stream = pin!(subscriber.stream());
                store.release(&key, "instance-a").await.expect("released");
                assert!(
                    store
                        .acquire(&key, "other", Duration::from_hours(1))
                        .await
                        .expect("the store answers")
                );
                let early = drained(&mut stream, Duration::from_secs(100), true).await;
                assert!(early.is_empty(), "{early:?}");
                // Arrived while the other instance held the shard, before the seek.
                shard
                    .published_at
                    .store(SERVER_EPOCH + 50_000, Ordering::SeqCst);
                shard.published.store(1, Ordering::SeqCst);
                shard.starts.lock().expect("the log").clear();
                seeker
                    .seek(position.clone())
                    .await
                    .expect("the seek is taken");
                store.release(&key, "other").await.expect("released");
                let seen = drained(&mut stream, Duration::from_secs(60), true).await;
                let starts = shard.starts.lock().expect("the log").clone();
                assert_eq!(starts.first(), Some(&opens), "{form:?}: {starts:?}");
                assert_eq!(seen.len(), expected, "{form:?}: opened at {starts:?}");
            }
        }
    }

    /// A seek to the tip finds the shard between two readers, another instance takes it, and a
    /// second seek follows: the second is the later word.
    #[tokio::test(start_paused = true)]
    async fn a_seek_while_another_instance_holds_the_shard_wins_over_a_seek_to_the_tip_before_it() {
        for form in [Form::Polling, Form::FanOut] {
            let shard = Arc::new(Quiet::new("none"));
            let store = Arc::new(MemoryLeaseStore::default());
            let key = LeaseKey::new("orders", "s");
            let mut subscriber = over_quiet(form, &store, &shard).await;
            let seeker = subscriber.seeker();
            let mut stream = pin!(subscriber.stream());
            store.release(&key, "instance-a").await.expect("released");
            assert!(
                store
                    .acquire(&key, "other", Duration::from_hours(1))
                    .await
                    .expect("the store answers")
            );
            // The reader is gone by its first renewal, before the next listing.
            let early = drained(&mut stream, Duration::from_secs(7), true).await;
            assert!(early.is_empty(), "{early:?}");
            shard.starts.lock().expect("the log").clear();
            seeker
                .seek(KinesisPosition::latest())
                .await
                .expect("the seek is taken");
            assert!(
                shard.starts.lock().expect("the log").is_empty(),
                "{form:?}: no reader took the seek"
            );
            let early = drained(&mut stream, Duration::from_secs(30), true).await;
            assert!(early.is_empty(), "{early:?}");
            // The record is older than the seek to the tip.
            shard.published_at.store(SERVER_EPOCH, Ordering::SeqCst);
            shard.published.store(1, Ordering::SeqCst);
            seeker
                .seek(KinesisPosition::horizon())
                .await
                .expect("the seek is taken");
            store.release(&key, "other").await.expect("released");
            let seen = drained(&mut stream, Duration::from_secs(60), true).await;
            let starts = shard.starts.lock().expect("the log").clone();
            assert_eq!(seen, ["1"], "{form:?}: opened at {starts:?}");
        }
    }

    /// The row holds a checkpoint and a seek moves the shard off it; another instance takes the
    /// shard, and a second seek follows. It takes the place of the first while the other instance
    /// reads nothing: the horizon and a timestamp are opened at, and after the tip the shard goes on
    /// from the checkpoint. Once the other instance has read on, the row says where.
    #[tokio::test(start_paused = true)]
    async fn a_seek_while_another_instance_holds_the_shard_takes_the_place_of_the_seek_before_it() {
        let ahead = || KinesisPosition::timestamp(SERVER_EPOCH + 2_000);
        let horizon = KinesisPosition::horizon;
        let resumed = "AFTER_SEQUENCE_NUMBER 100";
        for (first, second, read_on, opens) in [
            (ahead(), horizon(), false, "TRIM_HORIZON"),
            (horizon(), horizon(), false, "TRIM_HORIZON"),
            (ahead(), KinesisPosition::latest(), false, resumed),
            (ahead(), horizon(), true, "AT_SEQUENCE_NUMBER 101"),
        ] {
            for form in [Form::Polling, Form::FanOut] {
                let shard = Arc::new(Quiet::new("none"));
                let store = Arc::new(MemoryLeaseStore::default());
                let key = LeaseKey::new("orders", "s");
                let hour = Duration::from_hours(1);
                assert!(store.acquire(&key, "b", hour).await.expect("acquire"));
                if !read_on {
                    let written = store.checkpoint(&key, "b", "100").await;
                    assert!(written.expect("written"));
                }
                store.release(&key, "b").await.expect("released");
                let mut subscriber = over_quiet(form, &store, &shard).await;
                let seeker = subscriber.seeker();
                sleep(Duration::from_secs(5)).await;
                seeker.seek(first.clone()).await.expect("granted");
                let mut stream = pin!(subscriber.stream());
                store.release(&key, "instance-a").await.expect("released");
                assert!(store.acquire(&key, "other", hour).await.expect("acquire"));
                let early = drained(&mut stream, Duration::from_secs(60), false).await;
                assert!(early.is_empty(), "{early:?}");
                // Older than the position of the first seek.
                shard.published_at.store(SERVER_EPOCH, Ordering::SeqCst);
                shard.published.store(1, Ordering::SeqCst);
                if read_on {
                    let opened = store.record_opened_at(&key, "other", "101").await;
                    assert!(opened.expect("recorded"));
                }
                shard.starts.lock().expect("the log").clear();
                seeker.seek(second.clone()).await.expect("taken");
                store.release(&key, "other").await.expect("released");
                let seen = drained(&mut stream, Duration::from_secs(60), true).await;
                let starts = shard.starts.lock().expect("the log").clone();
                let case = format!("{form:?}: {first:?}, then {second:?}: {starts:?}");
                assert_eq!(starts[0], opens, "{case}");
                assert_eq!(seen, ["1"], "{case}");
            }
        }
    }

    /// The machine sleeps while another instance holds the shard, and its monotonic clock stands
    /// still. The time the subscription began does not move with the service's clock.
    #[tokio::test(start_paused = true)]
    async fn a_machine_that_slept_opens_a_missed_shard_from_when_the_subscription_began() {
        for form in [Form::Polling, Form::FanOut] {
            let shard = Arc::new(Quiet::new("none"));
            let store = Arc::new(MemoryLeaseStore::default());
            let key = LeaseKey::new("orders", "s");
            assert!(
                store
                    .acquire(&key, "other", Duration::from_hours(1))
                    .await
                    .expect("the store answers")
            );
            let mut subscriber = over_quiet(form, &store, &shard).await;
            let mut stream = pin!(subscriber.stream());
            shard.publish();
            shard.slept.store(3_600_000, Ordering::SeqCst);
            let early = drained(&mut stream, Duration::from_secs(30), true).await;
            assert!(early.is_empty(), "{early:?}");
            store.release(&key, "other").await.expect("released");
            let seen = drained(&mut stream, Duration::from_secs(60), true).await;
            let starts = shard.starts.lock().expect("the log").clone();
            assert_eq!(seen, ["1"], "{form:?}: opened at {starts:?}");
        }
    }
}
