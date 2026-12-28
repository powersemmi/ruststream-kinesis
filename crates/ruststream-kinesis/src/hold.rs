//! Holding a shard's reader until the subscription is polled, and until its turn.
//!
//! A start position reaches a subscription as a seek made between `subscribe` and the first poll
//! of its stream. Until that poll, a reader of a shard the position may reach into the history of
//! (a closed or finished shard, and a shard with a parent) keeps its lease and concludes
//! nothing: it delivers no record, marks no shard finished, and so starts no child. A reader of
//! any other shard reads from the start.
//!
//! A position in history also makes every child wait its turn again. The reader keeps the lease
//! while it waits for its parents and then opens afresh at the position, so neither a cursor
//! fetched before nor the lease row has a part in it. A seek to the tip made meanwhile is the
//! exception: the tip moves, so the reader looks for the first record after it and opens there.

use std::time::Duration;

use tokio::sync::mpsc;
use tokio::time::sleep;

use crate::cursor::{PassedOver, Reading, ShardStart, StreamStart};
use crate::lease::LeaseKey;
use crate::renewal::{Halt, LeaseKeeper, RENEW_EVERY};
use crate::reposition::{Moved, PastTip, Seeks};
use crate::subscriber::{Parents, SeekState, ShardSeek, parents};

/// How often a reader whose turn has come looks for the first record after a sought tip: the rate
/// an idle shard is read at by default.
const TIP_CHECK: Duration = Duration::from_secs(1);

/// What one held reader waits for.
#[derive(Debug)]
pub(crate) struct Hold {
    /// The parents the shard names.
    parents: Vec<String>,
    /// The lease table marks the shard read to its end.
    finished: bool,
    /// The reader holds no cursor: it opens only when its turn comes.
    parked: bool,
    /// Where the last seek granted to this reader put it.
    sought: Option<Sought>,
    /// An iterator at the sought tip, until the first record after it is known.
    tip: Option<String>,
}

/// A granted seek a held reader opens at when its turn comes.
#[derive(Debug)]
struct Sought {
    start: ShardStart,
    /// Where a reading left at a sought tip goes back to: when the seek asked for it.
    rewind: ShardStart,
    /// What the lease row held when the seek was granted.
    passed_over: PassedOver,
}

/// What a held reader does next, as far as the first poll of the subscription.
pub(crate) enum Polled {
    /// A seek for a reader that holds a cursor to serve before waiting on.
    Seek(ShardSeek),
    /// The reader reads what it holds.
    Read,
    /// The reader waits for its turn: [`Hold::turn`].
    Waits,
    /// A finished shard that is not read again.
    Finished,
}

impl Hold {
    pub(crate) const fn new(parents: Vec<String>, finished: bool, parked: bool) -> Self {
        Self {
            parents,
            finished,
            parked,
            sought: None,
            tip: None,
        }
    }

    pub(crate) const fn parked(&self) -> bool {
        self.parked
    }

    /// Records a seek the reader took up, which is where a later turn opens.
    pub(crate) fn sought(&mut self, moved: &Moved) {
        self.sought = Some(Sought {
            start: moved.start.clone(),
            rewind: moved.rewind.clone(),
            passed_over: moved.passed_over.clone(),
        });
    }

    /// Leaves the shard's next reader where this one was to open, for a reader that stops before
    /// it reads. A sought record goes into `reading`, since only this shard's reader knows it; a
    /// position of the whole stream is owed to the shard.
    pub(crate) fn leave(&self, bus: &SeekState, shard: &str, reading: &mut Reading) {
        match &self.sought {
            Some(Sought {
                start,
                rewind,
                passed_over,
            }) if !matches!(
                start,
                ShardStart::Stream(StreamStart::Horizon | StreamStart::Timestamp(_))
            ) =>
            {
                // A tip still being followed has read nothing: it is left by its time.
                let place = if matches!(start, ShardStart::Stream(_)) {
                    rewind
                } else {
                    start
                };
                *reading = Reading {
                    rewind: Some(place.clone()),
                    unrecorded: true,
                    passed_over: Some(passed_over.clone()),
                    missed: None,
                };
            }
            _ => bus.owe(shard),
        }
    }

    /// Serves a seek for a reader that holds no cursor: granted, it moves where the turn opens.
    /// A finished shard has no live reading for a sequence position to name a place in, so only a
    /// position of the whole stream reaches it.
    async fn take(&mut self, seeks: &Seeks<'_>, seek: ShardSeek) {
        if self.finished && !matches!(seek.start, ShardStart::Stream(_)) {
            seeks.refuse(
                seek,
                "no live reader for this shard (not owned, or finished)",
            );
        } else if let Some(moved) = seeks.apply(seek).await {
            self.sought(&moved);
            self.tip =
                (moved.start == ShardStart::Stream(StreamStart::Latest)).then_some(moved.iterator);
            moved.done.send(Ok(()));
        }
    }

    /// Looks for the first record after a sought tip, which is where the turn then opens.
    async fn follow_tip(&mut self, seeks: &Seeks<'_>) {
        let Some(iterator) = self.tip.take() else {
            return;
        };
        let start = match seeks.past_tip(iterator).await {
            PastTip::Quiet(next) => {
                self.tip = Some(next);
                return;
            }
            PastTip::Record(sequence) => ShardStart::At(sequence),
            PastTip::End => return,
            PastTip::Unknown => ShardStart::Stream(StreamStart::Horizon),
        };
        if let Some(sought) = &mut self.sought {
            sought.start = start;
        }
    }

    /// Waits for the subscription to be polled, keeping the lease. A seek already made is served
    /// before the release is looked at: by the caller, when it holds a cursor.
    ///
    /// # Errors
    ///
    /// [`Halt::Closed`] when the subscription is gone, and [`Halt::Lost`] when the lease was lost.
    /// A parked reader that lost it holds no reading that names its position: see
    /// [`leave`](Self::leave).
    ///
    /// # Cancel safety
    ///
    /// Not cancel-safe: a cancelled call may drop a seek, whose caller gets an error.
    pub(crate) async fn until_polled<T>(
        &mut self,
        seeks: &mut Seeks<'_>,
        keeper: &mut LeaseKeeper<'_>,
        bus: &SeekState,
        out: &mpsc::Sender<T>,
        shard: &str,
    ) -> Result<Polled, Halt> {
        loop {
            let seek = if let Some(seek) = seeks.try_recv() {
                Some(seek)
            } else if bus.released() {
                break;
            } else {
                keeper.renew_if_due().await.map_err(|_| Halt::Lost)?;
                tokio::select! {
                    () = out.closed() => return Err(Halt::Closed),
                    seek = seeks.recv() => Some(seek),
                    () = bus.until_released() => None,
                    () = sleep(RENEW_EVERY) => None,
                }
            };
            match seek {
                Some(seek) if self.parked => self.take(seeks, seek).await,
                Some(seek) => return Ok(Polled::Seek(seek)),
                None => {}
            }
        }
        Ok(if self.finished && !bus.replaying(shard) {
            Polled::Finished
        } else if self.parked || (!self.parents.is_empty() && bus.history().is_some()) {
            Polled::Waits
        } else {
            Polled::Read
        })
    }

    /// Waits until every parent is read, keeping the lease and serving seeks, and says where the
    /// shard opens. After a seek to the tip it also waits for the first record past it.
    ///
    /// # Errors
    ///
    /// As [`until_polled`](Self::until_polled).
    ///
    /// # Cancel safety
    ///
    /// Not cancel-safe, as [`until_polled`](Self::until_polled).
    pub(crate) async fn turn<T>(
        &mut self,
        seeks: &mut Seeks<'_>,
        keeper: &mut LeaseKeeper<'_>,
        bus: &SeekState,
        out: &mpsc::Sender<T>,
        lease: &LeaseKey,
    ) -> Result<ShardStart, Halt> {
        // Subscribed before the first look, so a parent that ends in between is not missed.
        let mut ends = bus.ends();
        loop {
            while let Some(seek) = seeks.try_recv() {
                self.take(seeks, seek).await;
            }
            keeper.renew_if_due().await.map_err(|_| Halt::Lost)?;
            self.follow_tip(seeks).await;
            let standing = parents(bus, lease.stream(), &self.parents, keeper.store()).await;
            let pending = standing == Parents::Pending;
            if !pending && self.tip.is_none() {
                break;
            }
            tokio::select! {
                () = out.closed() => return Err(Halt::Closed),
                seek = seeks.recv() => self.take(seeks, seek).await,
                _ = ends.changed() => {}
                // A parent another instance reads ends without a word here.
                () = sleep(if pending { RENEW_EVERY } else { TIP_CHECK }) => {}
            }
        }
        // A seek to the tip that landed before this reader could take one left no tip to open at:
        // the shard opens at its beginning, as any child does whose reader starts after a seek.
        Ok(self.sought.as_ref().map_or_else(
            || ShardStart::Stream(bus.history().unwrap_or(StreamStart::Horizon)),
            |sought| sought.start.clone(),
        ))
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    use aws_config::{BehaviorVersion, Region, SdkConfig};
    use aws_sdk_kinesis::config::{Credentials, SharedCredentialsProvider};
    use aws_smithy_http_client::test_util::infallible_client_fn;
    use aws_smithy_types::body::SdkBody;
    use futures::StreamExt;
    use ruststream::{IncomingMessage, Seekable, Seeker, Settle, Subscriber};
    use tokio::runtime::Handle;
    use tokio::sync::oneshot;
    use tokio::time::timeout;

    use super::Hold;
    use crate::broker::Core;
    use crate::claim::ReadStreams;
    use crate::clients::{Overrides, RuntimeClients};
    use crate::cursor::{PassedOver, Reading, ShardStart, StreamStart};
    use crate::envelope::NoOp;
    use crate::fan_out::reader::FanOutReader;
    use crate::fan_out::recordings::{Frame, subscription};
    use crate::lease::{LeaseKey, LeaseStore, MemoryLeaseStore, SHARD_END};
    use crate::message::KinesisPosition;
    use crate::reposition::Moved;
    use crate::stream::KinesisStream;
    use crate::subscriber::{KinesisSubscriber, SeekState, ShardReader};

    const PARENT: &str = "shardId-000000000000";
    const LISTING: &str = r#"{"Shards":[
        {"ShardId":"shardId-000000000000",
         "HashKeyRange":{"StartingHashKey":"0","EndingHashKey":"9"},
         "SequenceNumberRange":{"StartingSequenceNumber":"1","EndingSequenceNumber":"9"}},
        {"ShardId":"shardId-000000000001","ParentShardId":"shardId-000000000000",
         "HashKeyRange":{"StartingHashKey":"0","EndingHashKey":"9"},
         "SequenceNumberRange":{"StartingSequenceNumber":"10"}}]}"#;

    /// The service's answers for a split stream whose closed parent ends a fan-out
    /// subscription, which the local stack never does.
    fn answer(request: &http::Request<SdkBody>) -> http::Response<SdkBody> {
        let target = request.headers()["x-amz-target"]
            .to_str()
            .expect("a target is text");
        let body: serde_json::Value =
            serde_json::from_slice(request.body().bytes().expect("a JSON request"))
                .expect("a request is JSON");
        let json = |body: &str| {
            http::Response::builder()
                .header("content-type", "application/x-amz-json-1.1")
                .body(SdkBody::from(body.to_owned()))
                .expect("a response builds")
        };
        if target.ends_with("ListShards") {
            return json(LISTING);
        }
        if target.ends_with("GetShardIterator") {
            return json(r#"{"ShardIterator":"at-the-position"}"#);
        }
        let position = &body["StartingPosition"]["Type"];
        let frames: &[Frame] = match (body["ShardId"].as_str(), position.as_str()) {
            (Some(PARENT), Some("TRIM_HORIZON")) => &[
                Frame::Event(&[("1", "parent-1"), ("2", "parent-2")], Some("2")),
                Frame::Event(&[("3", "parent-3")], None),
            ],
            (Some(PARENT), _) => &[Frame::Event(&[], None)],
            (_, Some("TRIM_HORIZON")) => &[Frame::Event(&[("10", "child-1")], Some("10"))],
            _ => &[],
        };
        let recorded = subscription(frames);
        let events = recorded.response().body().bytes().expect("a recorded body");
        http::Response::builder()
            .header("content-type", "application/vnd.amazon.eventstream")
            .body(SdkBody::from(events.to_vec()))
            .expect("a response builds")
    }

    /// What a fan-out subscription over `store` delivers from the horizon, up to the child, when
    /// the service refuses the `refusals` subscriptions the child makes after its turn.
    async fn replayed(store: &Arc<MemoryLeaseStore>, refusals: usize) -> Vec<String> {
        let horizons = AtomicUsize::new(0);
        let config = SdkConfig::builder()
            .behavior_version(BehaviorVersion::latest())
            .region(Region::new("us-east-1"))
            .credentials_provider(SharedCredentialsProvider::new(Credentials::new(
                "test", "test", None, None, "test",
            )))
            .http_client(infallible_client_fn(move |request| {
                let body = request.body().bytes().expect("a JSON request");
                let child =
                    String::from_utf8_lossy(body).contains(r#""ShardId":"shardId-000000000001""#);
                let subscribes = request.headers()["x-amz-target"]
                    .to_str()
                    .expect("a target is text")
                    .ends_with("SubscribeToShard");
                // The child's first subscription at the horizon lands the seek; its turn comes
                // after it.
                let at_horizon = String::from_utf8_lossy(body).contains("TRIM_HORIZON");
                if child
                    && subscribes
                    && at_horizon
                    && (1..=refusals).contains(&horizons.fetch_add(1, Ordering::Relaxed))
                {
                    return http::Response::builder()
                        .status(400)
                        .header("content-type", "application/x-amz-json-1.1")
                        .body(SdkBody::from(r#"{"__type":"InvalidArgumentException"}"#))
                        .expect("a response builds");
                }
                answer(&request)
            }))
            .build();
        let runtime = Handle::current();
        let core = Arc::new(Core {
            client: RuntimeClients::homed(config, Overrides::default(), &runtime),
            store: Arc::clone(store) as Arc<dyn LeaseStore>,
            owner: "instance-a".to_owned(),
            closed: false.into(),
            runtime,
        });
        let fan_out = FanOutReader::new(
            core.client.home().clone(),
            "arn:aws:kinesis:us-east-1:000000000000:stream/orders/consumer/billing:1".into(),
        );
        let claim = Arc::new(ReadStreams::default())
            .claim("orders")
            .expect("the stream is free");
        let mut subscriber = KinesisSubscriber::open_with(
            &core,
            KinesisStream::new("orders"),
            claim,
            NoOp,
            ShardReader::FanOut(fan_out),
        )
        .await;
        subscriber
            .seeker()
            .seek(KinesisPosition::horizon())
            .await
            .expect("the horizon is granted");
        let mut seen = Vec::new();
        let mut stream = std::pin::pin!(subscriber.stream());
        while seen.last().is_none_or(|data| data != "child-1") {
            let Ok(Some(delivery)) = timeout(Duration::from_secs(60), stream.next()).await else {
                break;
            };
            let Ok(delivery) = delivery else { continue };
            seen.push(String::from_utf8_lossy(delivery.payload()).into_owned());
            delivery.ack().await.expect("the checkpoint is written");
        }
        seen
    }

    #[tokio::test(start_paused = true)]
    async fn a_fan_out_start_at_the_horizon_reads_the_parent_before_its_child() {
        let store = Arc::new(MemoryLeaseStore::default());
        let expected = ["parent-1", "parent-2", "parent-3", "child-1"];

        assert_eq!(replayed(&store, 0).await, expected);
        let parent = LeaseKey::new("orders", PARENT);
        let finished = store.read(&parent).await.expect("the store answers");
        assert_eq!(finished.checkpoint.as_deref(), Some(SHARD_END));
        // Again over the same leases: the finished parent and the child's checkpoint give way to
        // the position.
        tokio::time::advance(Duration::from_mins(1)).await;
        assert_eq!(replayed(&store, 0).await, expected);
    }

    /// The child's row holds a checkpoint of an earlier run, its turn opens it at the position,
    /// and its reader gives up before it reads anything: the next one keeps the position.
    #[tokio::test(start_paused = true)]
    async fn a_fan_out_child_whose_reader_gave_up_after_its_turn_keeps_the_position() {
        let store = Arc::new(MemoryLeaseStore::default());
        let child = LeaseKey::new("orders", "shardId-000000000001");
        let minute = Duration::from_mins(1);
        assert!(store.acquire(&child, "b", minute).await.expect("acquire"));
        let written = store.checkpoint(&child, "b", "99").await;
        assert!(written.expect("checkpoint"));
        store.release(&child, "b").await.expect("release");

        // As many refusals as the reader gives up after.
        let seen = replayed(&store, 11).await;

        assert_eq!(seen.last().map(String::as_str), Some("child-1"), "{seen:?}");
    }

    /// A shard waiting for its parents, sought to the tip and lost before its turn, hands its
    /// next reader the time of the seek: that one's tip is later, past what was published since.
    #[tokio::test]
    async fn a_hold_left_at_a_sought_tip_hands_on_the_time_of_the_seek() {
        let config = SdkConfig::builder()
            .behavior_version(BehaviorVersion::latest())
            .build();
        let runtime = Handle::current();
        let store = Arc::new(MemoryLeaseStore::default());
        let core = Arc::new(Core {
            client: RuntimeClients::homed(config, Overrides::default(), &runtime),
            store: Arc::clone(&store) as Arc<dyn LeaseStore>,
            owner: "instance-a".to_owned(),
            closed: false.into(),
            runtime,
        });
        let key = LeaseKey::new("orders", "s");
        let asked = ShardStart::TipAsked(5_000);
        let mut hold = Hold::new(vec![PARENT.to_owned()], false, false);
        hold.sought(&Moved {
            iterator: "at-the-tip".to_owned(),
            start: ShardStart::Stream(StreamStart::Latest),
            rewind: asked.clone(),
            passed_over: PassedOver::look(store.as_ref(), &key).await,
            done: oneshot::channel().0.into(),
        });
        let mut reading = Reading::default();
        hold.leave(&SeekState::new(core), "s", &mut reading);
        assert_eq!(reading.rewind, Some(asked));
    }
}
