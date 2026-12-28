//! What a start position in history reaches among the shards a subscription opens with.
//!
//! A live shard this instance takes is read from the position. A finished one is read again only
//! when this instance took all its children too, each unfinished or itself read again. Otherwise
//! another instance may be reading a child, and the parent's older records would reach the
//! service after that child's newer ones.

use std::collections::{HashMap, HashSet};

use aws_sdk_kinesis::types::Shard;

use crate::subscriber::parent_ids;

/// The finished shards to read again, out of those `taken`, each mapped to whether it is finished.
pub(crate) fn read_again(listed: &[Shard], taken: &HashMap<String, bool>) -> HashSet<String> {
    let mut children: HashMap<&str, Vec<&str>> = HashMap::new();
    for shard in listed {
        for parent in parent_ids(shard) {
            children.entry(parent).or_default().push(shard.shard_id());
        }
    }
    // A child may be listed before its parent's other children, so the set grows from the last
    // generation back until it stops growing.
    let mut again = HashSet::new();
    loop {
        let before = again.len();
        for (id, _) in taken.iter().filter(|(_, finished)| **finished) {
            let whole = children.get(id.as_str()).is_none_or(|children| {
                children.iter().all(|child| {
                    taken
                        .get(*child)
                        .is_some_and(|finished| !finished || again.contains(*child))
                })
            });
            if whole {
                again.insert(id.clone());
            }
        }
        if again.len() == before {
            return again;
        }
    }
}

#[cfg(test)]
mod tests {
    use std::pin::pin;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex, OnceLock};
    use std::time::Duration;

    use aws_config::{BehaviorVersion, Region, SdkConfig};
    use aws_sdk_kinesis::config::{Credentials, SharedCredentialsProvider};
    use aws_smithy_http_client::test_util::infallible_client_fn;
    use aws_smithy_types::base64;
    use aws_smithy_types::body::SdkBody;
    use aws_smithy_types::retry::RetryConfig;
    use futures::future::BoxFuture;
    use futures::{FutureExt, Stream, StreamExt, poll};
    use ruststream::{IncomingMessage, Seekable, Seeker, Settle, Subscriber};
    use serde_json::{Value, json};
    use tokio::runtime::Handle;
    use tokio::task::JoinHandle;
    use tokio::time::{Instant, sleep, timeout};

    use crate::broker::Core;
    use crate::claim::ReadStreams;
    use crate::clients::{Overrides, RuntimeClients};
    use crate::envelope::NoOp;
    use crate::error::KinesisError;
    use crate::fan_out::reader::FanOutReader;
    use crate::fan_out::recordings::{Frame, subscribed};
    use crate::lease::{LeaseError, LeaseKey, LeaseState, LeaseStore, MemoryLeaseStore, SHARD_END};
    use crate::message::KinesisPosition;
    use crate::stream::KinesisStream;
    use crate::subscriber::{KinesisSeeker, KinesisSubscriber, ShardReader};

    /// One shard of a recorded stream: its id, its parents, whether it is closed, and its
    /// records' data.
    struct Recorded {
        id: &'static str,
        parents: &'static [&'static str],
        closed: bool,
        records: &'static [&'static str],
    }

    const fn shard(
        id: &'static str,
        parents: &'static [&'static str],
        closed: bool,
        records: &'static [&'static str],
    ) -> Recorded {
        Recorded {
            id,
            parents,
            closed,
            records,
        }
    }

    /// A split, then a split of one of the children: `p` and `c` are closed.
    const TWO_SPLITS: &[Recorded] = &[
        shard("p", &[], true, &["p1", "p2"]),
        shard("c", &["p"], true, &["c1"]),
        shard("d", &["p"], false, &["d1"]),
        shard("g", &["c"], false, &["g1"]),
        shard("h", &["c"], false, &[]),
    ];

    /// Two shards merged into one.
    const MERGE: &[Recorded] = &[
        shard("f", &[], true, &["f1"]),
        shard("a", &[], true, &["a1", "a2"]),
        shard("m", &["f", "a"], false, &["m1"]),
    ];

    /// What a listing after the first one shows of a recorded stream.
    #[derive(Clone, Copy)]
    enum Listing {
        /// Every shard, as the first listing had it.
        Whole,
        /// Retention has removed this shard from the stream.
        Without(&'static str),
        /// The first listing was taken before any shard was split: until the next one, the stream
        /// holds the shards with no parent, open.
        Split,
        /// As `Split`, and the next listing is also `Without` this shard.
        SplitSince(&'static str),
    }

    /// The iterators a test asked for, as `shard:type`.
    type Asked = Arc<Mutex<Vec<String>>>;

    /// The service's answers to a polling reader over `shards`. An iterator names its shard.
    /// `trimmed` is the shard a listing leaves out; `unsplit` answers for the stream as it was
    /// before its shards were split.
    fn answer(
        shards: &[Recorded],
        trimmed: Option<&str>,
        unsplit: bool,
        request: &http::Request<SdkBody>,
    ) -> http::Response<SdkBody> {
        let target = request.headers()["x-amz-target"]
            .to_str()
            .expect("a target is text");
        let body: Value = serde_json::from_slice(request.body().bytes().expect("a JSON request"))
            .expect("a request is JSON");
        let answer = if target.ends_with("ListShards") {
            let listed: Vec<Value> = shards
                .iter()
                .filter(|shard| Some(shard.id) != trimmed)
                .filter(|shard| !unsplit || shard.parents.is_empty())
                .map(|shard| listed(shard, shard.closed && !unsplit))
                .collect();
            json!({ "Shards": listed })
        } else if target.ends_with("GetShardIterator") {
            // Records are published before the split: a tip taken after it is past every one.
            if body["ShardIteratorType"] == "LATEST" && !unsplit {
                let id = body["ShardId"].as_str().expect("a shard id");
                json!({ "ShardIterator": format!("{id}+") })
            } else {
                json!({ "ShardIterator": body["ShardId"] })
            }
        } else {
            let iterator = body["ShardIterator"].as_str().expect("an iterator");
            let (id, read) = iterator
                .strip_suffix("+")
                .map_or((iterator, false), |id| (id, true));
            let shard = shards.iter().find(|s| s.id == id).expect("a listed shard");
            let records: Vec<Value> = shard
                .records
                .iter()
                .filter(|_| !read)
                .enumerate()
                .map(|(index, data)| {
                    json!({
                        "SequenceNumber": format!("{}", index + 1),
                        "Data": base64::encode(data),
                        "PartitionKey": "k",
                    })
                })
                .collect();
            if shard.closed && !unsplit {
                json!({ "Records": records })
            } else {
                json!({ "Records": records, "NextShardIterator": format!("{id}+") })
            }
        };
        http::Response::builder()
            .header("content-type", "application/x-amz-json-1.1")
            .body(SdkBody::from(answer.to_string()))
            .expect("a response builds")
    }

    fn listed(shard: &Recorded, closed: bool) -> Value {
        let mut listed = json!({
            "ShardId": shard.id,
            "HashKeyRange": { "StartingHashKey": "0", "EndingHashKey": "9" },
            "SequenceNumberRange": { "StartingSequenceNumber": "1" },
        });
        if closed {
            listed["SequenceNumberRange"]["EndingSequenceNumber"] = "9".into();
        }
        if let Some(parent) = shard.parents.first() {
            listed["ParentShardId"] = (*parent).into();
        }
        if let Some(parent) = shard.parents.get(1) {
            listed["AdjacentParentShardId"] = (*parent).into();
        }
        listed
    }

    /// What a subscription that starts at the horizon over `store` delivers before it goes quiet.
    async fn replayed(shards: &'static [Recorded], store: Arc<dyn LeaseStore>) -> Vec<String> {
        delivered(
            shards,
            Listing::Whole,
            Duration::ZERO,
            Some(KinesisPosition::horizon()),
            store,
            &Asked::default(),
        )
        .await
    }

    /// As [`replayed`], over a stream whose retention removes `trimmed` after the first listing,
    /// with a handler that takes `handling` over each record.
    async fn replayed_trimming(
        shards: &'static [Recorded],
        trimmed: &'static str,
        handling: Duration,
        store: Arc<dyn LeaseStore>,
    ) -> Vec<String> {
        let start = Some(KinesisPosition::horizon());
        let later = Listing::Without(trimmed);
        delivered(shards, later, handling, start, store, &Asked::default()).await
    }

    /// What a subscription over `store`, sought to `start` if one is given, delivers before it
    /// goes quiet, with a handler that takes `handling` over each record. Every listing after the
    /// first one shows what `later` says.
    async fn delivered(
        shards: &'static [Recorded],
        later: Listing,
        handling: Duration,
        start: Option<KinesisPosition>,
        store: Arc<dyn LeaseStore>,
        asked: &Asked,
    ) -> Vec<String> {
        let listings = AtomicUsize::new(0);
        let asked = Arc::clone(asked);
        let config = SdkConfig::builder()
            .behavior_version(BehaviorVersion::latest())
            .region(Region::new("us-east-1"))
            .credentials_provider(SharedCredentialsProvider::new(Credentials::new(
                "test", "test", None, None, "test",
            )))
            .http_client(infallible_client_fn(move |request| {
                let target = request.headers()["x-amz-target"]
                    .to_str()
                    .expect("a target is text");
                let listing = target.ends_with("ListShards");
                if target.ends_with("GetShardIterator") {
                    let body: Value =
                        serde_json::from_slice(request.body().bytes().expect("a JSON request"))
                            .expect("a request is JSON");
                    let of = |field: &str| body[field].as_str().expect("a field").to_owned();
                    let line = format!("{}:{}", of("ShardId"), of("ShardIteratorType"));
                    asked.lock().expect("the log").push(line);
                }
                // The listings taken so far, this one included.
                let taken = listings.fetch_add(usize::from(listing), Ordering::Relaxed)
                    + usize::from(listing);
                let trimmed = match later {
                    Listing::Without(id) | Listing::SplitSince(id) if taken > 1 => Some(id),
                    _ => None,
                };
                let split = matches!(later, Listing::Split | Listing::SplitSince(_));
                answer(shards, trimmed, split && taken <= 1, &request)
            }))
            .build();
        let runtime = Handle::current();
        let core = Arc::new(Core {
            client: RuntimeClients::homed(config, Overrides::default(), &runtime),
            store,
            owner: "instance-a".to_owned(),
            closed: false.into(),
            runtime,
        });
        let claim = Arc::new(ReadStreams::default())
            .claim("orders")
            .expect("the stream is free");
        let mut subscriber =
            KinesisSubscriber::open(&core, KinesisStream::new("orders"), claim, NoOp).await;
        if let Some(start) = start {
            subscriber
                .seeker()
                .seek(start)
                .await
                .expect("the position is granted");
        }
        let mut seen = Vec::new();
        let mut stream = std::pin::pin!(subscriber.stream());
        while let Ok(Some(delivery)) = timeout(Duration::from_secs(45), stream.next()).await {
            let delivery = delivery.expect("a delivery");
            seen.push(String::from_utf8_lossy(delivery.payload()).into_owned());
            sleep(handling).await;
            delivery.ack().await.expect("the checkpoint is written");
        }
        seen
    }

    /// Leaves `shard`'s row as `owner` left it: holding the lease for a minute, or done with the
    /// shard and its checkpoint at `checkpoint`.
    async fn left(store: &MemoryLeaseStore, shard: &str, checkpoint: Option<&str>) {
        let key = LeaseKey::new("orders", shard);
        let minute = Duration::from_mins(1);
        assert!(store.acquire(&key, "b", minute).await.expect("acquire"));
        if let Some(checkpoint) = checkpoint {
            assert!(
                store
                    .checkpoint(&key, "b", checkpoint)
                    .await
                    .expect("checkpoint")
            );
            store.release(&key, "b").await.expect("release");
        }
    }

    fn position(seen: &[String], data: &str) -> usize {
        seen.iter()
            .position(|got| got == data)
            .unwrap_or_else(|| panic!("{data} was not delivered: {seen:?}"))
    }

    #[tokio::test(start_paused = true)]
    async fn a_finished_line_whose_live_end_is_read_elsewhere_stays_finished() {
        let store = Arc::new(MemoryLeaseStore::default());
        left(&store, "p", Some(SHARD_END)).await;
        left(&store, "c", Some(SHARD_END)).await;
        left(&store, "g", None).await;
        left(&store, "h", None).await;

        let seen = replayed(TWO_SPLITS, store).await;

        assert_eq!(seen, ["d1"]);
    }

    #[tokio::test(start_paused = true)]
    async fn a_finished_line_taken_whole_is_read_again_in_order() {
        let store = Arc::new(MemoryLeaseStore::default());
        left(&store, "p", Some(SHARD_END)).await;
        left(&store, "c", Some(SHARD_END)).await;

        let seen = replayed(TWO_SPLITS, store).await;

        assert_eq!(seen.len(), 5, "{seen:?}");
        assert!(position(&seen, "p2") < position(&seen, "c1"), "{seen:?}");
        assert!(position(&seen, "p2") < position(&seen, "d1"), "{seen:?}");
        assert!(position(&seen, "c1") < position(&seen, "g1"), "{seen:?}");
    }

    #[tokio::test(start_paused = true)]
    async fn both_parents_of_a_merge_read_elsewhere_stay_finished() {
        let store = Arc::new(MemoryLeaseStore::default());
        left(&store, "f", Some(SHARD_END)).await;
        left(&store, "a", Some(SHARD_END)).await;
        left(&store, "m", None).await;

        let seen = replayed(MERGE, store).await;

        assert!(seen.is_empty(), "{seen:?}");
    }

    #[tokio::test(start_paused = true)]
    async fn a_merge_with_a_half_read_parent_is_read_again_parents_first() {
        let store = Arc::new(MemoryLeaseStore::default());
        left(&store, "f", Some(SHARD_END)).await;
        left(&store, "a", Some("1")).await;

        let seen = replayed(MERGE, store).await;

        assert_eq!(seen.len(), 4, "{seen:?}");
        assert!(position(&seen, "f1") < position(&seen, "m1"), "{seen:?}");
        assert!(position(&seen, "a2") < position(&seen, "m1"), "{seen:?}");
    }

    /// A store that fences the first reading of `p` before its first record is handed out.
    struct FencedOnce {
        store: Arc<MemoryLeaseStore>,
        fenced: AtomicBool,
        /// How many takes of `p` find its lease still held by another instance.
        held: AtomicUsize,
    }

    impl LeaseStore for FencedOnce {
        fn acquire<'a>(
            &'a self,
            key: &'a LeaseKey,
            owner: &'a str,
            ttl: Duration,
        ) -> BoxFuture<'a, Result<bool, LeaseError>> {
            if key.shard() == "p" && self.held.load(Ordering::Relaxed) > 0 {
                self.held.fetch_sub(1, Ordering::Relaxed);
                return Box::pin(async { Ok(false) });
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
            if key.shard() == "p" && !self.fenced.swap(true, Ordering::Relaxed) {
                return Box::pin(async { Ok(false) });
            }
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

    #[tokio::test(start_paused = true)]
    async fn a_replayed_parent_that_gives_up_is_read_again_before_its_children() {
        const SPLIT: &[Recorded] = &[
            shard("p", &[], true, &["p1", "p2"]),
            shard("c", &["p"], false, &["c1"]),
        ];
        let store = Arc::new(MemoryLeaseStore::default());
        left(&store, "p", Some(SHARD_END)).await;
        let fenced = Arc::new(FencedOnce {
            store,
            fenced: AtomicBool::new(false),
            held: AtomicUsize::new(0),
        });

        let seen = replayed(SPLIT, fenced).await;

        assert_eq!(seen, ["p1", "p2", "c1"]);
    }

    /// A split whose closed parent retention removes while its child waits for it.
    const TRIMMED: &[Recorded] = &[
        shard("p", &[], true, &["p1", "p2"]),
        shard("c", &["p"], false, &["c1"]),
    ];

    #[tokio::test(start_paused = true)]
    async fn a_child_stops_waiting_for_a_trimmed_parent_whose_reader_gave_up() {
        let store = Arc::new(MemoryLeaseStore::default());
        left(&store, "p", Some(SHARD_END)).await;
        let fenced = Arc::new(FencedOnce {
            store,
            fenced: AtomicBool::new(false),
            held: AtomicUsize::new(0),
        });

        let seen = replayed_trimming(TRIMMED, "p", Duration::ZERO, fenced).await;

        assert_eq!(seen, ["c1"]);
    }

    #[tokio::test(start_paused = true)]
    async fn a_child_stops_waiting_for_a_trimmed_parent_left_unread_elsewhere() {
        let store = Arc::new(MemoryLeaseStore::default());
        left(&store, "p", None).await;

        let seen = replayed_trimming(TRIMMED, "p", Duration::ZERO, store).await;

        assert_eq!(seen, ["c1"]);
    }

    #[tokio::test(start_paused = true)]
    async fn a_child_waits_for_a_trimmed_parent_whose_reader_still_hands_out_records() {
        // More than the channel holds, so the parent's reader is still sending when the listing
        // that no longer holds it arrives.
        const BACKLOG: &[Recorded] = &[
            shard("p", &[], true, &["p"; 100]),
            shard("c", &["p"], false, &["c1"]),
        ];
        let store = Arc::new(MemoryLeaseStore::default());

        let seen = replayed_trimming(BACKLOG, "p", Duration::from_secs(1), store).await;

        assert_eq!(seen.len(), 101, "{seen:?}");
        assert_eq!(position(&seen, "c1"), 100, "{seen:?}");
    }

    /// The ordinary start of a service that lags behind by about the retention period: its
    /// checkpoint is in the parent, and the parent expires while its records are handed out.
    /// The parent expires with its first record still in the handler, so its row holds no
    /// checkpoint that would hold the child back.
    #[tokio::test(start_paused = true)]
    async fn a_child_waits_for_a_trimmed_parent_that_has_nothing_settled_yet() {
        const BACKLOG: &[Recorded] = &[
            shard("p", &[], true, &["p"; 100]),
            shard("c", &["p"], false, &["c1"]),
        ];
        let store = Arc::new(MemoryLeaseStore::default());

        let later = Listing::SplitSince("p");
        let handling = Duration::from_secs(30);
        let seen = delivered(BACKLOG, later, handling, None, store, &Asked::default()).await;

        assert_eq!(seen.len(), 101, "{seen:?}");
        assert_eq!(position(&seen, "c1"), 100, "{seen:?}");
    }

    #[tokio::test(start_paused = true)]
    async fn a_child_waits_for_a_trimmed_parent_it_never_had_a_reader_beside() {
        const BACKLOG: &[Recorded] = &[
            shard("p", &[], true, &["p"; 100]),
            shard("c", &["p"], false, &["c1"]),
        ];
        let store = Arc::new(MemoryLeaseStore::default());
        left(&store, "p", Some("0")).await;

        let seen = delivered(
            BACKLOG,
            Listing::Without("p"),
            Duration::from_secs(1),
            None,
            store,
            &Asked::default(),
        )
        .await;

        assert_eq!(seen.len(), 101, "{seen:?}");
        assert_eq!(position(&seen, "c1"), 100, "{seen:?}");
    }

    /// A split shard: more than the channel holds on the parent, one record on the child.
    const LAGGING: &[Recorded] = &[
        shard("p", &[], true, &["p"; 100]),
        shard("c", &["p"], false, &["c1"]),
    ];

    fn all_of_the_parent_then_the_child(seen: &[String]) {
        assert_eq!(seen.len(), 101, "{seen:?}");
        assert_eq!(position(seen, "c1"), 100, "{seen:?}");
    }

    /// A row left by an instance that handed records of `p` out and settled none of them.
    async fn handed_out(store: &MemoryLeaseStore) {
        let key = LeaseKey::new("orders", "p");
        let minute = Duration::from_mins(1);
        assert!(store.acquire(&key, "b", minute).await.expect("acquire"));
        assert!(
            store
                .record_opened_at(&key, "b", "1")
                .await
                .expect("record")
        );
        store.release(&key, "b").await.expect("release");
    }

    /// What a subscription with no position delivers over `store`.
    async fn tailed(
        shards: &'static [Recorded],
        later: Listing,
        handling: Duration,
        store: Arc<dyn LeaseStore>,
    ) -> Vec<String> {
        delivered(shards, later, handling, None, store, &Asked::default()).await
    }

    #[tokio::test(start_paused = true)]
    async fn a_split_while_the_first_record_is_handled_keeps_order_and_loses_nothing() {
        let store = Arc::new(MemoryLeaseStore::default());

        let seen = tailed(LAGGING, Listing::Split, Duration::from_secs(30), store).await;

        all_of_the_parent_then_the_child(&seen);
    }

    #[tokio::test(start_paused = true)]
    async fn a_split_of_a_quiet_shard_loses_nothing_of_the_child() {
        const QUIET: &[Recorded] = &[
            shard("p", &[], true, &[]),
            shard("c", &["p"], false, &["c1"]),
        ];
        let store = Arc::new(MemoryLeaseStore::default());

        let seen = tailed(QUIET, Listing::Split, Duration::ZERO, store).await;

        assert_eq!(seen, ["c1"]);
    }

    #[tokio::test(start_paused = true)]
    async fn a_restart_reads_an_unsettled_parent_before_its_child() {
        let store = Arc::new(MemoryLeaseStore::default());
        handed_out(&store).await;

        let seen = tailed(LAGGING, Listing::Whole, Duration::from_secs(1), store).await;

        all_of_the_parent_then_the_child(&seen);
    }

    #[tokio::test(start_paused = true)]
    async fn a_start_at_the_tip_skips_a_shard_split_before_it_and_never_read() {
        const OLD: &[Recorded] = &[
            shard("p", &[], true, &["p1"]),
            shard("c", &["p"], false, &["c1"]),
        ];
        let store = Arc::new(MemoryLeaseStore::default());
        let asked = Asked::default();

        let seen = delivered(OLD, Listing::Whole, Duration::ZERO, None, store, &asked).await;

        assert_eq!(seen, [""; 0]);
        let child_opened = asked
            .lock()
            .expect("the log")
            .contains(&"c:LATEST".to_owned());
        assert!(child_opened, "the child opens at the tip");
    }

    #[tokio::test(start_paused = true)]
    async fn a_child_follows_a_parent_whose_lease_was_still_held_elsewhere() {
        let store = Arc::new(MemoryLeaseStore::default());
        handed_out(&store).await;
        let store = Arc::new(FencedOnce {
            store,
            fenced: AtomicBool::new(true),
            held: AtomicUsize::new(2),
        });

        let seen = tailed(LAGGING, Listing::Whole, Duration::from_secs(1), store).await;

        all_of_the_parent_then_the_child(&seen);
    }

    #[tokio::test(start_paused = true)]
    async fn a_child_follows_a_parent_whose_first_reader_gave_up() {
        let store = Arc::new(FencedOnce {
            store: Arc::new(MemoryLeaseStore::default()),
            fenced: AtomicBool::new(false),
            held: AtomicUsize::new(0),
        });

        let seen = tailed(LAGGING, Listing::Split, Duration::from_secs(1), store).await;

        all_of_the_parent_then_the_child(&seen);
    }

    /// The service stopped after `p` was read to its end, and `c` was split before it started
    /// again: `c` continues the reading of `p`, so `g` waits for it like any child.
    #[tokio::test(start_paused = true)]
    async fn a_restart_reads_an_unread_child_of_a_finished_parent_before_its_own_children() {
        const RESPLIT: &[Recorded] = &[
            shard("p", &[], true, &["p1"]),
            shard("c", &["p"], true, &["c1"]),
            shard("g", &["c"], false, &["g1"]),
        ];
        let store = Arc::new(MemoryLeaseStore::default());
        left(&store, "p", Some(SHARD_END)).await;

        let seen = tailed(RESPLIT, Listing::Whole, Duration::from_secs(1), store).await;

        assert_eq!(seen, ["c1", "g1"]);
    }

    /// What the stream holds once retention has removed `p`, split into `c` before.
    const PARENT_EXPIRED: &[Recorded] = &[shard("c", &["p"], false, &["c1"])];

    /// The service fell behind retention: the rest of `p` is gone, but `c` still holds what
    /// follows it, and a start at the tip of `c` would skip that.
    #[tokio::test(start_paused = true)]
    async fn a_child_of_an_expired_parent_read_in_part_opens_at_its_beginning() {
        let settled = Arc::new(MemoryLeaseStore::default());
        left(&settled, "p", Some("1")).await;
        let unsettled = Arc::new(MemoryLeaseStore::default());
        handed_out(&unsettled).await;

        for store in [settled, unsettled] {
            let seen = tailed(PARENT_EXPIRED, Listing::Whole, Duration::ZERO, store).await;

            assert_eq!(seen, ["c1"]);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_child_of_an_expired_parent_nobody_read_opens_at_the_tip() {
        let store = Arc::new(MemoryLeaseStore::default());

        let seen = tailed(PARENT_EXPIRED, Listing::Whole, Duration::ZERO, store).await;

        assert_eq!(seen, [""; 0]);
    }

    /// As above with `c` split too: `c` continues the reading of `p`, so `g` waits for it.
    #[tokio::test(start_paused = true)]
    async fn a_closed_child_of_an_expired_parent_read_in_part_is_read_before_its_own_children() {
        const RESPLIT: &[Recorded] = &[
            shard("c", &["p"], true, &["c1"]),
            shard("g", &["c"], false, &["g1"]),
        ];
        let store = Arc::new(MemoryLeaseStore::default());
        left(&store, "p", Some("1")).await;

        let seen = tailed(RESPLIT, Listing::Whole, Duration::from_secs(1), store).await;

        assert_eq!(seen, ["c1", "g1"]);
    }

    /// The table holds a row of the expired parent that no read can attribute, as one an earlier
    /// version wrote under the bare shard id. Nobody will ever mend it, and the child has its own
    /// row to go on from.
    #[tokio::test(start_paused = true)]
    async fn a_child_of_an_expired_parent_whose_row_cannot_be_read_is_still_read() {
        let row = Arc::new(MemoryLeaseStore::default());
        left(&row, "c", Some("0")).await;
        let store = Arc::new(Refusing {
            unreadable: Some("p"),
            ..Refusing::over(row)
        });

        let seen = tailed(PARENT_EXPIRED, Listing::Whole, Duration::ZERO, store).await;

        assert_eq!(seen, ["c1"]);
    }

    /// `a` is read here, `p` by another instance, and `c`, a child of `p`, waits here for it. `c`
    /// holds `c-old`, and `c-new` once `published` says so.
    fn waiting_child(published: bool, request: &http::Request<SdkBody>) -> http::Response<SdkBody> {
        const SHARDS: &[Recorded] = &[
            shard("a", &[], false, &["a1"]),
            shard("p", &[], true, &["p1"]),
            shard("c", &["p"], false, &["c-old", "c-new"]),
        ];
        let target = request.headers()["x-amz-target"]
            .to_str()
            .expect("a target is text");
        let body: Value = serde_json::from_slice(request.body().bytes().expect("a JSON request"))
            .expect("a request is JSON");
        let end = if published { 2 } else { 1 };
        let answer = if target.ends_with("GetShardIterator") && body["ShardId"] == "c" {
            let from = match body["ShardIteratorType"].as_str() {
                Some("LATEST") => end,
                Some("AT_SEQUENCE_NUMBER") => {
                    let sequence = body["StartingSequenceNumber"].as_str().expect("a sequence");
                    sequence.parse::<usize>().expect("a number") - 1
                }
                _ => 0,
            };
            json!({ "ShardIterator": format!("c@{from}") })
        } else if let Some(from) = body["ShardIterator"]
            .as_str()
            .and_then(|iterator| iterator.strip_prefix("c@"))
        {
            let from: usize = from.parse().expect("a number");
            let records: Vec<Value> = (from..end)
                .map(|index| {
                    json!({
                        "SequenceNumber": format!("{}", index + 1),
                        "Data": base64::encode(SHARDS[2].records[index]),
                        "PartitionKey": "k",
                    })
                })
                .collect();
            json!({ "Records": records, "NextShardIterator": format!("c@{end}") })
        } else {
            return answer(SHARDS, None, false, request);
        };
        http::Response::builder()
            .header("content-type", "application/x-amz-json-1.1")
            .body(SdkBody::from(answer.to_string()))
            .expect("a response builds")
    }

    /// A seek to the tip that a waiting child took: what is published to the child after the seek
    /// returned arrives once its turn comes, and what it held before the seek does not.
    #[tokio::test(start_paused = true)]
    async fn a_seek_to_the_tip_keeps_what_reaches_a_waiting_child_after_it() {
        let store = Arc::new(MemoryLeaseStore::default());
        // The other instance has handed out a record of the parent and still reads it.
        left(&store, "p", None).await;
        let parent = LeaseKey::new("orders", "p");
        assert!(
            store
                .record_opened_at(&parent, "b", "1")
                .await
                .expect("record")
        );
        let published = Arc::new(AtomicBool::new(false));
        let service = Arc::clone(&published);
        let config = SdkConfig::builder()
            .behavior_version(BehaviorVersion::latest())
            .region(Region::new("us-east-1"))
            .credentials_provider(SharedCredentialsProvider::new(Credentials::new(
                "test", "test", None, None, "test",
            )))
            .http_client(infallible_client_fn(move |request| {
                waiting_child(service.load(Ordering::Relaxed), &request)
            }))
            .build();
        let runtime = Handle::current();
        let core = Arc::new(Core {
            client: RuntimeClients::homed(config, Overrides::default(), &runtime),
            store: Arc::clone(&store) as Arc<dyn LeaseStore>,
            owner: "instance-a".to_owned(),
            closed: false.into(),
            runtime,
        });
        let claim = Arc::new(ReadStreams::default())
            .claim("orders")
            .expect("the stream is free");
        let mut subscriber =
            KinesisSubscriber::open(&core, KinesisStream::new("orders"), claim, NoOp).await;
        let seeker = subscriber.seeker();
        seeker
            .seek(KinesisPosition::horizon())
            .await
            .expect("the horizon is granted");
        let mut stream = std::pin::pin!(subscriber.stream());
        let first = stream.next().await.expect("open").expect("a delivery");
        assert_eq!(first.payload(), b"a1");
        first.ack().await.expect("the checkpoint is written");
        // The coordinator has taken the child by now.
        sleep(Duration::from_secs(1)).await;

        seeker
            .seek(KinesisPosition::latest())
            .await
            .expect("the tip is granted");
        published.store(true, Ordering::Relaxed);
        // The other instance finishes the parent.
        sleep(Duration::from_secs(10)).await;
        left(&store, "p", Some(SHARD_END)).await;

        let mut seen = Vec::new();
        while let Ok(Some(delivery)) = timeout(Duration::from_secs(45), stream.next()).await {
            let delivery = delivery.expect("a delivery");
            seen.push(String::from_utf8_lossy(delivery.payload()).into_owned());
            delivery.ack().await.expect("the checkpoint is written");
        }
        assert_eq!(seen, ["c-new"]);
    }

    fn json_response(status: u16, body: &Value) -> http::Response<SdkBody> {
        http::Response::builder()
            .status(status)
            .header("content-type", "application/x-amz-json-1.1")
            .body(SdkBody::from(body.to_string()))
            .expect("a response builds")
    }

    /// A subscription over `store`, answered by `service`.
    async fn opened<Store: LeaseStore + 'static>(
        store: &Arc<Store>,
        service: impl Fn(http::Request<SdkBody>) -> http::Response<SdkBody> + Send + Sync + 'static,
    ) -> KinesisSubscriber<NoOp> {
        let config = SdkConfig::builder()
            .behavior_version(BehaviorVersion::latest())
            .region(Region::new("us-east-1"))
            .credentials_provider(SharedCredentialsProvider::new(Credentials::new(
                "test", "test", None, None, "test",
            )))
            .http_client(infallible_client_fn(service))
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
        KinesisSubscriber::open(&core, KinesisStream::new("orders"), claim, NoOp).await
    }

    /// The answers for one open shard `s` of four records, one to a read: an iterator names how
    /// many are read. `fault` answers a read instead when it has something to say.
    fn four_records(
        request: &http::Request<SdkBody>,
        fault: impl FnOnce(usize) -> Option<&'static str>,
    ) -> http::Response<SdkBody> {
        let target = request.headers()["x-amz-target"]
            .to_str()
            .expect("a target is text");
        let body: Value = serde_json::from_slice(request.body().bytes().expect("a JSON request"))
            .expect("a request is JSON");
        if target.ends_with("ListShards") {
            let open = listed(&shard("s", &[], false, &[]), false);
            return json_response(200, &json!({ "Shards": [open] }));
        }
        if target.ends_with("GetShardIterator") {
            let sequence = || {
                let sequence = body["StartingSequenceNumber"].as_str();
                sequence.expect("a sequence").parse::<usize>()
            };
            let read = match body["ShardIteratorType"].as_str() {
                Some("AT_SEQUENCE_NUMBER") => sequence().expect("a number") - 1,
                Some("AFTER_SEQUENCE_NUMBER") => sequence().expect("a number"),
                _ => 0,
            };
            return json_response(200, &json!({ "ShardIterator": read.to_string() }));
        }
        let read: usize = body["ShardIterator"]
            .as_str()
            .and_then(|read| read.parse().ok())
            .expect("an iterator");
        if let Some(error) = fault(read) {
            return json_response(400, &json!({ "__type": error }));
        }
        let records: Vec<Value> = (read + 1..=4)
            .take(1)
            .map(|sequence| {
                json!({
                    "SequenceNumber": sequence.to_string(),
                    "Data": base64::encode(sequence.to_string()),
                    "PartitionKey": "k",
                })
            })
            .collect();
        let next = (read + records.len()).to_string();
        json_response(
            200,
            &json!({ "Records": records, "NextShardIterator": next }),
        )
    }

    /// What a subscription sought to the horizon delivers before it goes quiet, past the errors
    /// it reports on the way.
    async fn rebuilt(mut subscriber: KinesisSubscriber<NoOp>) -> Vec<String> {
        subscriber
            .seeker()
            .seek(KinesisPosition::horizon())
            .await
            .expect("the horizon is granted");
        let mut seen = Vec::new();
        let mut stream = std::pin::pin!(subscriber.stream());
        while let Ok(Some(delivery)) = timeout(Duration::from_secs(45), stream.next()).await {
            let Ok(delivery) = delivery else { continue };
            seen.push(String::from_utf8_lossy(delivery.payload()).into_owned());
            delivery.ack().await.expect("the checkpoint is written");
        }
        seen
    }

    /// The row an earlier run left behind: nobody holds it, and its checkpoint is at `3`.
    async fn run_before() -> Arc<MemoryLeaseStore> {
        let store = Arc::new(MemoryLeaseStore::default());
        left(&store, "s", Some("3")).await;
        store
    }

    #[tokio::test(start_paused = true)]
    async fn an_iterator_that_expires_before_the_first_record_keeps_the_position() {
        let expired = AtomicBool::new(false);
        let subscriber = opened(&run_before().await, move |request| {
            four_records(&request, |read| {
                (read == 0 && !expired.swap(true, Ordering::Relaxed))
                    .then_some("ExpiredIteratorException")
            })
        })
        .await;

        assert_eq!(rebuilt(subscriber).await, ["1", "2", "3", "4"]);
    }

    /// A record the handler retried holds the checkpoint until it is handled. An expired iterator
    /// reads it again, and once every record is handled the checkpoint follows.
    #[tokio::test(start_paused = true)]
    async fn a_retried_record_read_again_after_an_expired_iterator_lets_the_checkpoint_go() {
        let store = Arc::new(MemoryLeaseStore::default());
        left(&store, "s", Some("0")).await;
        let expired = AtomicBool::new(false);
        let mut subscriber = opened(&store, move |request| {
            four_records(&request, |read| {
                (read == 4 && !expired.swap(true, Ordering::Relaxed))
                    .then_some("ExpiredIteratorException")
            })
        })
        .await;

        let mut seen = Vec::new();
        let mut stream = pin!(subscriber.stream());
        while let Ok(Some(delivery)) = timeout(Duration::from_secs(45), stream.next()).await {
            let delivery = delivery.expect("a delivery");
            seen.push(String::from_utf8_lossy(delivery.payload()).into_owned());
            if seen.len() == 2 {
                assert!(delivery.nack(true).await.is_err(), "a log cannot requeue");
            } else {
                delivery.ack().await.expect("the checkpoint is written");
            }
        }

        assert_eq!(seen, ["1", "2", "3", "4", "2", "3", "4"]);
        let row = store.read(&LeaseKey::new("orders", "s")).await;
        let checkpoint = row.expect("the store answers").checkpoint;
        assert_eq!(checkpoint.as_deref(), Some("4"));
    }

    /// The service refuses the shard's first iterator, so the start position finds no reader to
    /// move: the shard's next reader opens there, not at the checkpoint of the earlier run.
    #[tokio::test(start_paused = true)]
    async fn a_shard_whose_first_iterator_is_refused_opens_at_the_position() {
        let refused = AtomicBool::new(false);
        let subscriber = opened(&run_before().await, move |request| {
            let target = request.headers()["x-amz-target"]
                .to_str()
                .expect("a target is text");
            if target.ends_with("GetShardIterator") && !refused.swap(true, Ordering::Relaxed) {
                return json_response(400, &json!({ "__type": "InvalidArgumentException" }));
            }
            four_records(&request, |_| None)
        })
        .await;

        assert_eq!(rebuilt(subscriber).await, ["1", "2", "3", "4"]);
    }

    /// The first listing fails, so the start position finds no reader at all.
    #[tokio::test(start_paused = true)]
    async fn a_start_position_outlives_a_failed_first_listing() {
        let refused = AtomicBool::new(false);
        let subscriber = opened(&run_before().await, move |request| {
            let target = request.headers()["x-amz-target"]
                .to_str()
                .expect("a target is text");
            if target.ends_with("ListShards") && !refused.swap(true, Ordering::Relaxed) {
                return json_response(400, &json!({ "__type": "InvalidArgumentException" }));
            }
            four_records(&request, |_| None)
        })
        .await;

        assert_eq!(rebuilt(subscriber).await, ["1", "2", "3", "4"]);
    }

    /// The service refuses the position on every shard, and the caller has the error. The position
    /// is not the subscription's then: a child that opens later reads from its beginning.
    #[tokio::test(start_paused = true)]
    async fn a_refused_position_does_not_reach_a_child_opened_later() {
        const SPLIT: &[Recorded] = &[
            shard("p", &[], true, &["p1"]),
            shard("c", &["p"], false, &["c1"]),
        ];
        let listings = AtomicUsize::new(0);
        let store = Arc::new(MemoryLeaseStore::default());
        let mut subscriber = opened(&store, move |request| {
            let target = request.headers()["x-amz-target"]
                .to_str()
                .expect("a target is text");
            if target.ends_with("ListShards") {
                listings.fetch_add(1, Ordering::Relaxed);
            }
            let body = request.body().bytes().expect("a JSON request");
            let body: Value = serde_json::from_slice(body).expect("a request is JSON");
            if body["ShardIteratorType"] == "AT_TIMESTAMP" {
                return json_response(400, &json!({ "__type": "InvalidArgumentException" }));
            }
            answer(SPLIT, None, listings.load(Ordering::Relaxed) <= 1, &request)
        })
        .await;
        let refused = subscriber
            .seeker()
            .seek(KinesisPosition::timestamp(1_000))
            .await;
        assert!(
            matches!(refused, Err(KinesisError::Read { .. })),
            "{refused:?}"
        );

        let mut seen = Vec::new();
        let mut stream = pin!(subscriber.stream());
        while let Ok(Some(delivery)) = timeout(Duration::from_secs(45), stream.next()).await {
            let delivery = delivery.expect("a delivery");
            seen.push(String::from_utf8_lossy(delivery.payload()).into_owned());
            delivery.ack().await.expect("the checkpoint is written");
        }

        assert_eq!(seen, ["p1", "c1"]);
    }

    /// A seek handle outlives the subscription it came from. Nothing is left to move then, so no
    /// position is granted, neither while the readers are still stopping nor after they have.
    #[tokio::test(start_paused = true)]
    async fn a_seek_after_the_subscription_is_dropped_is_refused() {
        let subscriber = opened(&run_before().await, |request| {
            four_records(&request, |_| None)
        })
        .await;
        let seeker = subscriber.seeker();
        drop(subscriber);

        for wait in [Duration::ZERO, Duration::from_secs(60)] {
            sleep(wait).await;
            for position in [
                KinesisPosition::horizon(),
                KinesisPosition::latest(),
                KinesisPosition::sequence("s", "1"),
            ] {
                let answer = seeker.seek(position.clone()).await;
                assert!(
                    matches!(answer, Err(KinesisError::NotConnected)),
                    "{position:?} after {wait:?}: {answer:?}"
                );
            }
        }
    }

    /// The readers stop without answering a seek that the subscription is dropped under.
    #[tokio::test(start_paused = true)]
    async fn a_seek_under_way_when_the_subscription_is_dropped_is_refused() {
        let subscriber = opened(&run_before().await, |request| {
            four_records(&request, |_| None)
        })
        .await;
        let seeker = subscriber.seeker();
        let mut seek = pin!(seeker.seek(KinesisPosition::horizon()));
        assert!(poll!(&mut seek).is_pending(), "the reader has not answered");

        drop(subscriber);

        let answer = seek.await;
        assert!(
            matches!(answer, Err(KinesisError::NotConnected)),
            "{answer:?}"
        );
    }

    /// Longer than the reader retries for, so it gives up and the shard gets another one.
    const OUTAGE: Duration = Duration::from_secs(15);

    #[tokio::test(start_paused = true)]
    async fn a_reader_that_gave_up_before_the_first_record_keeps_the_position() {
        let began = Instant::now();
        let subscriber = opened(&run_before().await, move |request| {
            four_records(&request, |_| {
                (began.elapsed() < OUTAGE).then_some("InvalidArgumentException")
            })
        })
        .await;

        assert_eq!(rebuilt(subscriber).await, ["1", "2", "3", "4"]);
    }

    /// Another instance held the shard while this one was out, and moved its checkpoint on.
    #[tokio::test(start_paused = true)]
    async fn a_checkpoint_moved_by_another_instance_wins_over_the_position() {
        let store = run_before().await;
        let (row, began) = (Arc::clone(&store), Instant::now());
        let moved = AtomicBool::new(false);
        let subscriber = opened(&store, move |request| {
            four_records(&request, |read| {
                let out = began.elapsed() < OUTAGE;
                // A read at the sought position: the reading has seen the row by now.
                if out && read == 0 && !moved.swap(true, Ordering::Relaxed) {
                    let row = Arc::clone(&row);
                    // The reader holds the lease, so the write goes under its name.
                    tokio::spawn(async move {
                        let key = LeaseKey::new("orders", "s");
                        row.checkpoint(&key, "instance-a", "2").await
                    });
                }
                out.then_some("InvalidArgumentException")
            })
        })
        .await;

        assert_eq!(rebuilt(subscriber).await, ["3", "4"]);
    }

    /// A finished shard is read again, the reader gives up, and the next one's iterator expires
    /// before it hands anything out. The row still calls the shard finished, which is not this
    /// reading's word.
    #[tokio::test(start_paused = true)]
    async fn a_finished_shard_read_again_outlives_a_reader_that_gave_up_and_an_expired_iterator() {
        let store = Arc::new(MemoryLeaseStore::default());
        left(&store, "s", Some(SHARD_END)).await;
        let reads = AtomicUsize::new(0);
        let subscriber = opened(&store, move |request| {
            four_records(&request, |_| match reads.fetch_add(1, Ordering::Relaxed) {
                // As many failures as the reader gives up after.
                0..=10 => Some("InvalidArgumentException"),
                11 => Some("ExpiredIteratorException"),
                _ => None,
            })
        })
        .await;

        assert_eq!(rebuilt(subscriber).await, ["1", "2", "3", "4"]);
    }

    /// The answers for a closed shard `p` of one record and its child `c` of two, whose first
    /// reads fail as often as a reader takes to give up.
    fn parent_and_child(
        fault: impl Fn(&str, usize) -> Option<&'static str> + Send + Sync + 'static,
    ) -> impl Fn(http::Request<SdkBody>) -> http::Response<SdkBody> + Send + Sync + 'static {
        move |request| {
            let target = request.headers()["x-amz-target"]
                .to_str()
                .expect("a target is text");
            let body: Value =
                serde_json::from_slice(request.body().bytes().expect("a JSON request"))
                    .expect("a request is JSON");
            if target.ends_with("ListShards") {
                let parent = listed(&shard("p", &[], true, &[]), true);
                let child = listed(&shard("c", &["p"], false, &[]), false);
                return json_response(200, &json!({ "Shards": [parent, child] }));
            }
            if target.ends_with("GetShardIterator") {
                let id = body["ShardId"].as_str().expect("a shard id");
                let sequence = body["StartingSequenceNumber"].as_str();
                let named: usize = sequence.map_or(0, |named| named.parse().expect("a number"));
                let at = body["ShardIteratorType"] == "AT_SEQUENCE_NUMBER";
                let read = named - usize::from(at);
                let iterator = format!("{id}:{read}");
                return json_response(200, &json!({ "ShardIterator": iterator }));
            }
            let iterator = body["ShardIterator"].as_str().expect("an iterator");
            let (id, read) = iterator.split_once(':').expect("a shard and a count");
            let read: usize = read.parse().expect("a count");
            if let Some(error) = fault(id, read) {
                return json_response(400, &json!({ "__type": error }));
            }
            let held = if id == "p" { 1 } else { 2 };
            let records: Vec<Value> = (read + 1..=held)
                .take(1)
                .map(|sequence| {
                    json!({
                        "SequenceNumber": sequence.to_string(),
                        "Data": base64::encode(format!("{id}{sequence}")),
                        "PartitionKey": "k",
                    })
                })
                .collect();
            if id == "p" {
                return json_response(200, &json!({ "Records": records }));
            }
            let next = format!("{id}:{}", read + records.len());
            json_response(
                200,
                &json!({ "Records": records, "NextShardIterator": next }),
            )
        }
    }

    /// The child's first eleven reads fail, as often as a reader takes to give up.
    fn child_fails_at_first() -> impl Fn(&str, usize) -> Option<&'static str> + Send + Sync {
        let reads = AtomicUsize::new(0);
        move |id, _| {
            (id == "c" && reads.fetch_add(1, Ordering::Relaxed) <= 10)
                .then_some("InvalidArgumentException")
        }
    }

    /// A child that lost its lease while it waited opens at the position when it is taken again,
    /// with nothing left of the reader before: the row's checkpoint is still an earlier run's.
    #[tokio::test(start_paused = true)]
    async fn a_child_taken_again_after_losing_its_lease_in_the_wait_keeps_the_position() {
        let row = Arc::new(MemoryLeaseStore::default());
        left(&row, "c", Some("1")).await;
        let store = Arc::new(Refusing {
            renewal: AtomicBool::new(true),
            // Another instance holds the parent for one listing, so the child waits for it.
            held: AtomicUsize::new(1),
            ..Refusing::over(row)
        });
        let subscriber = opened(&store, parent_and_child(child_fails_at_first())).await;

        assert_eq!(rebuilt(subscriber).await, ["p1", "c1", "c2"]);
    }

    /// A child that waited for its parent opens at the position whatever its row says, so the
    /// checkpoint there is an earlier run's for its next reader too.
    #[tokio::test(start_paused = true)]
    async fn a_child_whose_reader_gave_up_after_its_turn_keeps_the_position() {
        let store = Arc::new(MemoryLeaseStore::default());
        left(&store, "c", Some("1")).await;
        let subscriber = opened(&store, parent_and_child(child_fails_at_first())).await;

        assert_eq!(rebuilt(subscriber).await, ["p1", "c1", "c2"]);
    }

    /// A store that answers, once each, the first record of a reading or a renewal as if the
    /// lease were gone.
    struct Refusing {
        store: Arc<MemoryLeaseStore>,
        refused: AtomicBool,
        renewal: AtomicBool,
        /// How many takes of `p` find its lease held by another instance.
        held: AtomicUsize,
        /// How many of the next checkpoint writes are refused.
        unwritten: AtomicUsize,
        /// The checkpoint writes answered for a shard other than `p`, refused ones included.
        writes: AtomicUsize,
        /// How long a take of this shard waits for the store.
        slow_take: Option<(&'static str, Duration)>,
        /// The first record of a reading of any shard but this one takes half a minute to record.
        prompt: Option<&'static str>,
        /// How often the row of the shard `root` was read.
        root_reads: AtomicUsize,
        /// Every read of this shard's row fails.
        unreadable: Option<&'static str>,
    }

    impl Refusing {
        /// Over `store`, refusing nothing.
        fn over(store: Arc<MemoryLeaseStore>) -> Self {
            Self {
                store,
                refused: AtomicBool::new(true),
                renewal: AtomicBool::new(false),
                held: AtomicUsize::new(0),
                unwritten: AtomicUsize::new(0),
                writes: AtomicUsize::new(0),
                slow_take: None,
                prompt: None,
                root_reads: AtomicUsize::new(0),
                unreadable: None,
            }
        }
    }

    impl LeaseStore for Refusing {
        fn acquire<'a>(
            &'a self,
            key: &'a LeaseKey,
            owner: &'a str,
            ttl: Duration,
        ) -> BoxFuture<'a, Result<bool, LeaseError>> {
            if key.shard() == "p" && self.held.load(Ordering::Relaxed) > 0 {
                self.held.fetch_sub(1, Ordering::Relaxed);
                return Box::pin(async { Ok(false) });
            }
            if let Some((shard, wait)) = self.slow_take
                && shard == key.shard()
            {
                return Box::pin(async move {
                    sleep(wait).await;
                    self.store.acquire(key, owner, ttl).await
                });
            }
            self.store.acquire(key, owner, ttl)
        }

        fn renew<'a>(
            &'a self,
            key: &'a LeaseKey,
            owner: &'a str,
            ttl: Duration,
        ) -> BoxFuture<'a, Result<bool, LeaseError>> {
            if key.shard() != "p" && self.renewal.swap(false, Ordering::Relaxed) {
                return Box::pin(async { Ok(false) });
            }
            self.store.renew(key, owner, ttl)
        }

        fn checkpoint<'a>(
            &'a self,
            key: &'a LeaseKey,
            owner: &'a str,
            sequence: &'a str,
        ) -> BoxFuture<'a, Result<bool, LeaseError>> {
            Box::pin(async move {
                let refused = self.unwritten.load(Ordering::Relaxed);
                let written = if refused > 0 {
                    self.unwritten.store(refused - 1, Ordering::Relaxed);
                    Ok(false)
                } else {
                    self.store.checkpoint(key, owner, sequence).await
                };
                if key.shard() != "p" {
                    self.writes.fetch_add(1, Ordering::Relaxed);
                }
                written
            })
        }

        fn record_opened_at<'a>(
            &'a self,
            key: &'a LeaseKey,
            owner: &'a str,
            sequence: &'a str,
        ) -> BoxFuture<'a, Result<bool, LeaseError>> {
            if self.prompt.is_some_and(|prompt| prompt != key.shard()) {
                return Box::pin(async move {
                    sleep(Duration::from_secs(30)).await;
                    self.store.record_opened_at(key, owner, sequence).await
                });
            }
            if !self.refused.swap(true, Ordering::Relaxed) {
                // Slow to answer, so a test may seek meanwhile.
                return Box::pin(async {
                    sleep(Duration::from_secs(1)).await;
                    Ok(false)
                });
            }
            self.store.record_opened_at(key, owner, sequence)
        }

        fn read<'a>(&'a self, key: &'a LeaseKey) -> BoxFuture<'a, Result<LeaseState, LeaseError>> {
            if key.shard() == "root" {
                self.root_reads.fetch_add(1, Ordering::Relaxed);
            }
            if self.unreadable == Some(key.shard()) {
                return Box::pin(async { Err("the row cannot be read".into()) });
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

    #[tokio::test(start_paused = true)]
    async fn a_reader_that_lost_its_lease_keeps_the_position() {
        let store = Arc::new(Refusing {
            refused: AtomicBool::new(false),
            ..Refusing::over(run_before().await)
        });
        let subscriber = opened(&store, |request| four_records(&request, |_| None)).await;

        assert_eq!(rebuilt(subscriber).await, ["1", "2", "3", "4"]);
    }

    /// The lease is lost with a seek still waiting for the reader: the shard's next reader takes the
    /// position up, since the seek has returned without an error.
    #[tokio::test(start_paused = true)]
    async fn a_seek_the_reader_stopped_before_taking_is_left_to_the_next_reader() {
        let store = Arc::new(Refusing {
            refused: AtomicBool::new(false),
            ..Refusing::over(run_before().await)
        });
        let subscriber = opened(&store, |request| four_records(&request, |_| None)).await;
        let last = KinesisPosition::sequence("s", "4");
        subscriber.seeker().seek(last).await.expect("granted");
        // The reader has read the last record and waits for the store.
        sleep(Duration::from_millis(500)).await;

        assert_eq!(rebuilt(subscriber).await, ["1", "2", "3", "4"]);
    }

    // A reading from the beginning settles up to exactly the checkpoint the earlier run left and
    // writes it: the row looks as it did, and it is this reading's now.

    #[tokio::test(start_paused = true)]
    async fn an_iterator_that_expires_after_the_old_checkpoint_is_written_again_goes_on_after_it() {
        let store = Arc::new(Refusing::over(run_before().await));
        let (row, expired) = (Arc::clone(&store), AtomicBool::new(false));
        let subscriber = opened(&store, move |request| {
            four_records(&request, |read| {
                if read != 3 || expired.load(Ordering::Relaxed) {
                    return None;
                }
                if row.writes.load(Ordering::Relaxed) < 3 {
                    return Some("ProvisionedThroughputExceededException");
                }
                expired.store(true, Ordering::Relaxed);
                Some("ExpiredIteratorException")
            })
        })
        .await;

        assert_eq!(rebuilt(subscriber).await, ["1", "2", "3", "4"]);
    }

    #[tokio::test(start_paused = true)]
    async fn a_reader_that_gives_up_after_the_old_checkpoint_is_written_again_goes_on_after_it() {
        let store = Arc::new(Refusing::over(run_before().await));
        let (row, began) = (Arc::clone(&store), OnceLock::new());
        let subscriber = opened(&store, move |request| {
            four_records(&request, |read| {
                if read != 3 {
                    return None;
                }
                if row.writes.load(Ordering::Relaxed) < 3 {
                    return Some("ProvisionedThroughputExceededException");
                }
                (began.get_or_init(Instant::now).elapsed() < OUTAGE)
                    .then_some("InvalidArgumentException")
            })
        })
        .await;

        assert_eq!(rebuilt(subscriber).await, ["1", "2", "3", "4"]);
    }

    #[tokio::test(start_paused = true)]
    async fn a_lease_lost_after_the_old_checkpoint_is_written_again_goes_on_after_it() {
        let store = Arc::new(Refusing::over(run_before().await));
        let (row, lost) = (Arc::clone(&store), AtomicBool::new(false));
        let subscriber = opened(&store, move |request| {
            four_records(&request, |read| {
                if read != 3 {
                    return None;
                }
                let written = row.writes.load(Ordering::Relaxed) >= 3;
                if written && !lost.swap(true, Ordering::Relaxed) {
                    row.renewal.store(true, Ordering::Relaxed);
                }
                (!written || row.renewal.load(Ordering::Relaxed))
                    .then_some("ProvisionedThroughputExceededException")
            })
        })
        .await;

        assert_eq!(rebuilt(subscriber).await, ["1", "2", "3", "4"]);
    }

    /// A child that waited for its parent writes its row's old checkpoint again after its turn.
    #[tokio::test(start_paused = true)]
    async fn a_child_that_writes_the_old_checkpoint_again_after_its_turn_goes_on_after_it() {
        let row = Arc::new(MemoryLeaseStore::default());
        left(&row, "c", Some("1")).await;
        let store = Arc::new(Refusing::over(row));
        let (writes, began) = (Arc::clone(&store), OnceLock::new());
        let subscriber = opened(
            &store,
            parent_and_child(move |id, read| {
                if id != "c" || read != 1 {
                    return None;
                }
                if writes.writes.load(Ordering::Relaxed) < 1 {
                    return Some("ProvisionedThroughputExceededException");
                }
                (began.get_or_init(Instant::now).elapsed() < OUTAGE)
                    .then_some("InvalidArgumentException")
            }),
        )
        .await;

        assert_eq!(rebuilt(subscriber).await, ["p1", "c1", "c2"]);
    }

    /// The write of a settlement was refused, so the row is still an earlier run's: going by it
    /// would skip the records between.
    #[tokio::test(start_paused = true)]
    async fn a_refused_checkpoint_does_not_make_the_old_row_this_readings() {
        let store = Arc::new(Refusing {
            unwritten: AtomicUsize::new(1),
            ..Refusing::over(run_before().await)
        });
        let (row, expired) = (Arc::clone(&store), AtomicBool::new(false));
        let subscriber = opened(&store, move |request| {
            four_records(&request, |read| {
                if read != 1 || expired.load(Ordering::Relaxed) {
                    return None;
                }
                if row.writes.load(Ordering::Relaxed) < 1 {
                    return Some("ProvisionedThroughputExceededException");
                }
                expired.store(true, Ordering::Relaxed);
                Some("ExpiredIteratorException")
            })
        })
        .await;

        assert_eq!(rebuilt(subscriber).await, ["1", "1", "2", "3", "4"]);
    }

    /// What a shard of four records, checkpointed at the third, delivers from the horizon when the
    /// iterator that has read `expires_at` of them expires once.
    async fn replayed_past_an_expiry(expires_at: usize) -> Vec<String> {
        let store = Arc::new(MemoryLeaseStore::default());
        left(&store, "s", Some("3")).await;
        let expired = AtomicBool::new(false);
        // Four records, one to a read. The iterator names how many are read.
        let mut subscriber = opened(&store, move |request| {
            let target = request.headers()["x-amz-target"]
                .to_str()
                .expect("a target is text");
            let body: Value =
                serde_json::from_slice(request.body().bytes().expect("a JSON request"))
                    .expect("a request is JSON");
            if target.ends_with("ListShards") {
                let open = listed(&shard("s", &[], false, &[]), false);
                return json_response(200, &json!({ "Shards": [open] }));
            }
            if target.ends_with("GetShardIterator") {
                let sequence = || {
                    let sequence = body["StartingSequenceNumber"].as_str();
                    sequence.expect("a sequence").parse::<usize>()
                };
                let read = match body["ShardIteratorType"].as_str() {
                    Some("AT_SEQUENCE_NUMBER") => sequence().expect("a number") - 1,
                    Some("AFTER_SEQUENCE_NUMBER") => sequence().expect("a number"),
                    _ => 0,
                };
                return json_response(200, &json!({ "ShardIterator": read.to_string() }));
            }
            let read: usize = body["ShardIterator"]
                .as_str()
                .and_then(|read| read.parse().ok())
                .expect("an iterator");
            if read == expires_at && !expired.swap(true, Ordering::Relaxed) {
                return json_response(400, &json!({ "__type": "ExpiredIteratorException" }));
            }
            let records: Vec<Value> = (read + 1..=4)
                .take(1)
                .map(|sequence| {
                    json!({
                        "SequenceNumber": sequence.to_string(),
                        "Data": base64::encode(sequence.to_string()),
                        "PartitionKey": "k",
                    })
                })
                .collect();
            let next = (read + records.len()).to_string();
            json_response(
                200,
                &json!({ "Records": records, "NextShardIterator": next }),
            )
        })
        .await;
        subscriber
            .seeker()
            .seek(KinesisPosition::horizon())
            .await
            .expect("the horizon is granted");

        let mut seen = Vec::new();
        let mut stream = std::pin::pin!(subscriber.stream());
        while let Ok(Some(delivery)) = timeout(Duration::from_secs(45), stream.next()).await {
            let delivery = delivery.expect("a delivery");
            seen.push(String::from_utf8_lossy(delivery.payload()).into_owned());
            // Long enough for the iterator to expire with the first record in the handler.
            sleep(Duration::from_secs(5)).await;
            delivery.ack().await.expect("the checkpoint is written");
        }
        seen
    }

    /// The start position reads behind the checkpoint an earlier run left. An iterator that
    /// expires before anything settles goes on from what this reading handed out: the old
    /// checkpoint would skip the records between.
    #[tokio::test(start_paused = true)]
    async fn an_iterator_that_expires_after_a_seek_does_not_go_back_to_the_old_checkpoint() {
        assert_eq!(replayed_past_an_expiry(1).await, ["1", "1", "2", "3", "4"]);
    }

    /// As above with nothing handed out yet, as when the service throttles every read since the
    /// seek: the reading starts again at the sought position.
    #[tokio::test(start_paused = true)]
    async fn an_iterator_that_expires_before_the_first_read_after_a_seek_keeps_the_position() {
        assert_eq!(replayed_past_an_expiry(0).await, ["1", "2", "3", "4"]);
    }

    /// A waiting child was sought to the tip, and a look past it fails. The iterator is still
    /// good, so the child does not fall back to the backlog the seek left behind.
    async fn delivered_past_a_failed_look(status: u16, error: &'static str) -> Vec<String> {
        let store = Arc::new(MemoryLeaseStore::default());
        left(&store, "p", None).await;
        let parent = LeaseKey::new("orders", "p");
        let handed_out = store.record_opened_at(&parent, "b", "1").await;
        assert!(handed_out.expect("record"));
        let (published, failing) = (
            Arc::new(AtomicBool::new(false)),
            Arc::new(AtomicBool::new(false)),
        );
        let (service, fails) = (Arc::clone(&published), Arc::clone(&failing));
        let mut subscriber = opened(&store, move |request| {
            let body = String::from_utf8_lossy(request.body().bytes().expect("a JSON request"));
            if fails.load(Ordering::Relaxed) && body.contains("c@") {
                return json_response(status, &json!({ "__type": error }));
            }
            waiting_child(service.load(Ordering::Relaxed), &request)
        })
        .await;
        let seeker = subscriber.seeker();
        let horizon = seeker.seek(KinesisPosition::horizon()).await;
        horizon.expect("the horizon is granted");
        let mut stream = std::pin::pin!(subscriber.stream());
        let first = stream.next().await.expect("open").expect("a delivery");
        first.ack().await.expect("the checkpoint is written");
        sleep(Duration::from_secs(1)).await;

        let tip = seeker.seek(KinesisPosition::latest()).await;
        tip.expect("the tip is granted");
        failing.store(true, Ordering::Relaxed);
        sleep(Duration::from_secs(20)).await;
        failing.store(false, Ordering::Relaxed);
        published.store(true, Ordering::Relaxed);
        left(&store, "p", Some(SHARD_END)).await;

        let mut seen = Vec::new();
        while let Ok(Some(delivery)) = timeout(Duration::from_secs(45), stream.next()).await {
            let delivery = delivery.expect("a delivery");
            seen.push(String::from_utf8_lossy(delivery.payload()).into_owned());
            delivery.ack().await.expect("the checkpoint is written");
        }
        seen
    }

    #[tokio::test(start_paused = true)]
    async fn a_failed_look_past_the_tip_keeps_the_tip() {
        for (status, error) in [
            (500, "InternalFailureException"),
            (503, "ServiceUnavailable"),
            (400, "ProvisionedThroughputExceededException"),
            (400, "KMSThrottlingException"),
        ] {
            let seen = delivered_past_a_failed_look(status, error).await;

            assert_eq!(seen, ["c-new"], "{error}");
        }
    }

    /// Refuses the first listing, so the start position finds no reader.
    fn first_listing_refused(
        service: impl Fn(http::Request<SdkBody>) -> http::Response<SdkBody> + Send + Sync + 'static,
    ) -> impl Fn(http::Request<SdkBody>) -> http::Response<SdkBody> + Send + Sync + 'static {
        let refused = AtomicBool::new(false);
        move |request| {
            let target = request.headers()["x-amz-target"]
                .to_str()
                .expect("a target is text");
            if target.ends_with("ListShards") && !refused.swap(true, Ordering::Relaxed) {
                return json_response(400, &json!({ "__type": "InvalidArgumentException" }));
            }
            service(request)
        }
    }

    /// The position reaches a shard once. A child that opened there and has settled a record goes
    /// on from its checkpoint when its reader gives up.
    #[tokio::test(start_paused = true)]
    async fn a_position_given_after_a_failed_listing_reaches_a_waiting_child_once() {
        let store = Arc::new(Refusing::over(Arc::new(MemoryLeaseStore::default())));
        let (writes, began) = (Arc::clone(&store), OnceLock::new());
        let service = parent_and_child(move |id, read| {
            if id != "c" || read != 1 {
                return None;
            }
            if writes.writes.load(Ordering::Relaxed) < 1 {
                return Some("ProvisionedThroughputExceededException");
            }
            (began.get_or_init(Instant::now).elapsed() < OUTAGE)
                .then_some("InvalidArgumentException")
        });
        let subscriber = opened(&store, first_listing_refused(service)).await;

        assert_eq!(rebuilt(subscriber).await, ["p1", "c1", "c2"]);
    }

    /// The position is for the shards this instance takes at its opening: one another instance held
    /// then goes on from the checkpoint that instance left.
    #[tokio::test(start_paused = true)]
    async fn a_position_given_after_a_failed_listing_leaves_a_shard_read_elsewhere() {
        let store = Arc::new(MemoryLeaseStore::default());
        left(&store, "s", None).await;
        let service = first_listing_refused(|request| four_records(&request, |_| None));
        let subscriber = opened(&store, service).await;
        let other = Arc::clone(&store);
        tokio::spawn(async move {
            sleep(Duration::from_secs(15)).await;
            left(&other, "s", Some("3")).await;
        });

        assert_eq!(rebuilt(subscriber).await, ["4"]);
    }

    /// A finished shard is read again from a timestamp, and its reader loses the lease with a seek
    /// to the horizon still waiting for it: the next reader opens where the later seek said.
    #[tokio::test(start_paused = true)]
    async fn a_later_seek_wins_over_where_a_finished_shard_was_read_again_from() {
        let row = Arc::new(MemoryLeaseStore::default());
        left(&row, "s", Some(SHARD_END)).await;
        let store = Arc::new(Refusing {
            refused: AtomicBool::new(false),
            ..Refusing::over(row)
        });
        let mut subscriber = opened(&store, |request| {
            if String::from_utf8_lossy(request.body().bytes().expect("a JSON request"))
                .contains("AT_TIMESTAMP")
            {
                return json_response(200, &json!({ "ShardIterator": "2" }));
            }
            four_records(&request, |_| None)
        })
        .await;
        let seeker = subscriber.seeker();
        let later = seeker.seek(KinesisPosition::timestamp(1_000)).await;
        later.expect("the timestamp is granted");
        {
            let mut stream = std::pin::pin!(subscriber.stream());
            // The reader has read a record and waits for the store.
            let early = timeout(Duration::from_millis(500), stream.next()).await;
            assert!(early.is_err(), "nothing is handed out yet");
        }

        assert_eq!(rebuilt(subscriber).await, ["1", "2", "3", "4"]);
    }

    /// The children of `p` are taken for the position one by one. The store is slow over the
    /// second, and the first loses its lease meanwhile: its next reader still opens at the
    /// position, not at the checkpoint of an earlier run.
    #[tokio::test(start_paused = true)]
    async fn a_child_that_lost_its_lease_while_its_siblings_were_taken_keeps_the_position() {
        const SPLIT: &[Recorded] = &[
            shard("p", &[], true, &["p1"]),
            shard("c", &["p"], false, &["c1"]),
            shard("d", &["p"], false, &["d1"]),
        ];
        let row = Arc::new(MemoryLeaseStore::default());
        // Read in part, so its children wait and are taken once the position is known.
        left(&row, "p", Some("0")).await;
        left(&row, "c", Some("1")).await;
        let store = Arc::new(Refusing {
            renewal: AtomicBool::new(true),
            slow_take: Some(("d", Duration::from_secs(5))),
            ..Refusing::over(row)
        });
        let asked = Asked::default();
        let log = Arc::clone(&asked);
        let subscriber = opened(&store, move |request| {
            let body: Value =
                serde_json::from_slice(request.body().bytes().expect("a JSON request"))
                    .expect("a request is JSON");
            if let (Some("c"), Some(kind)) =
                (body["ShardId"].as_str(), body["ShardIteratorType"].as_str())
            {
                log.lock().expect("the log").push(kind.to_owned());
            }
            answer(SPLIT, None, false, &request)
        })
        .await;

        rebuilt(subscriber).await;

        assert_eq!(*asked.lock().expect("the log"), ["TRIM_HORIZON"]);
    }

    /// A seek of the whole stream waits for slow readers, and the reader of `s` stops without an
    /// answer meanwhile: the next reader of `s`, which starts before the slow ones answer, opens at
    /// the position.
    #[tokio::test(start_paused = true)]
    async fn a_slow_shard_does_not_keep_the_position_from_the_next_reader_of_another() {
        // Several slow ones: the seek takes the shards in no fixed order.
        const SLOW: [&str; 7] = ["b1", "b2", "b3", "b4", "b5", "b6", "b7"];
        let store = Arc::new(Refusing {
            refused: AtomicBool::new(false),
            prompt: Some("s"),
            ..Refusing::over(run_before().await)
        });
        let mut subscriber = opened(&store, |request| {
            let body = String::from_utf8_lossy(request.body().bytes().expect("a JSON request"));
            if body.contains("StreamName") && !body.contains("ShardId") {
                let open: Vec<Value> = SLOW
                    .into_iter()
                    .chain(["s"])
                    .map(|id| listed(&shard(id, &[], false, &[]), false))
                    .collect();
                return json_response(200, &json!({ "Shards": open }));
            }
            // A slow shard holds one record, wherever it is opened.
            if body.contains(r#""ShardId":"b"#) {
                return json_response(200, &json!({ "ShardIterator": "slow" }));
            }
            if body.contains("slow") {
                let record = json!({ "SequenceNumber": "1", "Data": "Yg==", "PartitionKey": "k" });
                let records = json!({ "Records": [record], "NextShardIterator": "read" });
                return json_response(200, &records);
            }
            if body.contains(r#""read""#) {
                let none = json!({ "Records": [], "NextShardIterator": "read" });
                return json_response(200, &none);
            }
            four_records(&request, |_| None)
        })
        .await;
        let last = KinesisPosition::sequence("s", "4");
        subscriber.seeker().seek(last).await.expect("granted");
        {
            let mut stream = std::pin::pin!(subscriber.stream());
            // Every reader has read a record and waits for the store.
            let early = timeout(Duration::from_millis(500), stream.next()).await;
            assert!(early.is_err(), "nothing is handed out yet");
        }

        let mut seen = rebuilt(subscriber).await;

        seen.retain(|data| data != "b");
        assert_eq!(seen, ["1", "2", "3", "4"]);
    }

    /// A reader gives up with records still queued, and a seek reaches the shard's next reader:
    /// what the first one read is stale too. Its queue is dropped, and an acknowledgement of what
    /// it had handed out does not checkpoint past the sought position.
    #[tokio::test(start_paused = true)]
    async fn a_seek_drops_what_the_reader_before_the_live_one_read() {
        let store = Arc::new(MemoryLeaseStore::default());
        let began = OnceLock::new();
        let mut subscriber = opened(&store, move |request| {
            four_records(&request, |read| {
                (read == 3 && began.get_or_init(Instant::now).elapsed() < OUTAGE)
                    .then_some("InvalidArgumentException")
            })
        })
        .await;
        let seeker = subscriber.seeker();
        let start = seeker.seek(KinesisPosition::horizon()).await;
        start.expect("the horizon is granted");
        let mut stream = std::pin::pin!(subscriber.stream());
        // Past the errors of the reads made before the seek.
        let held = loop {
            if let Ok(delivery) = stream.next().await.expect("open") {
                break delivery;
            }
        };
        assert_eq!(held.payload(), b"1");
        // The first reader has given up by then, and the next one reads.
        sleep(Duration::from_secs(40)).await;

        let last = seeker.seek(KinesisPosition::sequence("s", "4")).await;
        last.expect("the position is granted");
        held.ack().await.expect("a stale record settles");
        let row = store.read(&LeaseKey::new("orders", "s")).await;
        assert_eq!(row.expect("the store answers").checkpoint, None);

        let mut seen = Vec::new();
        while let Ok(Some(delivery)) = timeout(Duration::from_secs(45), stream.next()).await {
            let Ok(delivery) = delivery else { continue };
            seen.push(String::from_utf8_lossy(delivery.payload()).into_owned());
            delivery.ack().await.expect("the checkpoint is written");
        }
        assert_eq!(seen, ["4"]);
    }

    /// A seek arrives during the last read a reader makes before it gives up, so the position is
    /// left to the shard's next reader: what the first one read is stale there as well.
    #[tokio::test(start_paused = true)]
    async fn a_position_left_to_the_next_reader_drops_what_the_one_before_read() {
        type Sought = BoxFuture<'static, Result<(), KinesisError>>;
        let store = Arc::new(MemoryLeaseStore::default());
        let seeker: Arc<OnceLock<KinesisSeeker>> = Arc::default();
        let sought: Arc<OnceLock<JoinHandle<Result<(), KinesisError>>>> = Arc::default();
        let (sends, left) = (Arc::clone(&seeker), Arc::clone(&sought));
        let failures = AtomicUsize::new(0);
        let mut subscriber = opened(&store, move |request| {
            four_records(&request, |read| {
                // The reads made before the seeker is there do not fail.
                let seeker = sends.get().filter(|_| read == 3)?.clone();
                let failed = failures.fetch_add(1, Ordering::Relaxed);
                if failed == 10 {
                    let mut seek: Sought =
                        Box::pin(async move { seeker.seek(KinesisPosition::horizon()).await });
                    // Polled once, it has sent its command to the reader.
                    assert!((&mut seek).now_or_never().is_none());
                    assert!(left.set(tokio::spawn(seek)).is_ok(), "one seek is left");
                }
                (failed <= 10).then_some("InvalidArgumentException")
            })
        })
        .await;
        assert!(seeker.set(subscriber.seeker()).is_ok(), "set once");
        let start = subscriber.seeker().seek(KinesisPosition::horizon()).await;
        start.expect("the horizon is granted");
        let mut stream = std::pin::pin!(subscriber.stream());
        let held = stream.next().await.expect("open").expect("a delivery");
        assert_eq!(held.payload(), b"1");
        // The first reader gives up on the way, and the next one reads.
        sleep(Duration::from_secs(40)).await;
        let answered = sought.get().is_some_and(JoinHandle::is_finished);
        assert!(answered, "the reader gave up with the seek waiting");
        held.ack().await.expect("a stale record settles");
        let row = store.read(&LeaseKey::new("orders", "s")).await;
        assert_eq!(row.expect("the store answers").checkpoint, None);

        let mut seen = Vec::new();
        while let Ok(Some(delivery)) = timeout(Duration::from_secs(45), stream.next()).await {
            let Ok(delivery) = delivery else { continue };
            seen.push(String::from_utf8_lossy(delivery.payload()).into_owned());
            delivery.ack().await.expect("the checkpoint is written");
        }
        assert_eq!(seen, ["1", "2", "3", "4"]);
    }

    /// A stream that scales up and down again closes a split and a merge each time. A first start
    /// at the tip follows the closed parents of every shard, and two ways lead to each merge.
    #[tokio::test(start_paused = true)]
    async fn a_start_at_the_tip_looks_at_an_ancestor_once_per_shard() {
        const ROUNDS: usize = 8;
        let store = Arc::new(Refusing::over(Arc::new(MemoryLeaseStore::default())));
        let named = |id: &str, parents: &[&str], closed: bool| {
            let mut named = listed(&shard("", &[], closed, &[]), closed);
            named["ShardId"] = id.into();
            for (field, parent) in ["ParentShardId", "AdjacentParentShardId"]
                .iter()
                .zip(parents)
            {
                named[*field] = (*parent).into();
            }
            named
        };
        let mut shards = vec![named("root", &[], true)];
        let mut last = "root".to_owned();
        for round in 0..ROUNDS {
            let (low, high) = (format!("low{round}"), format!("high{round}"));
            shards.push(named(&low, &[&last], true));
            shards.push(named(&high, &[&last], true));
            last = format!("merged{round}");
            shards.push(named(&last, &[&low, &high], round + 1 < ROUNDS));
        }
        let count = shards.len();
        let listing = json!({ "Shards": shards });
        let _subscriber = opened(&store, move |request| {
            let target = request.headers()["x-amz-target"]
                .to_str()
                .expect("a target is text");
            if target.ends_with("ListShards") {
                json_response(200, &listing)
            } else {
                json_response(200, &json!({ "ShardIterator": "tip" }))
            }
        })
        .await;

        // Once for each shard that descends from it, and twice for its own reader.
        let reads = store.root_reads.load(Ordering::Relaxed);
        assert!(reads <= count + 1, "{reads} reads for {count} shards");
    }

    /// A waiting child loses its lease, and another instance reads it on before it comes back: it
    /// goes on from the checkpoint that instance left, not from the position again.
    #[tokio::test(start_paused = true)]
    async fn a_position_left_to_the_next_reader_gives_way_to_another_instances_progress() {
        let row = Arc::new(MemoryLeaseStore::default());
        // The other instance reads the parent, so the child waits here.
        handed_out(&row).await;
        left(&row, "p", None).await;
        let store = Arc::new(Refusing {
            renewal: AtomicBool::new(true),
            ..Refusing::over(Arc::clone(&row))
        });
        let subscriber = opened(&store, parent_and_child(|_, _| None)).await;
        tokio::spawn(async move {
            // The child has lost its lease by now, and the next listing is still to come.
            sleep(Duration::from_secs(5)).await;
            let child = LeaseKey::new("orders", "c");
            row.release(&child, "instance-a").await.expect("release");
            left(&row, "c", None).await;
            left(&row, "p", Some(SHARD_END)).await;
            sleep(Duration::from_secs(10)).await;
            left(&row, "c", Some("1")).await;
        });

        assert_eq!(rebuilt(subscriber).await, ["c2"]);
    }

    /// A child waiting for its parent is sought to a record behind the checkpoint of an earlier
    /// run, and loses its lease before its turn: the seek was granted, so the shard's next reader
    /// opens at the record.
    #[tokio::test(start_paused = true)]
    async fn a_sequence_sought_by_a_waiting_child_outlives_its_lease() {
        let row = Arc::new(MemoryLeaseStore::default());
        handed_out(&row).await;
        left(&row, "p", None).await;
        left(&row, "c", Some("1")).await;
        let store = Arc::new(Refusing::over(Arc::clone(&row)));
        let mut subscriber = opened(&store, parent_and_child(|_, _| None)).await;
        let seeker = subscriber.seeker();
        let horizon = seeker.seek(KinesisPosition::horizon()).await;
        horizon.expect("the horizon is granted");
        let mut stream = std::pin::pin!(subscriber.stream());
        // The child is taken once the stream is polled, and waits.
        let early = timeout(Duration::from_secs(1), stream.next()).await;
        assert!(early.is_err(), "the parent is read elsewhere");

        let tip = seeker.seek(KinesisPosition::latest()).await;
        tip.expect("the tip is granted");
        let first = seeker.seek(KinesisPosition::sequence("c", "1")).await;
        first.expect("the record is granted");
        store.renewal.store(true, Ordering::Relaxed);
        sleep(Duration::from_secs(5)).await;
        assert!(!store.renewal.load(Ordering::Relaxed), "the lease is lost");
        left(&row, "p", Some(SHARD_END)).await;

        let mut seen = Vec::new();
        while let Ok(Some(delivery)) = timeout(Duration::from_secs(45), stream.next()).await {
            let delivery = delivery.expect("a delivery");
            seen.push(String::from_utf8_lossy(delivery.payload()).into_owned());
            delivery.ack().await.expect("the checkpoint is written");
        }
        assert_eq!(seen, ["c1", "c2"]);
    }

    /// The child `c` of a parent read elsewhere waits for its turn and takes the `granted` seeks.
    /// It loses its lease, the `gap` seeks are made before its next reader, and the parent ends.
    /// What the child's next reader delivers over a row with `checkpoint`.
    async fn sought_and_lost(
        checkpoint: Option<&str>,
        granted: &[KinesisPosition],
        gap: &[KinesisPosition],
    ) -> Vec<String> {
        let row = Arc::new(MemoryLeaseStore::default());
        handed_out(&row).await;
        left(&row, "p", None).await;
        if let Some(checkpoint) = checkpoint {
            left(&row, "c", Some(checkpoint)).await;
        }
        let store = Arc::new(Refusing::over(Arc::clone(&row)));
        let mut subscriber = opened(&store, parent_and_child(|_, _| None)).await;
        let seeker = subscriber.seeker();
        // A position in history has the child taken before the first record is read.
        let horizon = seeker.seek(KinesisPosition::horizon()).await;
        horizon.expect("the horizon is granted");
        let mut stream = std::pin::pin!(subscriber.stream());
        // The child is taken once the stream is polled, and waits.
        let early = timeout(Duration::from_secs(1), stream.next()).await;
        assert!(early.is_err(), "the parent is read elsewhere");

        for to in granted {
            seeker.seek(to.clone()).await.expect("granted");
        }
        store.renewal.store(true, Ordering::Relaxed);
        sleep(Duration::from_secs(5)).await;
        assert!(!store.renewal.load(Ordering::Relaxed), "the lease is lost");
        for to in gap {
            seeker.seek(to.clone()).await.expect("granted");
        }
        left(&row, "p", Some(SHARD_END)).await;

        let mut seen = Vec::new();
        while let Ok(Some(delivery)) = timeout(Duration::from_secs(45), stream.next()).await {
            let delivery = delivery.expect("a delivery");
            seen.push(String::from_utf8_lossy(delivery.payload()).into_owned());
            delivery.ack().await.expect("the checkpoint is written");
        }
        seen
    }

    /// A record, then the whole stream: the later seek wins, whether the reader that took the
    /// first one is still there to take the second or not.
    #[tokio::test(start_paused = true)]
    async fn a_stream_seek_wins_over_the_record_sought_before_it() {
        let record = KinesisPosition::sequence("c", "2");
        let horizon = KinesisPosition::horizon();
        let taken = sought_and_lost(Some("1"), &[record.clone(), horizon.clone()], &[]).await;
        assert_eq!(taken, ["c1", "c2"]);
        let in_the_gap = sought_and_lost(Some("1"), &[record], &[horizon]).await;
        assert_eq!(in_the_gap, ["c1", "c2"]);
    }

    /// The same for a seek to the tip, after which the next reader goes on from the checkpoint.
    #[tokio::test(start_paused = true)]
    async fn a_seek_to_the_tip_wins_over_the_record_sought_before_it() {
        let record = KinesisPosition::sequence("c", "1");
        let in_the_gap = sought_and_lost(Some("1"), &[record], &[KinesisPosition::latest()]).await;
        assert_eq!(in_the_gap, ["c2"]);
    }

    /// The whole stream, then a record: the record wins.
    #[tokio::test(start_paused = true)]
    async fn a_record_seek_wins_over_the_stream_seek_before_it() {
        for stream in [KinesisPosition::horizon(), KinesisPosition::latest()] {
            let record = KinesisPosition::sequence("c", "2");
            let seen = sought_and_lost(None, &[stream, record], &[]).await;
            assert_eq!(seen, ["c2"]);
        }
    }

    /// The two ways a shard is read.
    #[derive(Debug, Clone, Copy)]
    enum Form {
        Polling,
        FanOut,
    }

    /// What the recorded shard `s` was asked for, and whether it answers reads at all.
    #[derive(Default)]
    struct Shard4 {
        out: AtomicBool,
        /// Reads answer with no record.
        quiet: AtomicBool,
        /// The starting position of every iterator and subscription asked for.
        starts: Mutex<Vec<String>>,
    }

    impl Shard4 {
        /// The answers of [`four_records`], over either form of reading.
        fn answer(&self, request: &http::Request<SdkBody>) -> http::Response<SdkBody> {
            const RECORDS: &[(&str, &str)] = &[("1", "1"), ("2", "2"), ("3", "3"), ("4", "4")];
            let target = request.headers()["x-amz-target"]
                .to_str()
                .expect("a target is text");
            let down = self.out.load(Ordering::Relaxed);
            let asked = || {
                let body = request.body().bytes().expect("a JSON request");
                serde_json::from_slice::<Value>(body).expect("a request is JSON")
            };
            let note = |kind: &Value, sequence: &Value| {
                let kind = kind.as_str().expect("a position has a type");
                let start = sequence
                    .as_str()
                    .map_or_else(|| kind.to_owned(), |at| format!("{kind} {at}"));
                self.starts.lock().expect("the log").push(start);
            };
            if target.ends_with("GetShardIterator") {
                let body = asked();
                note(&body["ShardIteratorType"], &body["StartingSequenceNumber"]);
            }
            let quiet = self.quiet.load(Ordering::Relaxed);
            if quiet && !down && target.ends_with("GetRecords") {
                return json_response(200, &json!({ "Records": [], "NextShardIterator": "0" }));
            }
            if !target.ends_with("SubscribeToShard") {
                return four_records(request, |_| down.then_some("InvalidArgumentException"));
            }
            let body = asked();
            let position = &body["StartingPosition"];
            note(&position["Type"], &position["SequenceNumber"]);
            if down {
                return json_response(400, &json!({ "__type": "InvalidArgumentException" }));
            }
            let sequence = || {
                let sequence = position["SequenceNumber"].as_str().expect("a sequence");
                sequence.parse::<usize>().expect("a number")
            };
            let read = match position["Type"].as_str() {
                Some("AT_SEQUENCE_NUMBER") => sequence() - 1,
                Some("AFTER_SEQUENCE_NUMBER") => sequence(),
                _ => 0,
            };
            let records = if quiet { &[] } else { &RECORDS[read..] };
            subscribed(&[Frame::Event(records, Some("4"))])
        }

        fn starts(&self) -> Vec<String> {
            self.starts.lock().expect("the log").clone()
        }
    }

    async fn opened_as<Store: LeaseStore + 'static>(
        form: Form,
        store: &Arc<Store>,
        shard: &Arc<Shard4>,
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

    /// Waits for the reader of `s` to let its lease go, and takes it as `owner`.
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
    }

    async fn let_go(store: &MemoryLeaseStore, owner: &str) {
        let key = LeaseKey::new("orders", "s");
        store.release(&key, owner).await.expect("released");
    }

    /// How a reading of `s` ends before the seek: its row and its records.
    #[derive(Debug, Clone, Copy)]
    enum Before {
        /// The row holds the checkpoint this reading wrote.
        Written,
        /// The row still holds an earlier run's checkpoint.
        Earlier,
        /// The row has no checkpoint, only the first record read.
        Unwritten,
    }

    /// A stream-wide seek between a reader that gave up and the next one reaches that next one.
    #[tokio::test(start_paused = true)]
    async fn a_seek_between_two_readers_of_a_shard_reaches_the_next_one() {
        for form in [Form::Polling, Form::FanOut] {
            for before in [Before::Written, Before::Earlier, Before::Unwritten] {
                let store = match before {
                    Before::Unwritten => Arc::default(),
                    _ => run_before().await,
                };
                let shard = Arc::new(Shard4::default());
                let subscriber = opened_as(form, &store, &shard).await;
                let seeker = subscriber.seeker();
                let mut subscriber = subscriber;
                let mut stream = pin!(subscriber.stream());
                let ack = matches!(before, Before::Written);
                let read = drained(&mut stream, Duration::from_secs(2), ack).await;
                assert!(!read.is_empty(), "{form:?} {before:?}");

                shard.out.store(true, Ordering::Relaxed);
                taken(&store, "probe").await;
                let_go(&store, "probe").await;
                let refused = seeker.seek(KinesisPosition::sequence("s", "1")).await;
                assert!(refused.is_err(), "{form:?} {before:?}: no reader to move");
                seeker
                    .seek(KinesisPosition::horizon())
                    .await
                    .expect("granted");
                shard.out.store(false, Ordering::Relaxed);

                let seen = drained(&mut stream, Duration::from_secs(45), true).await;
                assert_eq!(seen, ["1", "2", "3", "4"], "{form:?} {before:?}");
                assert!(
                    shard.starts().iter().any(|start| start == "TRIM_HORIZON"),
                    "{form:?} {before:?}: {:?}",
                    shard.starts()
                );
            }
        }
    }

    /// The same for a reader that lost its lease to nobody.
    #[tokio::test(start_paused = true)]
    async fn a_seek_after_a_lease_was_lost_reaches_the_next_reader() {
        for form in [Form::Polling, Form::FanOut] {
            let row = run_before().await;
            let store = Arc::new(Refusing {
                refused: AtomicBool::new(true),
                ..Refusing::over(Arc::clone(&row))
            });
            let shard = Arc::new(Shard4::default());
            let mut subscriber = opened_as(form, &store, &shard).await;
            let seeker = subscriber.seeker();
            let mut stream = pin!(subscriber.stream());
            assert_eq!(
                drained(&mut stream, Duration::from_secs(2), true).await,
                ["4"]
            );

            store.renewal.store(true, Ordering::Relaxed);
            // Past the renewal, short of the next listing.
            sleep(Duration::from_secs(4)).await;
            assert!(!store.renewal.load(Ordering::Relaxed), "{form:?}: renewed");
            seeker
                .seek(KinesisPosition::horizon())
                .await
                .expect("granted");

            let seen = drained(&mut stream, Duration::from_secs(45), true).await;
            assert_eq!(seen, ["1", "2", "3", "4"], "{form:?}");
        }
    }

    /// After a seek to the tip in the gap the next reader goes on from the checkpoint: the tip has
    /// moved on by then.
    #[tokio::test(start_paused = true)]
    async fn a_seek_to_the_tip_between_two_readers_goes_on_from_the_checkpoint() {
        for form in [Form::Polling, Form::FanOut] {
            let store = run_before().await;
            let shard = Arc::new(Shard4::default());
            let mut subscriber = opened_as(form, &store, &shard).await;
            let seeker = subscriber.seeker();
            let mut stream = pin!(subscriber.stream());
            assert_eq!(
                drained(&mut stream, Duration::from_secs(2), true).await,
                ["4"]
            );

            shard.out.store(true, Ordering::Relaxed);
            taken(&store, "probe").await;
            let_go(&store, "probe").await;
            seeker
                .seek(KinesisPosition::latest())
                .await
                .expect("granted");
            shard.out.store(false, Ordering::Relaxed);
            shard.starts.lock().expect("the log").clear();

            let seen = drained(&mut stream, Duration::from_secs(45), true).await;
            assert!(seen.is_empty(), "{form:?}: {seen:?}");
            let starts = shard.starts();
            assert_eq!(
                starts.first().map(String::as_str),
                Some("AFTER_SEQUENCE_NUMBER 4")
            );
        }
    }

    /// The tip seek wins over a position sought before it that nothing was settled from: the next
    /// reader goes on from the checkpoint.
    #[tokio::test(start_paused = true)]
    async fn a_seek_to_the_tip_wins_over_an_unsettled_stream_seek_before_it() {
        for form in [Form::Polling, Form::FanOut] {
            let store = run_before().await;
            let shard = Arc::new(Shard4::default());
            let mut subscriber = opened_as(form, &store, &shard).await;
            let seeker = subscriber.seeker();
            let mut stream = pin!(subscriber.stream());
            assert_eq!(
                drained(&mut stream, Duration::from_secs(2), false).await,
                ["4"]
            );
            seeker
                .seek(KinesisPosition::horizon())
                .await
                .expect("granted");
            assert_eq!(
                drained(&mut stream, Duration::from_secs(2), false).await,
                ["1", "2", "3", "4"]
            );

            shard.out.store(true, Ordering::Relaxed);
            taken(&store, "probe").await;
            let_go(&store, "probe").await;
            seeker
                .seek(KinesisPosition::latest())
                .await
                .expect("granted");
            shard.out.store(false, Ordering::Relaxed);

            let seen = drained(&mut stream, Duration::from_secs(45), true).await;
            assert_eq!(seen, ["4"], "{form:?}");
        }
    }

    /// With neither a checkpoint nor a first record in the row, a seek to the tip leaves the next
    /// reader the time of the seek: the tip has moved on by its start.
    #[tokio::test(start_paused = true)]
    async fn a_seek_to_the_tip_over_an_empty_row_skips_nothing() {
        for form in [Form::Polling, Form::FanOut] {
            let store = Arc::new(MemoryLeaseStore::default());
            let shard = Arc::new(Shard4::default());
            shard.quiet.store(true, Ordering::Relaxed);
            let mut subscriber = opened_as(form, &store, &shard).await;
            let seeker = subscriber.seeker();
            let mut stream = pin!(subscriber.stream());
            let early = drained(&mut stream, Duration::from_secs(2), true).await;
            assert!(early.is_empty(), "{form:?}: {early:?}");
            seeker
                .seek(KinesisPosition::horizon())
                .await
                .expect("granted");

            shard.out.store(true, Ordering::Relaxed);
            taken(&store, "probe").await;
            let_go(&store, "probe").await;
            seeker
                .seek(KinesisPosition::latest())
                .await
                .expect("granted");
            shard.starts.lock().expect("the log").clear();
            // Records arrive before the next reader starts.
            shard.quiet.store(false, Ordering::Relaxed);
            shard.out.store(false, Ordering::Relaxed);

            let seen = drained(&mut stream, Duration::from_secs(45), true).await;
            let starts = shard.starts();
            assert_eq!(
                starts.first().map(String::as_str),
                Some("AT_TIMESTAMP"),
                "{form:?}: {starts:?}"
            );
            assert_eq!(seen, ["1", "2", "3", "4"], "{form:?}");
        }
    }

    /// What this instance reads of `s` once `instance-b` took it, a seek to the horizon was
    /// made and `instance-b` let it go. The coordinator has seen the other holder by the seek if
    /// `seen_first`, and only after it otherwise. `instance-b` checkpoints `read_on` once it was
    /// seen.
    async fn taken_over_and_sought(
        form: Form,
        seen_first: bool,
        read_on: Option<&str>,
    ) -> Vec<String> {
        let store = run_before().await;
        let shard = Arc::new(Shard4::default());
        let mut subscriber = opened_as(form, &store, &shard).await;
        let seeker = subscriber.seeker();
        let mut stream = pin!(subscriber.stream());
        // Left unacknowledged: the row keeps the checkpoint of the run before.
        assert_eq!(
            drained(&mut stream, Duration::from_secs(2), false).await,
            ["4"]
        );

        shard.out.store(true, Ordering::Relaxed);
        taken(&store, "instance-b").await;
        shard.out.store(false, Ordering::Relaxed);
        if seen_first {
            sleep(Duration::from_secs(10)).await;
        }
        seeker
            .seek(KinesisPosition::horizon())
            .await
            .expect("granted");
        if !seen_first {
            sleep(Duration::from_secs(10)).await;
        }
        if let Some(sequence) = read_on {
            let key = LeaseKey::new("orders", "s");
            let written = store.checkpoint(&key, "instance-b", sequence).await;
            assert!(written.expect("the store answers"));
        }
        let_go(&store, "instance-b").await;

        drained(&mut stream, Duration::from_secs(45), true).await
    }

    /// A shard seen at another instance by the seek is that instance's: taken back later, it
    /// opens at its checkpoint.
    #[tokio::test(start_paused = true)]
    async fn a_seek_does_not_follow_a_shard_another_instance_takes() {
        for form in [Form::Polling, Form::FanOut] {
            let seen = taken_over_and_sought(form, true, None).await;
            assert_eq!(seen, ["4"], "{form:?}");
        }
    }

    /// A shard that was still this instance's at the seek gets the position, unless the instance
    /// that took it has read on.
    #[tokio::test(start_paused = true)]
    async fn a_seek_reaches_a_shard_another_instance_took_and_did_not_read() {
        for form in [Form::Polling, Form::FanOut] {
            let seen = taken_over_and_sought(form, false, None).await;
            assert_eq!(seen, ["1", "2", "3", "4"], "{form:?}");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_seek_gives_way_to_another_instance_that_read_on() {
        for form in [Form::Polling, Form::FanOut] {
            let seen = taken_over_and_sought(form, false, Some("4")).await;
            assert!(seen.is_empty(), "{form:?}: {seen:?}");
        }
    }

    /// What a reader had queued or handed out before it gave up is stale as soon as the seek made
    /// in the gap returns, not only once the next reader opens, and a seek to the tip is no
    /// exception.
    #[tokio::test(start_paused = true)]
    async fn a_seek_between_two_readers_voids_what_the_first_one_read() {
        for (form, to) in [
            (Form::Polling, KinesisPosition::horizon()),
            (Form::FanOut, KinesisPosition::horizon()),
            (Form::Polling, KinesisPosition::latest()),
            (Form::FanOut, KinesisPosition::latest()),
        ] {
            let store = Arc::new(MemoryLeaseStore::default());
            let shard = Arc::new(Shard4::default());
            let mut subscriber = opened_as(form, &store, &shard).await;
            let seeker = subscriber.seeker();
            let mut stream = pin!(subscriber.stream());
            let held = stream.next().await.expect("open").expect("a delivery");
            assert_eq!(held.payload(), b"1", "{form:?} {to:?}");
            // The reader queues the rest.
            sleep(Duration::from_secs(2)).await;

            shard.out.store(true, Ordering::Relaxed);
            taken(&store, "probe").await;
            let_go(&store, "probe").await;
            seeker.seek(to.clone()).await.expect("granted");
            held.ack().await.expect("a stale record settles");
            let row = store.read(&LeaseKey::new("orders", "s")).await;
            assert_eq!(row.expect("a row").checkpoint, None, "{form:?} {to:?}");
            shard.out.store(false, Ordering::Relaxed);

            // After a seek to the tip the next reader goes on from the first record read.
            let seen = drained(&mut stream, Duration::from_secs(45), true).await;
            assert_eq!(seen, ["1", "2", "3", "4"], "{form:?} {to:?}");
        }
    }

    /// The caller of a seek looks at its answer only after the reader stopped without giving one
    /// and the next reader has started. The seek still moves the shard, and it costs the next
    /// reader's records nothing.
    #[tokio::test(start_paused = true)]
    async fn a_seek_answered_after_the_next_reader_started_moves_that_reader() {
        for form in [Form::Polling, Form::FanOut] {
            for to in [KinesisPosition::horizon(), KinesisPosition::latest()] {
                let store = Arc::new(Refusing {
                    refused: AtomicBool::new(false),
                    ..Refusing::over(run_before().await)
                });
                let shard = Arc::new(Shard4::default());
                let mut subscriber = opened_as(form, &store, &shard).await;
                let seeker = subscriber.seeker();
                let last = KinesisPosition::sequence("s", "4");
                seeker.seek(last).await.expect("granted");
                // The reader has read the last record and waits for the store.
                sleep(Duration::from_millis(500)).await;
                let mut pending = pin!(seeker.seek(to.clone()));
                assert!(poll!(&mut pending).is_pending(), "{form:?} {to:?}");
                // The reader stops, and the next one queues the last record.
                sleep(Duration::from_secs(20)).await;

                pending.await.expect("granted");

                let mut stream = pin!(subscriber.stream());
                let seen = drained(&mut stream, Duration::from_secs(45), true).await;
                let expected: &[&str] = match to {
                    KinesisPosition::Horizon => &["1", "2", "3", "4"],
                    // Not skipped: the tip has moved on since the seek.
                    _ => &["4"],
                };
                assert_eq!(seen, expected, "{form:?} {to:?}");
            }
        }
    }
}
