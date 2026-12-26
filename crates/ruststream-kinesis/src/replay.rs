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
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::time::Duration;

    use aws_config::{BehaviorVersion, Region, SdkConfig};
    use aws_sdk_kinesis::config::{Credentials, SharedCredentialsProvider};
    use aws_smithy_http_client::test_util::infallible_client_fn;
    use aws_smithy_types::base64;
    use aws_smithy_types::body::SdkBody;
    use futures::StreamExt;
    use futures::future::BoxFuture;
    use ruststream::{IncomingMessage, Seekable, Seeker, Settle, Subscriber};
    use serde_json::{Value, json};
    use tokio::runtime::Handle;
    use tokio::time::{sleep, timeout};

    use crate::broker::Core;
    use crate::claim::ReadStreams;
    use crate::clients::{Overrides, RuntimeClients};
    use crate::envelope::NoOp;
    use crate::lease::{LeaseError, LeaseKey, LeaseState, LeaseStore, MemoryLeaseStore, SHARD_END};
    use crate::message::KinesisPosition;
    use crate::stream::KinesisStream;
    use crate::subscriber::KinesisSubscriber;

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

    /// The service's answers to a polling reader over `shards`. An iterator names its shard.
    /// `trimmed` is the shard retention has removed from the stream, which a listing leaves out.
    fn answer(
        shards: &[Recorded],
        trimmed: Option<&str>,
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
                .map(listed)
                .collect();
            json!({ "Shards": listed })
        } else if target.ends_with("GetShardIterator") {
            json!({ "ShardIterator": body["ShardId"] })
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
            if shard.closed {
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

    fn listed(shard: &Recorded) -> Value {
        let mut listed = json!({
            "ShardId": shard.id,
            "HashKeyRange": { "StartingHashKey": "0", "EndingHashKey": "9" },
            "SequenceNumberRange": { "StartingSequenceNumber": "1" },
        });
        if shard.closed {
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
        replayed_trimming(shards, None, Duration::ZERO, store).await
    }

    /// As [`replayed`], over a stream whose retention removes `trimmed` after the first listing,
    /// with a handler that takes `handling` over each record.
    async fn replayed_trimming(
        shards: &'static [Recorded],
        trimmed: Option<&'static str>,
        handling: Duration,
        store: Arc<dyn LeaseStore>,
    ) -> Vec<String> {
        let listings = AtomicUsize::new(0);
        let config = SdkConfig::builder()
            .behavior_version(BehaviorVersion::latest())
            .region(Region::new("us-east-1"))
            .credentials_provider(SharedCredentialsProvider::new(Credentials::new(
                "test", "test", None, None, "test",
            )))
            .http_client(infallible_client_fn(move |request| {
                let listing = request.headers()["x-amz-target"]
                    .to_str()
                    .is_ok_and(|target| target.ends_with("ListShards"));
                let first = listing && listings.fetch_add(1, Ordering::Relaxed) == 0;
                answer(shards, trimmed.filter(|_| !first), &request)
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
    }

    impl LeaseStore for FencedOnce {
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
        });

        let seen = replayed_trimming(TRIMMED, Some("p"), Duration::ZERO, fenced).await;

        assert_eq!(seen, ["c1"]);
    }

    #[tokio::test(start_paused = true)]
    async fn a_child_stops_waiting_for_a_trimmed_parent_left_unread_elsewhere() {
        let store = Arc::new(MemoryLeaseStore::default());
        left(&store, "p", None).await;

        let seen = replayed_trimming(TRIMMED, Some("p"), Duration::ZERO, store).await;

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

        let seen = replayed_trimming(BACKLOG, Some("p"), Duration::from_secs(1), store).await;

        assert_eq!(seen.len(), 101, "{seen:?}");
        assert_eq!(position(&seen, "c1"), 100, "{seen:?}");
    }
}
