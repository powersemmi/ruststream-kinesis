//! The service of the Replay and seeking guide, written without the macros: each handler is a
//! type with an `impl Handle`, mounted with the `subscriber` constructor, and `main` is written by
//! hand.
//!
//! ```text
//! docker compose -f docker-compose.test.yml up -d --wait
//! cargo run --example manual_guide_replay --features testing,ruststream/logging -- run
//! ```

use std::collections::HashMap;
use std::convert::Infallible;
use std::future::{Future, ready};
use std::process::ExitCode;
use std::slice;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use ruststream::runtime::cli::run_main;
use ruststream_kinesis::prelude::*;
use schemars::JsonSchema;
use serde::Deserialize;

// --8<-- [start:projection]
/// One posting of the ledger. `revision` is the ledger's revision: a correction of past
/// postings is published as a new revision, and a read model meeting one rebuilds itself.
#[derive(Debug, PartialEq, Deserialize, JsonSchema)]
struct Posting {
    id: u64,
    account: String,
    amount_cents: i64,
    revision: u32,
}

/// A read model kept in memory: the balance of every account.
#[derive(Debug, Default)]
struct Projection {
    revision: u32,
    balances: HashMap<String, i64>,
}

impl Projection {
    /// The revision the model has to be rebuilt for, when one of `postings` is newer than it.
    fn newer_revision(&self, postings: &[Posting]) -> Option<u32> {
        postings
            .iter()
            .map(|posting| posting.revision)
            .filter(|revision| *revision > self.revision)
            .max()
    }

    fn apply(&mut self, postings: &[Posting]) {
        for posting in postings {
            *self.balances.entry(posting.account.clone()).or_default() += posting.amount_cents;
        }
    }

    /// Empties the model for `revision`, which the replay of the log then fills.
    fn reset(&mut self, revision: u32) {
        self.revision = revision;
        self.balances.clear();
    }
}

/// The service's state: one read model per subscription that builds one.
#[derive(Clone, Default)]
struct Projections {
    balances: Arc<Mutex<Projection>>,
    spend: Arc<Mutex<Projection>>,
}
// --8<-- [end:projection]

// --8<-- [start:balance]
/// Declaring `KinesisContext` is what puts the seek handle in the context.
struct ProjectBalance;

impl Handle<Posting, (), (), KinesisContext, Projections> for ProjectBalance {
    async fn handle(
        &self,
        posting: &Posting,
        _outs: &(),
        ctx: &mut Context<'_, KinesisContext, Projections>,
    ) -> Result<(), HandlerOutcome> {
        let newer = {
            let mut balances = ctx
                .state()
                .balances
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            let posted = slice::from_ref(posting);
            let newer = balances.newer_revision(posted);
            if newer.is_none() {
                balances.apply(posted);
            }
            newer
        };
        let Some(revision) = newer else {
            tracing::info!(posting.id, "balance updated");
            return Ok(());
        };
        tracing::info!(
            posting.id,
            revision,
            "new revision, rebuilding the balances"
        );
        if ctx
            .context(SeekHandle)
            .seek(KinesisPosition::horizon())
            .await
            .is_err()
        {
            return Err(HandlerOutcome::retry());
        }
        // Cleared only now: a seek that failed would leave a partial model that nothing rebuilds.
        ctx.state()
            .balances
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .reset(revision);
        Ok(())
    }
}
// --8<-- [end:balance]

// --8<-- [start:batch]
/// A batch body declares `KinesisBatchContext`, which carries the same seek handle.
struct ProjectSpend;

impl Handle<[Posting], (), (), KinesisBatchContext, Projections> for ProjectSpend {
    async fn handle(
        &self,
        postings: &[Posting],
        _outs: &(),
        ctx: &mut Context<'_, KinesisBatchContext, Projections>,
    ) -> Result<(), Vec<HandlerOutcome>> {
        let newer = {
            let mut spend = ctx
                .state()
                .spend
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            // The whole batch is looked at before any of it is applied.
            let newer = spend.newer_revision(postings);
            if newer.is_none() {
                spend.apply(postings);
            }
            newer
        };
        let Some(revision) = newer else {
            tracing::info!(postings = postings.len(), "card spend updated");
            return Ok(());
        };
        tracing::info!(revision, "new revision, rebuilding the card spend");
        if ctx
            .context(SeekHandle)
            .seek(KinesisPosition::horizon())
            .await
            .is_err()
        {
            return Err(postings.iter().map(|_| HandlerOutcome::retry()).collect());
        }
        ctx.state()
            .spend
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .reset(revision);
        Ok(())
    }
}
// --8<-- [end:batch]

// --8<-- [start:payouts]
/// A payout as the payments service publishes it.
#[derive(Debug, PartialEq, Deserialize, JsonSchema)]
struct Payout {
    id: u64,
    amount_cents: i64,
}

/// The body reads no context, but runs in an app whose state is `Projections`.
struct ReviewPayout;

impl Handle<Payout, (), (), (), Projections> for ReviewPayout {
    fn handle(
        &self,
        payout: &Payout,
        _outs: &(),
        _ctx: &mut Context<'_, (), Projections>,
    ) -> impl Future<Output = Result<(), HandlerOutcome>> {
        tracing::info!(payout.id, payout.amount_cents, "payout reviewed");
        ready(Ok(()))
    }
}
// --8<-- [end:payouts]

// --8<-- [start:service]
/// Milliseconds since the epoch, the unit of a Kinesis arrival timestamp.
fn epoch_millis(at: SystemTime) -> u64 {
    at.duration_since(UNIX_EPOCH).map_or(0, |since| {
        u64::try_from(since.as_millis()).unwrap_or(u64::MAX)
    })
}

fn service(broker: KinesisBroker, review_from: SystemTime) -> impl App<State = Projections> {
    RustStream::new(AppInfo::new("ledger", "0.1.0"))
        .on_startup(async move |()| Ok::<_, Infallible>(Projections::default()))
        .with_broker(broker, |b| {
            b.include(
                subscriber(
                    KinesisStream::new("ledger").create_if_missing(1),
                    ProjectBalance,
                )
                .start_at(KinesisPosition::horizon())
                .build(),
            )
            .include(
                subscriber(
                    KinesisStream::new("card-postings").create_if_missing(1),
                    ProjectSpend,
                )
                .batch(nonzero!(500usize))
                .build(),
            )
            .include(
                subscriber(
                    KinesisStream::new("payouts").create_if_missing(1),
                    ReviewPayout,
                )
                .start_at(KinesisPosition::timestamp(epoch_millis(review_from)))
                .build(),
            )
        })
}

/// The review reads the payouts of the last day on every start, the stream's default retention.
const REVIEW_WINDOW: Duration = Duration::from_hours(24);

fn app() -> impl App<State = Projections> {
    let review_from = SystemTime::now() - REVIEW_WINDOW;
    service(
        KinesisBroker::new()
            .endpoint("http://localhost:4566")
            .region("us-east-1")
            .test_credentials(),
        review_from,
    )
}

fn main() -> ExitCode {
    run_main(app)
}
// --8<-- [end:service]

#[cfg(test)]
mod tests {
    use std::error::Error;
    use std::time::SystemTime;

    use ruststream::testing::TestApp;
    use ruststream_kinesis::prelude::*;
    use serde::{Deserialize, Serialize};

    use super::{Posting, Projection, Projections, app, service};

    fn posting(account: &str, amount_cents: i64, revision: u32) -> Posting {
        Posting {
            id: 1,
            account: account.to_owned(),
            amount_cents,
            revision,
        }
    }

    #[test]
    fn a_newer_revision_is_reported_and_changes_nothing() {
        let mut model = Projection::default();
        model.apply(&[posting("acc-1", 100, 0), posting("acc-1", 50, 0)]);

        let batch = [
            posting("acc-1", 1, 0),
            posting("acc-2", 1, 2),
            posting("acc-2", 1, 1),
        ];
        assert_eq!(model.newer_revision(&batch), Some(2));
        assert_eq!(model.newer_revision(&batch[..1]), None);
        assert_eq!(model.balances.get("acc-1"), Some(&150));
        assert_eq!(model.balances.get("acc-2"), None);
    }

    #[test]
    fn a_reset_empties_the_model_for_its_revision() {
        let mut model = Projection::default();
        model.apply(&[posting("acc-1", 100, 0)]);

        model.reset(2);

        assert!(model.balances.is_empty());
        assert_eq!(model.newer_revision(&[posting("acc-1", 1, 2)]), None);
    }

    /// A posting as the ledger publishes it.
    #[derive(Serialize, Outgoing)]
    struct Posted {
        id: u64,
        account: &'static str,
        amount_cents: i64,
        revision: u32,
    }

    fn posted(id: u64, revision: u32) -> Posted {
        Posted {
            id,
            account: "acc-1",
            amount_cents: 100,
            revision,
        }
    }

    /// A payout as the payments service publishes it.
    #[derive(Serialize, Outgoing)]
    #[outgoing(name = "payouts")]
    struct PaidOut {
        id: u64,
        amount_cents: i64,
    }

    /// The ids `stream`'s handler received, in order.
    fn ids(tb: &TestApp<Projections>, stream: &str) -> Vec<u64> {
        #[derive(Deserialize)]
        struct Id {
            id: u64,
        }
        tb.broker::<KinesisBroker>()
            .subscriber(stream)
            .received::<Id>()
            .into_iter()
            .map(|posting| posting.id)
            .collect()
    }

    #[tokio::test]
    async fn a_new_revision_rebuilds_the_balances_from_the_horizon() -> Result<(), Box<dyn Error>> {
        let tb = TestApp::start(app()).await?;

        for (id, revision) in [(1, 0), (2, 0), (3, 1)] {
            tb.broker::<KinesisBroker>()
                .message(&posted(id, revision))
                .to("ledger")
                .publish()
                .await?;
        }

        assert_eq!(ids(&tb, "ledger"), [1, 2, 3, 1, 2, 3]);
        tb.shutdown().await?;
        Ok(())
    }

    #[tokio::test]
    async fn a_batch_with_a_new_revision_rebuilds_the_spend() -> Result<(), Box<dyn Error>> {
        let tb = TestApp::start(app()).await?;

        for (id, revision) in [(1, 0), (2, 1)] {
            tb.broker::<KinesisBroker>()
                .message(&posted(id, revision))
                .to("card-postings")
                .publish()
                .await?;
        }

        assert_eq!(ids(&tb, "card-postings"), [1, 2, 1, 2]);
        tb.broker::<KinesisBroker>()
            .subscriber("card-postings")
            .assert_batch_sizes(&[1, 1, 2]);
        tb.shutdown().await?;
        Ok(())
    }

    #[tokio::test]
    async fn the_review_reads_the_payouts_published_after_its_moment() -> Result<(), Box<dyn Error>>
    {
        let tb = TestApp::start(service(KinesisBroker::new(), SystemTime::now())).await?;

        tb.broker::<KinesisBroker>()
            .message(&PaidOut {
                id: 1,
                amount_cents: 500,
            })
            .publish()
            .await?;

        assert_eq!(ids(&tb, "payouts"), [1]);
        tb.shutdown().await?;
        Ok(())
    }
}
