//! Retry copies and dead letters: a copy is written the way its subscription reads it, so it is read
//! again; a dead letter leaves in the envelope of the stream it goes to.

use ruststream_kinesis::envelope::Rsk;

use super::*;

macro_rules! copies {
    ($module:ident, $broker:ty, $make:expr, $stream:literal, [$($source:tt)+], $env:tt) => {
        mod $module {
            use super::*;

            #[subscriber($($source)+)]
            async fn later(order: &Order, ctx: &mut Context<'_, (), Calls>) -> HandlerOutcome {
                let _ = order;
                if ctx.state().next() == 0 {
                    return HandlerOutcome::retry_after(DELAY);
                }
                HandlerOutcome::ack()
            }

            macro_rules! read_back {
                ($test:ident, $handler:ident) => {
                    #[tokio::test(start_paused = true)]
                    async fn $test() -> Result<(), Failure> {
                        let app = app!($make, |b| mount!(b, $handler, $env));
                        let tb = TestApp::start(app).await?;
                        tb.broker::<$broker>()
                            .message(&Order { id: 1 })
                            .to($stream)
                            .publish()
                            .await?;
                        tb.advance(DELAY + SLACK).await?;
                        tb.broker::<$broker>()
                            .subscriber($stream)
                            .assert_called(2)
                            .with(&Order { id: 1 });
                        tb.shutdown().await?;
                        Ok(())
                    }
                };
            }

            read_back!(a_delayed_copy_is_read_again, later);
        }
    };
}

copies!(
    noop_broker_stream,
    KinesisBroker<NoOp>,
    noop(),
    "copy.noop.stream",
    [KinesisStream::new("copy.noop.stream")],
    []
);
copies!(
    noop_broker_fan_out,
    KinesisBroker<NoOp>,
    noop(),
    "copy.noop.fan",
    [KinesisFanOut::new("copy.noop.fan", ConsumerName::new("c"))],
    []
);
copies!(
    noop_broker_name,
    KinesisBroker<NoOp>,
    noop(),
    "copy.noop.name",
    ["copy.noop.name"],
    []
);
copies!(
    noop_stream_alone,
    KinesisBroker,
    KinesisBroker::new(),
    "copy.rsk.stream",
    [KinesisStream::new("copy.rsk.stream")],
    [noop]
);
copies!(
    noop_fan_out_alone,
    KinesisBroker,
    KinesisBroker::new(),
    "copy.rsk.fan",
    [KinesisFanOut::new("copy.rsk.fan", ConsumerName::new("c"))],
    [noop]
);

#[subscriber(KinesisStream::new("dead.rsk"))]
async fn spent(order: &Order) -> HandlerOutcome {
    let _ = order;
    HandlerOutcome::retry()
}

/// A dead letter on a stream no subscription reads here is written in the broker's envelope, so it
/// keeps the headers the app puts on it.
#[tokio::test(start_paused = true)]
async fn a_dead_letter_nobody_reads_here_keeps_the_brokers_headers() -> Result<(), Failure> {
    let app = layered!(KinesisBroker::new(), |b| b
        .include(spent.envelope(NoOp))
        .dead_letter("dead.rsk.letters"));
    let tb = TestApp::start(app).await?;
    tb.broker::<KinesisBroker>()
        .message(&Order { id: 1 })
        .to("dead.rsk")
        .publish()
        .await?;
    tb.broker::<KinesisBroker>()
        .published::<Order>("dead.rsk.letters")
        .assert_called_once()
        .with(&Order { id: 1 })
        .with_header("stamp", "1");
    tb.shutdown().await?;
    Ok(())
}

#[subscriber(KinesisStream::new("dead.noop"))]
async fn spent_noop(order: &Order) -> HandlerOutcome {
    let _ = order;
    HandlerOutcome::retry()
}

/// A dead letter leaving a broker without headers arrives whole, a layer's header dropped.
#[tokio::test(start_paused = true)]
async fn a_dead_letter_of_a_noop_broker_arrives_whole() -> Result<(), Failure> {
    let app = layered!(noop(), |b| b
        .include(spent_noop)
        .dead_letter("dead.noop.letters"));
    let tb = TestApp::start(app).await?;
    tb.broker::<KinesisBroker<NoOp>>()
        .message(&Order { id: 1 })
        .to("dead.noop")
        .publish()
        .await?;
    tb.broker::<KinesisBroker<NoOp>>()
        .published::<Order>("dead.noop.letters")
        .assert_called_once()
        .with(&Order { id: 1 });
    tb.shutdown().await?;
    Ok(())
}

#[subscriber(KinesisStream::new("headers.back"))]
async fn counted(order: &Order) -> HandlerOutcome {
    let _ = order;
    HandlerOutcome::retry()
}

/// The mirror case: the broker is in `NoOp` and the subscription reads headers, so its copies carry
/// the count and the cap applies.
#[tokio::test(start_paused = true)]
async fn a_cap_over_headers_counts_on_a_noop_broker() -> Result<(), Failure> {
    let app = app!(noop(), |b| b
        .include(counted.envelope(Rsk))
        .max_attempts(nonzero!(3u32)));
    let tb = TestApp::start(app).await?;
    tb.broker::<KinesisBroker<NoOp>>()
        .message(&Order { id: 1 })
        .to("headers.back")
        .publish()
        .await?;
    tb.advance(SLACK).await?;
    tb.broker::<KinesisBroker<NoOp>>()
        .subscriber("headers.back")
        .assert_called(3);
    tb.shutdown().await?;
    Ok(())
}
