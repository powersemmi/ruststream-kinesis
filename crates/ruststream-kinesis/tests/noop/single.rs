//! One attempt needs no count: `max_attempts(1)`, a lone `dead_letter(..)` and both start and act
//! on a subscription that reads the payload alone. A cap over one does not, whatever publisher the
//! retry copies are named.

use ruststream_kinesis::envelope::Rsk;

use super::*;

macro_rules! case {
    ($test:ident, $make:expr, $handler:ident, $env:tt, [$($steps:tt)*], $then:expr) => {
        #[tokio::test(start_paused = true)]
        async fn $test() -> Result<(), Failure> {
            let app = app!($make, |b| mount!(b, $handler, $env) $($steps)*);
            let tb = TestApp::start(app).await?;
            once(&tb).await?;
            ($then)(&tb);
            tb.shutdown().await?;
            Ok(())
        }
    };
}

macro_rules! one_attempt {
    ($module:ident, $broker:ty, $make:expr, $stream:literal, $dead:literal, [$($source:tt)+], $env:tt) => {
        mod $module {
            use super::*;

            #[subscriber($($source)+)]
            async fn again(order: &Order) -> HandlerOutcome {
                let _ = order;
                HandlerOutcome::retry()
            }

            #[subscriber($($source)+)]
            async fn later(order: &Order) -> HandlerOutcome {
                let _ = order;
                HandlerOutcome::retry_after(DELAY)
            }

            /// Publishes one order, waits out any copy, and finds it handed over once.
            async fn once<S>(tb: &TestApp<S>) -> Result<(), Failure>
            where
                S: Send + Sync + 'static,
            {
                tb.broker::<$broker>()
                    .message(&Order { id: 1 })
                    .to($stream)
                    .publish()
                    .await?;
                tb.advance(DELAY + SLACK).await?;
                tb.broker::<$broker>()
                    .subscriber($stream)
                    .assert_called_once();
                Ok(())
            }

            fn arrived<S>(tb: &TestApp<S>)
            where
                S: Send + Sync + 'static,
            {
                tb.broker::<$broker>()
                    .published::<Order>($dead)
                    .assert_called_once()
                    .with(&Order { id: 1 });
            }

            case!(one_attempt_drops, $make, again, $env,
                [.max_attempts(nonzero!(1u32))], |_: &TestApp<_>| {});
            case!(one_attempt_drops_later, $make, later, $env,
                [.max_attempts(nonzero!(1u32))], |_: &TestApp<_>| {});
            case!(a_lone_dead_letter_arrives, $make, again, $env, [.dead_letter($dead)], arrived);
            case!(a_lone_dead_letter_arrives_later, $make, later, $env,
                [.dead_letter($dead)], arrived);
            case!(one_attempt_with_a_dead_letter_arrives, $make, again, $env,
                [.max_attempts(nonzero!(1u32)).dead_letter($dead)], arrived);
            case!(one_attempt_with_a_dead_letter_arrives_later, $make, later, $env,
                [.max_attempts(nonzero!(1u32)).dead_letter($dead)], arrived);

            #[tokio::test(start_paused = true)]
            async fn three_attempts_are_refused() {
                let app = app!($make, |b| mount!(b, again, $env).max_attempts(nonzero!(3u32)));
                assert_payload_alone(&refusal(TestApp::start(app).await));
            }

            #[tokio::test(start_paused = true)]
            async fn three_attempts_with_headers_on_the_copy_are_refused() {
                let app = app!($make, |b| mount!(b, again, $env)
                    .max_attempts(nonzero!(3u32))
                    .out_retry(KinesisPublish::default().envelope(Rsk)));
                assert_payload_alone(&refusal(TestApp::start(app).await));
            }
        }
    };
}

one_attempt!(
    noop_broker_stream,
    KinesisBroker<NoOp>,
    noop(),
    "one.noop.stream",
    "one.noop.stream.dead",
    [KinesisStream::new("one.noop.stream")],
    []
);
one_attempt!(
    noop_broker_fan_out,
    KinesisBroker<NoOp>,
    noop(),
    "one.noop.fan",
    "one.noop.fan.dead",
    [KinesisFanOut::new("one.noop.fan", ConsumerName::new("c"))],
    []
);
one_attempt!(
    noop_broker_name,
    KinesisBroker<NoOp>,
    noop(),
    "one.noop.name",
    "one.noop.name.dead",
    ["one.noop.name"],
    []
);
one_attempt!(
    noop_stream_alone,
    KinesisBroker,
    KinesisBroker::new(),
    "one.rsk.stream",
    "one.rsk.stream.dead",
    [KinesisStream::new("one.rsk.stream")],
    [noop]
);
one_attempt!(
    noop_fan_out_alone,
    KinesisBroker,
    KinesisBroker::new(),
    "one.rsk.fan",
    "one.rsk.fan.dead",
    [KinesisFanOut::new("one.rsk.fan", ConsumerName::new("c"))],
    [noop]
);
