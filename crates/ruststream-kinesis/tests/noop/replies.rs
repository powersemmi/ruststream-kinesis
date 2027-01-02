//! Replies, publish layers and headers. A reply is written in the envelope of the stream it goes to;
//! a header on a reply that leaves in `NoOp` is refused at the send, as on any publish.

use ruststream::{Outgoing, Serialized};

use super::*;

#[derive(Outgoing, Serialized)]
struct Raw(Vec<u8>);

macro_rules! reply_cases {
    ($module:ident, $broker:ty, $make:expr, $input:literal, $output:literal,
     [$($answer:tt)+], [$($serialized:tt)+]) => {
        mod $module {
            use super::*;

            #[subscriber($($answer)+, reply($output))]
            async fn encoded(order: &Order) -> Order {
                Order { id: order.id }
            }

            #[subscriber($($serialized)+, reply($output))]
            async fn serialized(order: &Order) -> Raw {
                Raw(format!("{{\"id\":{}}}", order.id).into_bytes())
            }

            #[subscriber(KinesisStream::new($output))]
            async fn reader(order: &Order) -> HandlerOutcome {
                let _ = order;
                HandlerOutcome::ack()
            }

            async fn send<S>(tb: &TestApp<S>) -> Result<(), Failure>
            where
                S: Send + Sync + 'static,
            {
                tb.broker::<$broker>()
                    .message(&Order { id: 1 })
                    .to($input)
                    .publish()
                    .await?;
                tb.settle().await?;
                Ok(())
            }

            macro_rules! reply_arrives {
                ($test:ident, $handler:ident) => {
                    #[tokio::test(start_paused = true)]
                    async fn $test() -> Result<(), Failure> {
                        // The reader is included after the handler that answers into its stream.
                        let app = app!($make, |b| b.include($handler).include(reader.envelope(NoOp)));
                        let tb = TestApp::start(app).await?;
                        send(&tb).await?;
                        tb.broker::<$broker>()
                            .subscriber($output)
                            .assert_called_once()
                            .with(&Order { id: 1 });
                        tb.shutdown().await?;
                        Ok(())
                    }
                };
            }

            macro_rules! reply_refused {
                ($test:ident, $handler:ident) => {
                    #[tokio::test(start_paused = true)]
                    async fn $test() -> Result<(), Failure> {
                        let app = layered!($make, |b| b.include($handler).include(reader.envelope(NoOp)));
                        let tb = TestApp::start(app).await?;
                        send(&tb).await?;
                        tb.broker::<$broker>()
                            .subscriber($output)
                            .assert_not_called();
                        tb.shutdown().await?;
                        Ok(())
                    }
                };
            }

            reply_arrives!(an_encoded_reply_arrives, encoded);
            reply_arrives!(a_serialized_reply_arrives, serialized);
            reply_refused!(an_encoded_reply_under_a_header_layer_is_refused, encoded);

            // In core 0.8.x ready bytes do not run through the publish layers, so the layer's
            // header never reaches this reply and `NoOp` has nothing to refuse.
            #[tokio::test(start_paused = true)]
            async fn a_serialized_reply_under_a_header_layer_arrives() -> Result<(), Failure> {
                let app = layered!($make, |b| b.include(serialized).include(reader.envelope(NoOp)));
                let tb = TestApp::start(app).await?;
                send(&tb).await?;
                tb.broker::<$broker>()
                    .subscriber($output)
                    .assert_called_once()
                    .with(&Order { id: 1 });
                tb.shutdown().await?;
                Ok(())
            }
        }
    };
}

reply_cases!(
    noop_broker,
    KinesisBroker<NoOp>,
    noop(),
    "reply.noop.in",
    "reply.noop.out",
    [KinesisStream::new("reply.noop.in")],
    [KinesisStream::new("reply.noop.in")]
);
reply_cases!(
    noop_reader_alone,
    KinesisBroker,
    KinesisBroker::new(),
    "reply.rsk.in",
    "reply.rsk.out",
    [KinesisStream::new("reply.rsk.in")],
    [KinesisStream::new("reply.rsk.in")]
);
