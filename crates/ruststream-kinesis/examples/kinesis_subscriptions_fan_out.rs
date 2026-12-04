//! An enhanced fan-out subscription described by `KinesisFanOut`: the stream, the consumer the
//! service reads it as, and the layout of its records. Each scenario is a test, and `cargo run`
//! starts the service against a local stack.
//!
//! ```text
//! cargo test --example kinesis_subscriptions_fan_out --features testing
//! ```

use ruststream_kinesis::prelude::*;
use serde::{Deserialize, Serialize};

#[derive(Debug, PartialEq, Deserialize, Serialize, Outgoing)]
#[outgoing(name = "orders")]
struct Order {
    id: u64,
}

// --8<-- [start:descriptor]
/// Bills each order as the `billing` consumer, with a read budget of its own on every shard.
#[subscriber(KinesisFanOut::new("orders", ConsumerName::new("billing")))]
async fn bill(order: &Order) -> HandlerOutcome {
    tracing::info!(order.id, "order billed");
    HandlerOutcome::ack()
}

/// Audits every order the stream retains as the `audit` consumer. Another system writes the
/// records without an envelope, and this broker reads them so.
#[subscriber(
    KinesisFanOut::new("orders", ConsumerName::new("audit")),
    start_at(KinesisPosition::horizon())
)]
async fn audit_order(order: &Order) -> HandlerOutcome {
    tracing::info!(order.id, "order audited");
    HandlerOutcome::ack()
}

/// Two consumers of one stream in one service: each reads through a broker of its own.
fn service(billing: KinesisBroker, audit: KinesisBroker<NoOp>) -> RustStream {
    RustStream::new(AppInfo::new("orders", "0.1.0"))
        .with_broker(billing, |b| b.include(bill))
        .with_broker(audit, |b| b.include(audit_order))
}
// --8<-- [end:descriptor]

#[ruststream::app]
fn app() -> impl App {
    let local = || {
        KinesisBroker::new()
            .endpoint("http://localhost:4566")
            .test_credentials()
            .region("us-east-1")
    };
    service(local(), local().envelope(NoOp))
}

#[cfg(test)]
mod tests {
    use std::error::Error;

    use ruststream::testing::TestApp;

    use super::*;

    #[tokio::test]
    async fn the_consumer_reads_the_stream_it_names() -> Result<(), Box<dyn Error>> {
        let tb = TestApp::start(service(
            KinesisBroker::new(),
            KinesisBroker::new().envelope(NoOp),
        ))
        .await?;

        tb.broker::<KinesisBroker>()
            .message(&Order { id: 3 })
            .publish()
            .await?;

        tb.broker::<KinesisBroker>()
            .subscriber("orders")
            .assert_called_once()
            .with(&Order { id: 3 })
            .settled(HandlerOutcome::ack());
        tb.shutdown().await?;
        Ok(())
    }

    #[tokio::test]
    async fn a_second_consumer_reads_raw_records() -> Result<(), Box<dyn Error>> {
        let tb = TestApp::start(service(
            KinesisBroker::new(),
            KinesisBroker::new().envelope(NoOp),
        ))
        .await?;

        tb.broker::<KinesisBroker<NoOp>>()
            .message(&Order { id: 4 })
            .publish()
            .await?;

        tb.broker::<KinesisBroker<NoOp>>()
            .subscriber("orders")
            .assert_called_once()
            .with(&Order { id: 4 })
            .settled(HandlerOutcome::ack());
        tb.shutdown().await?;
        Ok(())
    }
}
