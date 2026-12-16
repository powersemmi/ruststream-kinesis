//! The service of `examples/kinesis_subscriptions_fan_out.rs` written without the macros: a
//! `KinesisFanOut` in `subscriber(..)` names the stream and the consumer.
//!
//! ```text
//! cargo test --example manual_kinesis_subscriptions_fan_out --features testing
//! ```

use std::error::Error;
use std::future::{Future, ready};

use ruststream::{FixedName, MessageHeaders, NoHeaders, OutgoingDestination};
use ruststream_kinesis::prelude::*;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

#[derive(Debug, PartialEq, Deserialize, Serialize, JsonSchema)]
struct Order {
    id: u64,
}

// `#[outgoing(name = "orders")]` by hand: the type fixes its destination.
impl OutgoingDestination for Order {
    type Form = FixedName;

    const DESTINATION: &'static str = "orders";
}

impl MessageHeaders for Order {
    type Contract = NoHeaders;
}

// --8<-- [start:descriptor]
/// Bills each order as the `billing` consumer, with a read budget of its own on every shard.
struct Bill;

impl Handle<Order> for Bill {
    fn handle(
        &self,
        order: &Order,
        _outs: &(),
        _ctx: &mut Context<'_>,
    ) -> impl Future<Output = Result<(), HandlerOutcome>> {
        tracing::info!(order.id, "order billed");
        ready(Ok(()))
    }
}

/// Audits every order the stream retains as the `audit` consumer. Another system writes the
/// records without an envelope, and this broker reads them so.
struct Audit;

impl Handle<Order> for Audit {
    fn handle(
        &self,
        order: &Order,
        _outs: &(),
        _ctx: &mut Context<'_>,
    ) -> impl Future<Output = Result<(), HandlerOutcome>> {
        tracing::info!(order.id, "order audited");
        ready(Ok(()))
    }
}

/// Two consumers of one stream in one service: each reads through a broker of its own.
fn service(billing: KinesisBroker, audit: KinesisBroker<NoOp>) -> RustStream {
    RustStream::new(AppInfo::new("orders", "0.1.0"))
        .with_broker(billing, |b| {
            let orders = KinesisFanOut::new("orders", ConsumerName::new("billing"));
            b.include(subscriber(orders, Bill).build())
        })
        .with_broker(audit, |b| {
            let orders = KinesisFanOut::new("orders", ConsumerName::new("audit"));
            b.include(
                subscriber(orders, Audit)
                    .build()
                    .start_at(KinesisPosition::horizon()),
            )
        })
}
// --8<-- [end:descriptor]

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let local = || {
        KinesisBroker::new()
            .endpoint("http://localhost:4566")
            .test_credentials()
            .region("us-east-1")
    };
    let app = service(local(), local().envelope(NoOp));
    app.run().await?;
    Ok(())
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
