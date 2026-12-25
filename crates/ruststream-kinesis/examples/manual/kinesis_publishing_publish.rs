//! The service of `examples/kinesis_publishing_publish.rs` written without the macros: the reply
//! goes out through the broker's default policy, and the slot names the policy.
//!
//! ```text
//! cargo test --example manual_kinesis_publishing_publish --features testing
//! ```

use std::process::ExitCode;

use ruststream::runtime::cli::run_main;
use ruststream_kinesis::prelude::*;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

#[derive(Debug, PartialEq, Deserialize, Serialize, Outgoing, JsonSchema)]
#[outgoing(name = "orders")]
struct Order {
    id: u64,
    customer: String,
}

/// A confirmation always goes to the confirmations stream, so the type names it.
#[derive(Debug, PartialEq, Deserialize, Serialize, Outgoing, JsonSchema)]
#[outgoing(name = "confirmations")]
struct Confirmation {
    order: u64,
}

#[derive(OutSlot)]
#[publishes(Shipment)]
struct Shipments;

/// What the warehouse reads; the slot's publish names the stream.
#[derive(Debug, PartialEq, Deserialize, Serialize, Outgoing)]
#[outgoing(name = "shipments")]
struct Shipment {
    order: u64,
}

// --8<-- [start:publish]
/// Hands each order to the warehouse through a slot, under its customer's key, and confirms it with
/// the return value once the shipment is stored. A redelivery sends the shipment again, so the
/// warehouse tells shipments apart by their order.
struct Confirm;

impl<Entry> Handle<Order, Confirmation, Outs<(Entry,)>> for Confirm
where
    Entry: OutEntry<Shipments, Wire: Publisher<Options = KinesisPublishOptions>>,
{
    async fn handle(
        &self,
        order: &Order,
        outs: &Outs<(Entry,)>,
        _ctx: &mut Context<'_>,
    ) -> Result<Confirmation, HandlerOutcome> {
        let shipment = Shipment { order: order.id };
        let sent = outs
            .get(Shipments)
            .message(&shipment)
            .partition_key(order.customer.as_str())
            .publish()
            .await;
        if let Err(err) = sent {
            tracing::warn!(subscription = "orders", order.id, error = %err, "shipment not published");
            return Err(HandlerOutcome::retry());
        }
        Ok(Confirmation { order: order.id })
    }
}

fn app() -> impl App {
    RustStream::new(AppInfo::new("orders", "0.1.0")).with_broker(KinesisBroker::new(), |b| {
        // The reply names no policy and takes the broker's default; the slot names one. An order
        // is delivered four times at most, then leaves for a stream an operator reads.
        b.include(
            subscriber(KinesisStream::new("orders"), Confirm)
                .reply()
                .build(),
        )
        .out(Shipments, Publish::default())
        .max_attempts(nonzero!(4))
        .dead_letter("orders.unshipped")
    })
}
// --8<-- [end:publish]

fn main() -> ExitCode {
    run_main(app)
}

#[cfg(test)]
mod tests {
    use std::error::Error;

    use ruststream::testing::TestApp;
    use ruststream_kinesis::prelude::*;

    use super::{Confirmation, Order, Shipment, app};

    #[tokio::test]
    async fn an_order_is_confirmed_and_shipped() -> Result<(), Box<dyn Error>> {
        let tb = TestApp::start(app()).await?;
        tb.broker::<KinesisBroker>()
            .message(&Order {
                id: 7,
                customer: "customer-42".to_owned(),
            })
            .publish()
            .await?;

        tb.broker::<KinesisBroker>()
            .published::<Confirmation>("confirmations")
            .assert_called_once()
            .with(&Confirmation { order: 7 })
            .assert_options_default();
        tb.broker::<KinesisBroker>()
            .published::<Shipment>("shipments")
            .assert_called_once()
            .with(&Shipment { order: 7 });
        tb.shutdown().await?;
        Ok(())
    }

    #[tokio::test]
    async fn an_order_whose_shipment_is_refused_is_not_confirmed() -> Result<(), Box<dyn Error>> {
        let tb = TestApp::start(app()).await?;
        // A partition key is 1 to 256 characters, so the shipment of this customer is refused.
        tb.broker::<KinesisBroker>()
            .message(&Order {
                id: 7,
                customer: "c".repeat(300),
            })
            .publish()
            .await?;
        tb.broker::<KinesisBroker>()
            .subscriber("orders")
            .assert_called(4);
        tb.broker::<KinesisBroker>()
            .published::<Confirmation>("confirmations")
            .assert_not_called();
        tb.broker::<KinesisBroker>()
            .published::<Order>("orders.unshipped")
            .assert_called_once();
        tb.shutdown().await?;
        Ok(())
    }
}
