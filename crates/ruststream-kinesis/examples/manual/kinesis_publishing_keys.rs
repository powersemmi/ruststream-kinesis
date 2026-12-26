//! The service of `examples/kinesis_publishing_keys.rs` written without the macros: the body
//! names the partition key with the portable `partition-key` header.
//!
//! ```text
//! cargo test --example manual_kinesis_publishing_keys --features testing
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

// --8<-- [start:keys]
/// The header a shipment carries: `partition-key`, which becomes the record's partition key.
#[derive(Debug, PartialEq, Deserialize, Serialize)]
struct ShipmentKey {
    #[serde(rename = "partition-key")]
    customer: String,
}

/// Every shipment of one customer lands on one shard, so its consumer sees them in order.
#[derive(Debug, PartialEq, Deserialize, Serialize, Outgoing)]
#[outgoing(name = "shipments", headers = ShipmentKey)]
struct Shipment {
    order: u64,
}

#[derive(OutSlot)]
#[publishes(Shipment)]
struct Shipments;

/// The body names no broker: the plain bound moves between brokers untouched.
struct Ship;

impl<Entry> Handle<Order, (), Outs<(Entry,)>> for Ship
where
    Entry: OutEntry<Shipments, Wire: Publisher>,
{
    async fn handle(
        &self,
        order: &Order,
        outs: &Outs<(Entry,)>,
        _ctx: &mut Context<'_>,
    ) -> Result<(), HandlerOutcome> {
        let key = ShipmentKey {
            customer: order.customer.clone(),
        };
        let shipment = Shipment { order: order.id };
        outs.get(Shipments)
            .message(&shipment)
            .with_headers(&key)
            .publish()
            .await
            .map_err(|_| HandlerOutcome::retry())
    }
}

fn app() -> impl App {
    RustStream::new(AppInfo::new("shipping", "0.1.0")).with_broker(KinesisBroker::new(), |b| {
        // Four deliveries per order, then the record leaves for a stream an operator reads.
        b.include(subscriber(KinesisStream::new("orders"), Ship).build())
            .out(Shipments, Publish::default())
            .max_attempts(nonzero!(4))
            .dead_letter("orders.unshipped")
    })
}
// --8<-- [end:keys]

fn main() -> ExitCode {
    run_main(app)
}

#[cfg(test)]
mod tests {
    use std::error::Error;

    use ruststream::testing::TestApp;
    use ruststream_kinesis::PARTITION_KEY_HEADER;
    use ruststream_kinesis::prelude::*;

    use super::{Order, Shipment, Shipments, app};

    #[tokio::test]
    async fn an_order_with_an_unusable_key_is_set_aside() -> Result<(), Box<dyn Error>> {
        let tb = TestApp::start(app()).await?;
        // A partition key is 1 to 256 characters, so the shipment of this customer is refused.
        tb.broker::<KinesisBroker>()
            .message(&Order {
                id: 7,
                customer: "a".repeat(300),
            })
            .publish()
            .await?;
        tb.broker::<KinesisBroker>()
            .subscriber("orders")
            .assert_called(4);
        tb.broker::<KinesisBroker>()
            .published::<Order>("orders.unshipped")
            .assert_called_once();
        tb.shutdown().await?;
        Ok(())
    }

    #[tokio::test]
    async fn a_shipment_is_keyed_by_its_customer() -> Result<(), Box<dyn Error>> {
        let tb = TestApp::start(app()).await?;
        tb.broker::<KinesisBroker>()
            .message(&Order {
                id: 7,
                customer: "customer-42".to_owned(),
            })
            .publish()
            .await?;

        tb.out::<Shipments>().assert_called_once();
        tb.broker::<KinesisBroker>()
            .published::<Shipment>("shipments")
            .assert_called_once()
            .with(&Shipment { order: 7 })
            .with_header(PARTITION_KEY_HEADER, "customer-42");
        tb.shutdown().await?;
        Ok(())
    }
}
