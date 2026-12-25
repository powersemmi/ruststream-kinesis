//! The service of `examples/kinesis_testing.rs` written without the macros, under the same
//! tests: `TestApp::start` takes the manual app as it takes the macro one.
//!
//! ```text
//! cargo test --example manual_kinesis_testing --features testing
//! ```

use std::process::ExitCode;

use ruststream::runtime::cli::run_main;
use ruststream_kinesis::prelude::*;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

#[derive(Debug, PartialEq, Deserialize, Serialize, Outgoing, JsonSchema)]
#[outgoing(name = "payments")]
struct Payment {
    account: String,
    amount: u64,
}

/// What the ledger stream holds: one entry per accepted payment.
#[derive(Debug, PartialEq, Deserialize, Serialize, Outgoing)]
#[outgoing(name = "ledger")]
struct Entry {
    amount: u64,
}

#[derive(OutSlot)]
#[publishes(Entry)]
struct Ledger;

/// Books a payment on the ledger under its account, so one account's entries stay in order.
struct Accept;

impl<Slot> Handle<Payment, (), Outs<(Slot,)>> for Accept
where
    Slot: OutEntry<Ledger, Wire: Publisher<Options = KinesisPublishOptions>>,
{
    async fn handle(
        &self,
        payment: &Payment,
        outs: &Outs<(Slot,)>,
        _ctx: &mut Context<'_>,
    ) -> Result<(), HandlerOutcome> {
        let sent = outs
            .get(Ledger)
            .message(&Entry {
                amount: payment.amount,
            })
            .partition_key(payment.account.as_str())
            .publish()
            .await;
        if let Err(err) = sent {
            tracing::warn!(subscription = "payments", error = %err, "entry not booked");
            return Err(HandlerOutcome::retry());
        }
        Ok(())
    }
}

fn app() -> impl App {
    RustStream::new(AppInfo::new("payments", "0.1.0")).with_broker(KinesisBroker::new(), |b| {
        // Four deliveries per payment, then the record leaves for a stream an operator reads.
        b.include(subscriber(KinesisStream::new("payments"), Accept).build())
            .out(Ledger, Publish::default())
            .max_attempts(nonzero!(4))
            .dead_letter("payments.refused")
    })
}

fn main() -> ExitCode {
    run_main(app)
}

#[cfg(test)]
mod tests {
    use std::error::Error;

    use ruststream::testing::TestApp;
    use ruststream_kinesis::PARTITION_KEY_HEADER;
    use ruststream_kinesis::prelude::*;

    use super::{Entry, Payment, app};

    fn payment(account: &str) -> Payment {
        Payment {
            account: account.to_owned(),
            amount: 100,
        }
    }

    // --8<-- [start:testapp]
    #[tokio::test]
    async fn a_payment_is_booked() -> Result<(), Box<dyn Error>> {
        let tb = TestApp::start(app()).await?;
        tb.broker::<KinesisBroker>()
            .message(&payment("acc-1"))
            .publish()
            .await?;

        tb.broker::<KinesisBroker>()
            .subscriber("payments")
            .assert_called_once()
            .with(&payment("acc-1"))
            .settled(HandlerOutcome::ack());
        tb.broker::<KinesisBroker>()
            .published::<Entry>("ledger")
            .assert_called_once()
            .with(&Entry { amount: 100 })
            .with_header(PARTITION_KEY_HEADER, "acc-1");
        Ok(())
    }
    // --8<-- [end:testapp]

    // --8<-- [start:refusals]
    #[tokio::test]
    async fn an_entry_the_service_refuses_ends_in_refused() -> Result<(), Box<dyn Error>> {
        let tb = TestApp::start(app()).await?;
        // A partition key is 1 to 256 characters, so the entry for this account is refused.
        let unbookable = payment(&"a".repeat(300));
        tb.broker::<KinesisBroker>()
            .message(&unbookable)
            .publish()
            .await?;
        tb.broker::<KinesisBroker>()
            .subscriber("payments")
            .assert_called(4);
        tb.broker::<KinesisBroker>()
            .published::<Entry>("ledger")
            .assert_not_called();
        tb.broker::<KinesisBroker>()
            .published::<Payment>("payments.refused")
            .assert_called_once();
        Ok(())
    }
    // --8<-- [end:refusals]
}
