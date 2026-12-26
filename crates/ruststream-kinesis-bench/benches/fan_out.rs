// The harness macros generate the group module, its items and the paths between them, and a
// benchmark function takes its setup value by value because the harness owns the drop; the
// crate's lints are written for the library surface, not for generated benchmark scaffolding.
#![allow(
    missing_docs,
    unused_qualifications,
    unreachable_pub,
    clippy::must_use_candidate,
    clippy::needless_pass_by_value,
    clippy::significant_drop_tightening
)]
//! Consuming a small JSON body as an enhanced fan-out consumer: the shard reader takes the
//! records from the events of a `SubscribeToShard` stream, the dispatcher decodes each into a
//! struct, the handler reads a field, and the runtime acks it, which checkpoints the shard in the
//! default lease store. The `consume` benchmark is the same service reading with `GetRecords`.

mod common;

use std::hint::black_box;

use common::{Latch, MESSAGES, Order, Pending};
use gungraun::{library_benchmark, library_benchmark_group, main};
use ruststream_kinesis::prelude::*;

#[subscriber(
    KinesisFanOut::new(common::stream(), ConsumerName::new("bench")),
    start_at(KinesisPosition::horizon())
)]
async fn consume(order: &Order, ctx: &mut Context<'_, (), Latch>) -> HandlerOutcome {
    black_box((order.id, order.quantity));
    ctx.state().arrived();
    HandlerOutcome::ack()
}

fn app(messages: usize) -> Pending {
    common::pending(messages, &[], |b| b.include(consume))
}

// The longest run took 19,756 blocks: 7,141 per thousand deliveries over the base run, the rest
// the start of the service, the consumer's registration, the request that checks the start
// position and the first subscription. The limit this declares is 19,964, about one percent above
// it and below what one more allocation per message would reach.
#[library_benchmark(config = common::config_every(7_182, 1_000, 5_600))]
#[bench::first(app(1))]
#[bench::base(app(MESSAGES))]
#[bench::twice(app(2 * MESSAGES))]
fn service(app: Pending) {
    common::start_and_drain(app);
}

library_benchmark_group!(name = fan_out_group; benchmarks = service);
main!(library_benchmark_groups = fan_out_group);
