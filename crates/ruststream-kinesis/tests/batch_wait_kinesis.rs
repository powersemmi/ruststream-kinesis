//! How long a batch that is not full waits, over the in-process transport on a paused clock.

// The test app is a single-task harness, so its futures need not be Send.
#![allow(clippy::future_not_send)]

use std::error::Error;
use std::time::Duration;

use futures::future::try_join_all;
use ruststream::testing::TestApp;
use ruststream_kinesis::prelude::*;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use tokio::time::Instant;

#[derive(Debug, Deserialize, Serialize, JsonSchema, Outgoing)]
struct Reading {
    id: u64,
}

/// What a batch waits when its descriptor names no wait.
const DEFAULT_WAIT: Duration = Duration::from_millis(50);
const PATIENCE: Duration = Duration::from_secs(5);
const FAN_OUT_PATIENCE: Duration = Duration::from_secs(7);
const REPLAY_PATIENCE: Duration = Duration::from_secs(9);
/// The paused clock fires a timer on the millisecond after it is due.
const TIMER_STEP: Duration = Duration::from_millis(2);

#[subscriber(KinesisStream::new("unnamed"))]
async fn unnamed(_batch: &[Reading]) -> HandlerOutcome {
    HandlerOutcome::ack()
}

#[subscriber(KinesisStream::new("patient").batch_wait(PATIENCE))]
async fn patient(_batch: &[Reading]) -> HandlerOutcome {
    HandlerOutcome::ack()
}

#[subscriber(KinesisStream::new("impatient").batch_wait(Duration::ZERO))]
async fn impatient(_batch: &[Reading]) -> HandlerOutcome {
    HandlerOutcome::ack()
}

#[subscriber(KinesisFanOut::new("pushed", ConsumerName::new("dashboard"))
    .batch_wait(FAN_OUT_PATIENCE))]
async fn pushed(_batch: &[Reading]) -> HandlerOutcome {
    HandlerOutcome::ack()
}

#[subscriber(
    KinesisStream::new("replayed").batch_wait(REPLAY_PATIENCE),
    start_at(KinesisPosition::horizon())
)]
async fn replayed(_batch: &[Reading]) -> HandlerOutcome {
    HandlerOutcome::ack()
}

fn app() -> impl App {
    RustStream::new(AppInfo::new("readings", "0.1.0")).with_broker(KinesisBroker::new(), |b| {
        b.include(unnamed.batch(nonzero!(2)))
            .include(patient.batch(nonzero!(2)))
            .include(impatient.batch(nonzero!(2)))
            .include(pushed.batch(nonzero!(2)))
            .include(replayed.batch(nonzero!(2)))
    })
}

/// Publishes `count` records to `stream` and reports how long the clock ran until the
/// subscription had settled them, in one batch.
async fn batched_after(stream: &'static str, count: u64) -> Result<Duration, Box<dyn Error>> {
    let tb = TestApp::start(app()).await?;
    let readings: Vec<Reading> = (0..count).map(|id| Reading { id }).collect();
    let broker = tb.broker::<KinesisBroker>();
    let published = Instant::now();
    try_join_all(
        readings
            .iter()
            .map(|reading| broker.message(reading).to(stream).publish()),
    )
    .await?;
    let waited = published.elapsed();
    tb.broker::<KinesisBroker>()
        .subscriber(stream)
        .assert_called_once()
        .assert_batch_sizes(&[usize::try_from(count)?])
        .settled(HandlerOutcome::ack());
    tb.shutdown().await?;
    Ok(waited)
}

/// A batch of one, short of the two it may hold, goes out at `wait` and not before.
async fn assert_short_batch_waits(
    stream: &'static str,
    wait: Duration,
) -> Result<(), Box<dyn Error>> {
    let waited = batched_after(stream, 1).await?;
    assert!(
        waited >= wait && waited <= wait + TIMER_STEP,
        "{stream}: waited {waited:?}, expected {wait:?}"
    );
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn a_short_batch_waits_50ms_unless_the_descriptor_says_otherwise()
-> Result<(), Box<dyn Error>> {
    assert_short_batch_waits("unnamed", DEFAULT_WAIT).await
}

#[tokio::test(start_paused = true)]
async fn a_short_batch_waits_as_long_as_the_stream_descriptor_says() -> Result<(), Box<dyn Error>> {
    assert_short_batch_waits("patient", PATIENCE).await
}

#[tokio::test(start_paused = true)]
async fn a_short_batch_waits_as_long_as_the_fan_out_descriptor_says() -> Result<(), Box<dyn Error>>
{
    assert_short_batch_waits("pushed", FAN_OUT_PATIENCE).await
}

#[tokio::test(start_paused = true)]
async fn a_start_position_keeps_the_wait_of_its_descriptor() -> Result<(), Box<dyn Error>> {
    assert_short_batch_waits("replayed", REPLAY_PATIENCE).await
}

#[tokio::test(start_paused = true)]
async fn a_zero_wait_sends_what_has_arrived() -> Result<(), Box<dyn Error>> {
    assert_short_batch_waits("impatient", Duration::ZERO).await
}

#[tokio::test(start_paused = true)]
async fn a_full_batch_does_not_wait() -> Result<(), Box<dyn Error>> {
    let waited = batched_after("patient", 2).await?;
    assert!(waited <= TIMER_STEP, "waited {waited:?}");
    Ok(())
}
