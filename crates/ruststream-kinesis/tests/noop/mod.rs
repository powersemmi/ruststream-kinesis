//! An envelope without headers: what a retry, a cap, a dead letter, a publish layer and a reply do
//! through it, and how the default publisher writes a stream that a subscription reads in an
//! envelope of its own.

#![cfg(feature = "testing")]

use std::error::Error;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use ruststream::runtime::{Outgoing as OutMessage, PublishLayer, PublishNext, PublishPipeline};
use ruststream::testing::{TestApp, TestError};
use ruststream_kinesis::prelude::*;
use ruststream_kinesis::{ConsumerName, KinesisBroker, KinesisPublish};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

/// Mounts a handler as declared, or in `NoOp` by its mount site.
macro_rules! mount {
    ($b:ident, $handler:ident, []) => {
        $b.include($handler)
    };
    ($b:ident, $handler:ident, [noop]) => {
        $b.include($handler.envelope(NoOp))
    };
}

const DELAY: Duration = Duration::from_millis(100);
const SLACK: Duration = Duration::from_millis(300);

type Failure = Box<dyn Error + Send + Sync>;

#[derive(Debug, Deserialize, JsonSchema, Outgoing, PartialEq, Serialize)]
struct Order {
    id: u64,
}

/// How many deliveries the handler under test has seen.
#[derive(Clone, Default)]
struct Calls(Arc<AtomicUsize>);

impl Calls {
    fn next(&self) -> usize {
        self.0.fetch_add(1, Ordering::SeqCst)
    }
}

/// The production broker reading in `NoOp`.
fn noop() -> KinesisBroker<NoOp> {
    KinesisBroker::new().envelope(NoOp)
}

macro_rules! app {
    ($broker:expr, |$b:ident| $mount:expr) => {
        RustStream::new(AppInfo::new("noop", "0.1.0"))
            .on_startup(|()| async { Ok::<_, std::convert::Infallible>(Calls::default()) })
            .with_broker($broker, |$b| $mount)
    };
}

/// The same with [`Stamp`] on the app.
macro_rules! layered {
    ($broker:expr, |$b:ident| $mount:expr) => {
        RustStream::new(AppInfo::new("noop", "0.1.0"))
            .publish_layer(Stamp)
            .on_startup(|()| async { Ok::<_, std::convert::Infallible>(Calls::default()) })
            .with_broker($broker, |$b| $mount)
    };
}

/// Writes a header on every publish of the app.
#[derive(Debug, Clone, Copy)]
struct Stamp;

impl PublishLayer for Stamp {
    async fn on_publish<'a, N: PublishPipeline, P: Publisher>(
        &'a self,
        out: &'a mut OutMessage<'_>,
        next: PublishNext<'a, N, P>,
    ) -> Result<(), Failure> {
        if out.headers().get("stamp").is_none() {
            out.headers_mut().insert("stamp", "1");
        }
        next.run(out).await
    }
}

/// The text the start is refused with.
fn refusal<S>(started: Result<TestApp<S>, TestError>) -> String {
    match started {
        Ok(_) => panic!("the service started"),
        Err(err) => err.to_string(),
    }
}

/// The refusal of a cap on a subscription that reads the payload alone: the core's own words, with
/// the reason and the way out, and no publisher offered.
fn assert_payload_alone(text: &str) {
    for words in [
        "nothing counts the attempts",
        "reads the payload alone",
        "read it in a format with headers",
        "no publisher named with `.out_retry(..)` helps here",
    ] {
        assert!(text.contains(words), "no {words:?} in: {text}");
    }
}

mod live;
mod orders;
mod replies;
mod retries;
mod single;
