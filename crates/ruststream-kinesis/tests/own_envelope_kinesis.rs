//! A subscription that reads an envelope of the service's own: everything the default publisher
//! writes into its stream is written in that envelope, with the subscription's value of it.

#![cfg(feature = "testing")]

use std::error::Error;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use ruststream::codec::{Codec, CodecError, JsonCodec};
use ruststream::runtime::PublishExt;
use ruststream::testing::{InProcess, TestApp};
use ruststream::{BytesMut, HeaderMap, Outgoing, PublishPolicy, Publisher, Serialized};
use ruststream_kinesis::envelope::{
    Body, Envelope, EnvelopeError, EnvelopeHeaders, FrameCodec, Framed, MalformedHeaders,
};
use ruststream_kinesis::prelude::*;
use ruststream_kinesis::{ConnectedKinesisBroker, ConsumerName, KinesisBroker, KinesisPublish};
use schemars::JsonSchema;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};

type Failure = Box<dyn Error + Send + Sync>;

const STEP: Duration = Duration::from_millis(400);

#[derive(Debug, Deserialize, JsonSchema, Outgoing, PartialEq, Serialize)]
struct Order {
    id: u64,
}

const ORDER: Order = Order { id: 7 };

#[derive(Outgoing, Serialized)]
struct Raw(Vec<u8>);

/// The records an envelope value was asked to read, as their bytes.
#[derive(Debug, Clone, Default)]
pub(crate) struct Journal(Arc<Mutex<Vec<Vec<u8>>>>);

impl Journal {
    pub(crate) fn records(&self) -> Vec<Vec<u8>> {
        self.0.lock().expect("the journal is not poisoned").clone()
    }

    /// Every record read through this value was written by a value of the same tenant.
    pub(crate) fn assert_all_of(&self, tenant: &str) {
        let records = self.records();
        assert!(!records.is_empty(), "no record was read");
        let head = format!("TEN:{tenant}|");
        for record in records {
            assert!(
                record.starts_with(head.as_bytes()),
                "not of {head}: {:?}",
                String::from_utf8_lossy(&record)
            );
        }
    }
}

/// An envelope of the service's own, with a value: `TEN:<tenant>|k=v;|<payload>`. It is strict:
/// the record of another tenant, or of another envelope, reads whole and does not decode.
#[derive(Debug, Clone)]
pub(crate) struct Tenant {
    name: &'static str,
    journal: Journal,
}

impl Tenant {
    pub(crate) fn new(name: &'static str) -> Self {
        Self {
            name,
            journal: Journal::default(),
        }
    }

    pub(crate) fn journal(&self) -> Journal {
        self.journal.clone()
    }

    /// The header block of a record of this tenant, and where its payload starts.
    fn split<'a>(&self, record: &'a [u8]) -> Option<(&'a [u8], usize)> {
        let head = format!("TEN:{}|", self.name);
        let rest = record.strip_prefix(head.as_bytes())?;
        let end = rest.iter().position(|byte| *byte == b'|')?;
        Some((&rest[..end], head.len() + end + 1))
    }
}

impl Envelope for Tenant {
    const NAME: &'static str = "tenant";

    fn seal(
        &self,
        headers: EnvelopeHeaders<'_>,
        payload: BytesMut,
    ) -> Result<Vec<u8>, EnvelopeError> {
        let mut record = format!("TEN:{}|", self.name).into_bytes();
        for (name, value) in headers.iter() {
            record.extend_from_slice(name.as_bytes());
            record.push(b'=');
            record.extend_from_slice(value);
            record.push(b';');
        }
        record.push(b'|');
        record.extend_from_slice(&payload);
        Ok(record)
    }

    fn body(&self, record: &[u8]) -> Body {
        self.journal
            .0
            .lock()
            .expect("the journal is not poisoned")
            .push(record.to_vec());
        match self.split(record) {
            Some((_, start)) => Body::Within(start..record.len()),
            None => Body::Whole,
        }
    }

    fn read_headers(
        &self,
        record: &[u8],
        _body: &Body,
        headers: &mut HeaderMap,
    ) -> Result<(), MalformedHeaders> {
        if let Some((block, _)) = self.split(record) {
            for pair in String::from_utf8_lossy(block).split_terminator(';') {
                let (name, value) = pair.split_once('=').ok_or(MalformedHeaders)?;
                headers.insert(name.to_owned(), value.to_owned());
            }
        }
        Ok(())
    }
}

ruststream::register_testable_broker!(KinesisBroker<Tenant>);

/// Writes the payload alone, as long as it has seals left.
#[derive(Debug, Clone)]
struct Quota {
    seals: Arc<AtomicUsize>,
    allowed: usize,
}

impl Quota {
    fn new(allowed: usize) -> Self {
        Self {
            seals: Arc::default(),
            allowed,
        }
    }
}

impl Envelope for Quota {
    const NAME: &'static str = "quota";
    const CARRIES_HEADERS: bool = false;

    fn seal(
        &self,
        _headers: EnvelopeHeaders<'_>,
        payload: BytesMut,
    ) -> Result<Vec<u8>, EnvelopeError> {
        if self.seals.fetch_add(1, Ordering::SeqCst) < self.allowed {
            return Ok(Vec::from(payload));
        }
        Err(EnvelopeError::Other("the quota is spent".into()))
    }

    fn body(&self, _record: &[u8]) -> Body {
        Body::Whole
    }

    fn read_headers(
        &self,
        _record: &[u8],
        _body: &Body,
        _headers: &mut HeaderMap,
    ) -> Result<(), MalformedHeaders> {
        Ok(())
    }
}

/// A codec of the service's own, which writes JSON.
#[derive(Debug, Clone, Copy)]
struct HouseJson;

impl Codec for HouseJson {
    const CONTENT_TYPE: &'static str = "application/json";

    type Frame<'a> = <JsonCodec as Codec>::Frame<'a>;

    fn encode<T: Serialize>(&self, value: &T) -> Result<BytesMut, CodecError> {
        JsonCodec.encode(value)
    }

    fn decode<T: DeserializeOwned>(&self, bytes: &[u8]) -> Result<T, CodecError> {
        JsonCodec.decode(bytes)
    }

    fn frame<'a>(&'a self, payload: &'a [u8]) -> Result<Self::Frame<'a>, CodecError> {
        JsonCodec.frame(payload)
    }
}

impl FrameCodec for HouseJson {}

#[subscriber(KinesisStream::new("t"))]
async fn later(order: &Order, ctx: &mut Context<'_, (), Calls>) -> HandlerOutcome {
    let _ = order;
    if ctx.state().next() == 0 {
        return HandlerOutcome::retry_after(Duration::from_millis(100));
    }
    HandlerOutcome::ack()
}

#[subscriber(KinesisFanOut::new("t", ConsumerName::new("c")))]
async fn fanned(order: &Order, ctx: &mut Context<'_, (), Calls>) -> HandlerOutcome {
    let _ = order;
    if ctx.state().next() == 0 {
        return HandlerOutcome::retry_after(Duration::from_millis(100));
    }
    HandlerOutcome::ack()
}

#[subscriber(KinesisStream::new("t"))]
async fn always(order: &Order) -> HandlerOutcome {
    let _ = order;
    HandlerOutcome::retry()
}

#[subscriber(KinesisStream::new("t"))]
async fn once(order: &Order, ctx: &mut Context<'_, (), Calls>) -> HandlerOutcome {
    let _ = order;
    if ctx.state().next() == 0 {
        return HandlerOutcome::retry();
    }
    HandlerOutcome::ack()
}

#[subscriber(KinesisStream::new("t"))]
async fn reader(order: &Order) -> HandlerOutcome {
    let _ = order;
    HandlerOutcome::ack()
}

#[subscriber(KinesisStream::new("in"), reply("t"))]
async fn feeder(order: &Order) -> Order {
    Order { id: order.id }
}

/// How many deliveries the handler under test has seen.
#[derive(Clone, Default)]
struct Calls(Arc<AtomicUsize>);

impl Calls {
    fn next(&self) -> usize {
        self.0.fetch_add(1, Ordering::SeqCst)
    }
}

macro_rules! app {
    ($broker:expr, |$b:ident| $mount:expr) => {
        RustStream::new(AppInfo::new("own", "0.1.0"))
            .on_startup(|()| async { Ok::<_, std::convert::Infallible>(Calls::default()) })
            .with_broker($broker, |$b| $mount)
    };
}

/// Publishes `ORDER` into `$to`, lets the delays pass and expects `$calls` deliveries on `t`.
macro_rules! delivers {
    ($app:expr, $broker:ty, $to:literal, $calls:literal) => {{
        let tb = TestApp::start($app).await?;
        tb.broker::<$broker>()
            .message(&ORDER)
            .to($to)
            .publish()
            .await?;
        for _ in 0..4 {
            tb.advance(STEP).await?;
        }
        tb.broker::<$broker>()
            .subscriber("t")
            .assert_called($calls)
            .with(&ORDER);
        tb.shutdown().await?;
    }};
}

/// The four ways the default publisher writes into the stream a subscription reads. The first
/// record is written by a policy that names the subscription's envelope, so that only the copy is
/// under test.
macro_rules! copies {
    ($module:ident, $broker:ty, $make:expr) => {
        mod $module {
            use super::*;

            macro_rules! fed {
                ($test:ident, $handler:ident, $calls:literal, |$m:ident| $steps:expr) => {
                    #[tokio::test(start_paused = true)]
                    async fn $test() -> Result<(), Failure> {
                        let own = Tenant::new("b");
                        let journal = own.journal();
                        let app = app!($make, |b| {
                            let fed = b
                                .include(feeder)
                                .out_reply(KinesisPublish::default().envelope(own.clone()));
                            let $m = fed.include($handler.envelope(own.clone()));
                            $steps
                        });
                        delivers!(app, $broker, "in", $calls);
                        journal.assert_all_of("b");
                        Ok(())
                    }
                };
            }

            fed!(a_delayed_copy_comes_back, later, 2, |m| m);
            fed!(a_fan_out_delayed_copy_comes_back, fanned, 2, |m| m);
            fed!(every_attempt_of_a_cap_is_read, always, 3, |m| m
                .max_attempts(nonzero!(3u32)));
            fed!(a_dead_letter_into_the_same_stream_is_read, once, 2, |m| m
                .dead_letter("t"));

            #[tokio::test(start_paused = true)]
            async fn a_reply_of_another_handler_is_read() -> Result<(), Failure> {
                let own = Tenant::new("b");
                let journal = own.journal();
                let app = app!($make, |b| b
                    .include(feeder)
                    .include(reader.envelope(own.clone())));
                delivers!(app, $broker, "in", 1);
                journal.assert_all_of("b");
                Ok(())
            }

            #[tokio::test(start_paused = true)]
            async fn a_record_the_test_writes_is_read() -> Result<(), Failure> {
                let own = Tenant::new("b");
                let journal = own.journal();
                let app = app!($make, |b| b.include(reader.envelope(own.clone())));
                delivers!(app, $broker, "t", 1);
                journal.assert_all_of("b");
                Ok(())
            }
        }
    };
}

copies!(broker_of_another_type, KinesisBroker, KinesisBroker::new());
copies!(
    broker_with_another_value,
    KinesisBroker<Tenant>,
    KinesisBroker::new().envelope(Tenant::new("a"))
);

/// A subscription that names no envelope reads the broker's value.
#[tokio::test(start_paused = true)]
async fn a_subscription_that_names_none_gets_the_brokers_value() -> Result<(), Failure> {
    let broker_envelope = Tenant::new("a");
    let journal = broker_envelope.journal();
    let app = app!(KinesisBroker::new().envelope(broker_envelope), |b| b
        .include(later));
    delivers!(app, KinesisBroker<Tenant>, "t", 2);
    journal.assert_all_of("a");
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn a_copy_through_a_codec_of_the_service_comes_back() -> Result<(), Failure> {
    let app = app!(KinesisBroker::new(), |b| b
        .include(later.envelope(Framed::new(HouseJson))));
    delivers!(app, KinesisBroker, "t", 2);
    Ok(())
}

/// The envelope's own refusal loses the copy: nothing else writes the stream.
#[tokio::test(start_paused = true)]
async fn a_copy_the_envelope_refuses_is_not_written() -> Result<(), Failure> {
    let quota = Quota::new(1);
    let seals = Arc::clone(&quota.seals);
    let app = app!(KinesisBroker::new(), |b| b.include(later.envelope(quota)));
    delivers!(app, KinesisBroker, "t", 1);
    assert_eq!(seals.load(Ordering::SeqCst), 2, "the record and its copy");
    Ok(())
}

async fn connected() -> ConnectedKinesisBroker {
    KinesisBroker::new()
        .connect_in_process()
        .await
        .expect("the in-process broker connects")
}

async fn publish<P: Publisher<Payload = ruststream::Take>>(
    publisher: &P,
) -> Result<(), Box<dyn Error + Send + Sync>>
where
    P::Error: 'static,
{
    publisher
        .message(&Raw(b"body".to_vec()))
        .to("jobs")
        .publish()
        .await
        .map_err(|err| err.to_string().into())
}

#[tokio::test]
async fn the_publisher_follows_the_subscription_that_is_open_last() -> Result<(), Failure> {
    let broker = connected().await;
    let publisher = KinesisPublish::default().pair(&broker).await?;
    let own = Tenant::new("b");
    let journal = own.journal();

    publish(&publisher).await?;
    assert!(journal.records().is_empty(), "nothing reads the stream yet");

    let subscriber = broker
        .subscribe_stream(KinesisStream::new("jobs").envelope(own.clone()))
        .await?;
    publish(&publisher).await?;
    assert_eq!(journal.records(), [b"TEN:b||body".to_vec()]);
    drop(subscriber);
    publish(&publisher).await?;
    assert_eq!(journal.records().len(), 2, "a copy may still be owed");

    let _reopened = broker.subscribe_stream(KinesisStream::new("jobs")).await?;
    publish(&publisher).await?;
    assert_eq!(journal.records().len(), 2, "the broker's envelope again");
    Ok(())
}

#[tokio::test]
async fn the_publisher_answers_for_the_envelope_and_reports_its_refusal() -> Result<(), Failure> {
    let broker = connected().await;
    let publisher = KinesisPublish::default().pair(&broker).await?;
    let _subscriber = broker
        .subscribe_stream(KinesisStream::new("jobs").envelope(Quota::new(0)))
        .await?;

    assert!(!publisher.carries_headers("jobs"));
    assert!(publisher.carries_headers("other"));
    let refused = publish(&publisher)
        .await
        .expect_err("the envelope refuses")
        .to_string();
    for words in ["jobs", "the quota is spent"] {
        assert!(refused.contains(words), "no {words:?} in: {refused}");
    }
    Ok(())
}
