//! [`KinesisFanOut`]: the enhanced fan-out subscription descriptor, and the consumer it reads as.
//!
//! A fan-out subscription reads the same stream as [`KinesisStream`](crate::KinesisStream), with
//! the same shard discovery, leases, checkpoints, positions and settlement. Only the reader of a
//! shard differs: the service pushes the shard's records to a registered consumer over a
//! `SubscribeToShard` stream instead of the reader polling `GetRecords`.

mod consumer;
pub(crate) mod reader;
#[cfg(test)]
pub(crate) mod recordings;

use std::future::{Future, ready};
use std::time::Duration;

#[cfg(feature = "asyncapi")]
use ruststream::asyncapi::{Binding, Bindings};
use ruststream::runtime::IntoSource;
use ruststream::{
    AddressedCopies, RedeliveryAddress, RedeliveryAddressed, StartAt, SubscriptionSource,
};
#[cfg(feature = "asyncapi")]
use serde::Serialize;

use crate::broker::{ConnectedKinesisBroker, Link};
use crate::envelope::{ChooseEnvelope, Envelope, Framing, Inherit};
use crate::error::{KinesisError, sdk_err};
use crate::sealed::EnvelopedSource;
use crate::stream::KinesisStream;
#[cfg(feature = "asyncapi")]
use crate::stream::{BINDING_KEY, EnvelopeBinding};
use crate::subscriber::{BATCH_FILL_WINDOW, KinesisSubscriber, ShardReader};
use reader::FanOutReader;

/// The longest consumer name the service accepts.
const MAX_CONSUMER_NAME: usize = 128;

/// The name of an enhanced fan-out consumer of a stream: the service's identity on the stream,
/// the way a consumer group names a reader of a topic.
///
/// Every instance of a service reads as the same consumer, and the consumer gets its own 2 MB/s
/// per shard. The service accepts 1 to 128 characters of letters, digits, `_`, `.` and `-`; a
/// name it would refuse fails the subscription's mount before any I/O.
///
/// # Examples
///
/// ```
/// # mod demo {
/// use ruststream_kinesis::prelude::*;
/// use serde::Deserialize;
///
/// #[derive(Deserialize)]
/// struct Order {
///     id: u64,
/// }
///
/// #[subscriber(KinesisFanOut::new("orders", ConsumerName::new("billing")))]
/// async fn bill(order: &Order) -> HandlerOutcome {
///     tracing::info!(order.id, "billed");
///     HandlerOutcome::ack()
/// }
///
/// #[ruststream::app]
/// fn app() -> impl App {
///     RustStream::new(AppInfo::new("billing", "0.1.0")).with_broker(KinesisBroker::new(), |b| {
///         b.include(bill)
///     })
/// }
/// # }
/// # fn main() {}
/// ```
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct ConsumerName(String);

impl ConsumerName {
    /// Names a consumer. The name is checked when the subscription mounts.
    #[must_use]
    pub fn new(name: impl Into<String>) -> Self {
        Self(name.into())
    }

    /// The name as the service knows it.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// Rejects a name the service would refuse.
    fn validate(&self) -> Result<(), KinesisError> {
        let name = self.0.as_str();
        if name.is_empty() || name.len() > MAX_CONSUMER_NAME {
            return Err(KinesisError::Invalid(format!(
                "consumer name {name:?} must be 1 to {MAX_CONSUMER_NAME} characters"
            )));
        }
        if let Some(refused) = name
            .chars()
            .find(|c| !(c.is_ascii_alphanumeric() || matches!(c, '_' | '.' | '-')))
        {
            return Err(KinesisError::Invalid(format!(
                "consumer name {name:?} holds {refused:?}; the service takes letters, digits, \
                 `_`, `.` and `-`"
            )));
        }
        Ok(())
    }
}

/// An enhanced fan-out subscription descriptor: one stream, read as one registered consumer.
///
/// The service pushes each shard's records to the consumer as they arrive, over an HTTP/2 stream
/// per shard, and the consumer gets its own read budget of 2 MB/s per shard instead of sharing the
/// shard's five reads per second with every other reader. AWS bills a registered consumer per
/// shard-hour and per GB delivered, until it is deregistered.
///
/// The consumer is registered when the subscription opens: one the stream already has is used as
/// it is, a missing one is registered, and the subscription waits up to a minute for it to become
/// active. Every instance of the service reads as the same consumer, and the subscription never
/// deregisters it. A stream takes at most 20 consumers.
///
/// Everything else is the polling form's: shards are listed and leased the same way, a shard
/// resumes from its checkpoint, `start_at(..)` opens them at its position instead, an ack is a
/// per-shard checkpoint, and the subscriber is the same [`KinesisSubscriber`]. Checkpoints are
/// keyed by stream and shard, so a service that moves between this form and
/// [`KinesisStream`](crate::KinesisStream) resumes where it stopped. A broker reads a stream
/// through one subscription of either form. A seek resubscribes the shards it moves, and the
/// service allows one subscription per consumer and shard every five seconds, so a seek can take
/// that long to land.
///
/// # Examples
///
/// ```
/// # mod demo {
/// use ruststream_kinesis::prelude::*;
/// use serde::Deserialize;
///
/// #[derive(Deserialize)]
/// struct Order {
///     id: u64,
/// }
///
/// /// Reads every order the stream retains, as the `audit` consumer, in raw records.
/// #[subscriber(
///     KinesisFanOut::new("orders", ConsumerName::new("audit")),
///     start_at(KinesisPosition::horizon()),
/// )]
/// async fn audit(order: &Order) -> HandlerOutcome {
///     tracing::info!(order.id, "audited");
///     HandlerOutcome::ack()
/// }
///
/// #[ruststream::app]
/// fn app() -> impl App {
///     RustStream::new(AppInfo::new("audit", "0.1.0")).with_broker(KinesisBroker::new(), |b| {
///         b.include(audit.envelope(NoOp))
///     })
/// }
/// # }
/// # fn main() {}
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
#[must_use]
pub struct KinesisFanOut<Env = Inherit> {
    stream: String,
    consumer: ConsumerName,
    batch_wait: Duration,
    create_shards: Option<i32>,
    envelope: Env,
}

impl KinesisFanOut {
    /// Reads `stream` as `consumer`.
    pub fn new(stream: impl Into<String>, consumer: ConsumerName) -> Self {
        Self {
            stream: stream.into(),
            consumer,
            batch_wait: BATCH_FILL_WINDOW,
            create_shards: None,
            envelope: Inherit,
        }
    }
}

impl<Env> KinesisFanOut<Env> {
    /// Reads this subscription's records through `envelope` instead of the broker's, as
    /// [`KinesisStream::envelope`](crate::KinesisStream::envelope) does.
    ///
    /// # Examples
    ///
    /// ```
    /// # mod demo {
    /// use std::future::{Future, ready};
    ///
    /// use ruststream_kinesis::prelude::*;
    /// use schemars::JsonSchema;
    /// use serde::Deserialize;
    ///
    /// #[derive(Deserialize, JsonSchema)]
    /// struct Reading {
    ///     celsius: f64,
    /// }
    ///
    /// /// Logs a reading. Devices write plain JSON records through an AWS IoT rule.
    /// struct Log;
    ///
    /// impl Handle<Reading> for Log {
    ///     fn handle(
    ///         &self,
    ///         reading: &Reading,
    ///         _outs: &(),
    ///         _ctx: &mut Context<'_>,
    ///     ) -> impl Future<Output = Result<(), HandlerOutcome>> {
    ///         tracing::info!(reading.celsius, "reading");
    ///         ready(Ok(()))
    ///     }
    /// }
    ///
    /// pub fn app() -> impl App {
    ///     RustStream::new(AppInfo::new("readings", "0.1.0")).with_broker(KinesisBroker::new(), |b| {
    ///         let readings =
    ///             KinesisFanOut::new("readings", ConsumerName::new("dashboard")).envelope(NoOp);
    ///         b.include(subscriber(readings, Log).build())
    ///     })
    /// }
    /// # }
    /// # fn main() {}
    /// ```
    pub fn envelope<Named: Envelope>(self, envelope: Named) -> KinesisFanOut<Named> {
        KinesisFanOut {
            stream: self.stream,
            consumer: self.consumer,
            batch_wait: self.batch_wait,
            create_shards: self.create_shards,
            envelope,
        }
    }

    /// How long a batch that is not full waits for more records after its first one. Defaults to
    /// 50 ms.
    ///
    /// A longer wait gives a quiet stream fuller batches, and [`Duration::ZERO`] takes what has
    /// already arrived. A full batch goes out at once. It has no effect without a batch handler.
    ///
    /// # Examples
    ///
    /// ```
    /// # mod demo {
    /// use std::time::Duration;
    ///
    /// use ruststream_kinesis::prelude::*;
    /// use schemars::JsonSchema;
    /// use serde::Deserialize;
    ///
    /// #[derive(Deserialize, JsonSchema)]
    /// struct Reading {
    ///     celsius: f64,
    /// }
    ///
    /// /// Stores readings, up to 500 at a time.
    /// #[subscriber(KinesisFanOut::new("readings", ConsumerName::new("store"))
    ///     .batch_wait(Duration::from_secs(1)))]
    /// async fn store(readings: &[Reading]) -> HandlerOutcome {
    ///     tracing::info!(count = readings.len(), "readings stored");
    ///     HandlerOutcome::ack()
    /// }
    ///
    /// pub fn app() -> impl App {
    ///     RustStream::new(AppInfo::new("readings", "0.1.0")).with_broker(KinesisBroker::new(), |b| {
    ///         b.include(store.batch(nonzero!(500)))
    ///     })
    /// }
    /// # }
    /// # fn main() {}
    /// ```
    pub fn batch_wait(mut self, wait: Duration) -> Self {
        self.batch_wait = wait;
        self
    }

    /// Creates the stream with `shards` provisioned shards on subscribe when it does not exist
    /// yet, as [`KinesisStream::create_if_missing`](crate::KinesisStream::create_if_missing)
    /// does. Meant for local development and tests.
    pub fn create_if_missing(mut self, shards: i32) -> Self {
        self.create_shards = Some(shards);
        self
    }

    /// The stream name this descriptor resolves.
    #[must_use]
    pub fn stream(&self) -> &str {
        &self.stream
    }

    /// The consumer this descriptor reads as.
    #[must_use]
    pub const fn consumer(&self) -> &ConsumerName {
        &self.consumer
    }

    /// Rejects descriptors that cannot form a subscription, before any I/O.
    fn validate(&self) -> Result<(), KinesisError> {
        self.consumer.validate()?;
        self.polling_form().validate()
    }

    /// The polling descriptor of the same stream: what the coordinator lists and leases by.
    fn polling_form(&self) -> KinesisStream {
        let stream = KinesisStream::new(self.stream.clone()).batch_wait(self.batch_wait);
        match self.create_shards {
            Some(shards) => stream.create_if_missing(shards),
            None => stream,
        }
    }
}

impl<Env> EnvelopedSource for KinesisFanOut<Env> {
    type Enveloped<Named: Envelope> = KinesisFanOut<Named>;

    fn with_envelope<Named: Envelope>(self, envelope: Named) -> KinesisFanOut<Named> {
        self.envelope(envelope)
    }
}

/// A start position wraps the descriptor, so the envelope reaches through it.
impl<Env, Position: Clone> EnvelopedSource for StartAt<KinesisFanOut<Env>, Position> {
    type Enveloped<Named: Envelope> = StartAt<KinesisFanOut<Named>, Position>;

    fn with_envelope<Named: Envelope>(self, envelope: Named) -> Self::Enveloped<Named> {
        self.map_inner(|fan_out| fan_out.envelope(envelope))
    }
}

/// The manual path's constructor names the stream and the consumer with this descriptor, as an
/// attribute does.
impl<Env> IntoSource for KinesisFanOut<Env> {
    type Source = Self;

    fn into_source(self) -> Self {
        self
    }
}

/// What a fan-out subscription writes into the generated document, under the same extension key
/// as the polling form.
#[cfg(feature = "asyncapi")]
#[derive(Debug, Serialize)]
struct FanOutChannelBinding<'a> {
    stream: &'a str,
    consumer: &'a str,
    /// The shards the descriptor would provision, present only where it creates the stream.
    #[serde(rename = "shardCount", skip_serializing_if = "Option::is_none")]
    shard_count: Option<i32>,
    /// The envelope the descriptor names, present only where it names one.
    #[serde(skip_serializing_if = "Option::is_none")]
    envelope: Option<EnvelopeBinding>,
}

impl<Env, Default> SubscriptionSource<ConnectedKinesisBroker<Default>> for KinesisFanOut<Env>
where
    Env: ChooseEnvelope<Default>,
    Default: Envelope,
{
    type Subscriber = KinesisSubscriber<Env::Chosen>;
    /// Kinesis moves nothing on its own, so the framework publishes every copy, to the stream
    /// the consumer reads.
    type Copies = AddressedCopies;

    fn name(&self) -> &str {
        &self.stream
    }

    async fn subscribe(
        self,
        connected: &ConnectedKinesisBroker<Default>,
    ) -> Result<KinesisSubscriber<Env::Chosen>, KinesisError> {
        connected.subscribe_fan_out(self).await
    }

    #[cfg(feature = "asyncapi")]
    fn channel_bindings(&self) -> Bindings {
        let body = FanOutChannelBinding {
            stream: &self.stream,
            consumer: self.consumer.as_str(),
            shard_count: self.create_shards,
            envelope: EnvelopeBinding::declared::<Env, Default>(),
        };
        // A binding that fails to serialize is one the document goes without.
        Binding::extension(BINDING_KEY, &body)
            .map_or_else(|_| Bindings::new(), |binding| Bindings::new().with(binding))
    }
}

impl<Env, Default> RedeliveryAddressed<ConnectedKinesisBroker<Default>> for KinesisFanOut<Env>
where
    Env: ChooseEnvelope<Default>,
    Default: Envelope,
{
    /// The stream this descriptor names: a deferred copy and a spent delivery are published there
    /// and reach the consumer from the tip of the record's shard.
    ///
    /// # Examples
    ///
    /// ```
    /// # mod demo {
    /// use std::time::Duration;
    ///
    /// use ruststream_kinesis::prelude::*;
    /// use serde::Deserialize;
    ///
    /// #[derive(Deserialize)]
    /// struct Order {
    ///     id: u64,
    /// }
    ///
    /// #[subscriber(KinesisFanOut::new("orders", ConsumerName::new("billing")))]
    /// async fn bill(order: &Order) -> HandlerOutcome {
    ///     if order.id.is_multiple_of(2) {
    ///         HandlerOutcome::ack()
    ///     } else {
    ///         HandlerOutcome::retry_after(Duration::from_secs(30))
    ///     }
    /// }
    ///
    /// #[ruststream::app]
    /// fn app() -> impl App {
    ///     RustStream::new(AppInfo::new("billing", "0.1.0")).with_broker(KinesisBroker::new(), |b| {
    ///         b.include(bill)
    ///             .max_attempts(nonzero!(4))
    ///             .dead_letter("orders.unbilled")
    ///     })
    /// }
    /// # }
    /// # fn main() {}
    /// ```
    fn redelivery_address(
        &self,
        _connected: &ConnectedKinesisBroker<Default>,
    ) -> impl Future<Output = Result<RedeliveryAddress, KinesisError>> {
        ready(Ok(RedeliveryAddress::new(self.stream.clone())))
    }
}

impl<Env: Envelope> ConnectedKinesisBroker<Env> {
    /// Opens a fan-out subscription: validates the descriptor, claims the stream, makes sure the
    /// stream and the consumer exist, then opens the shard readers on a client of their own.
    // Without the `testing` feature a connection link has one variant; the match keeps the
    // in-process arm's place for when the feature is on.
    #[cfg_attr(
        not(feature = "testing"),
        allow(clippy::infallible_destructuring_match)
    )]
    pub(crate) async fn subscribe_fan_out<Named: ChooseEnvelope<Env>>(
        &self,
        descriptor: KinesisFanOut<Named>,
    ) -> Result<KinesisSubscriber<Named::Chosen>, KinesisError> {
        descriptor.validate()?;
        let polling = descriptor.polling_form();
        let KinesisFanOut {
            stream,
            consumer,
            envelope,
            ..
        } = descriptor;
        let envelope = envelope.choose(&self.envelope);
        let claim = self.streams.claim(&stream)?;
        let framing = Framing::of::<Env, Named>(&envelope);
        let core = match &self.link {
            Link::Aws(core) => core,
            #[cfg(feature = "testing")]
            Link::InProcess(bus) => {
                let subscriber = bus.subscribe(&polling, claim, envelope)?;
                self.envelopes.record(&stream, framing);
                return Ok(subscriber);
            }
        };
        core.ensure_open()?;
        if let Some(shards) = polling.create_value() {
            Self::ensure_stream(core, &stream, shards).await?;
        }
        let summary = core
            .client
            .with(|client| client.describe_stream_summary().stream_name(&stream))
            .send()
            .await
            .map_err(|e| KinesisError::Stream {
                stream: stream.clone(),
                source: sdk_err(&e),
            })?;
        let stream_arn = summary
            .stream_description_summary()
            .map(|summary| summary.stream_arn().to_owned())
            .unwrap_or_default();
        let consumer_arn =
            consumer::ensure(core.client.home(), &stream, &stream_arn, &consumer).await?;
        // A client of the subscription's own, so the shared HTTP/2 connection window of the
        // broker's client is not held up by a subscription whose handler is slow.
        let reader = ShardReader::FanOut(FanOutReader::new(core.client.detached(), consumer_arn));
        let subscriber = KinesisSubscriber::open_with(core, polling, claim, envelope, reader).await;
        self.envelopes.record(&stream, framing);
        Ok(subscriber)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_consumer_name_the_service_refuses_fails_the_mount() {
        let stream = |consumer: &str| KinesisFanOut::new("orders", ConsumerName::new(consumer));
        assert!(stream("").validate().is_err(), "an empty name");
        assert!(
            stream(&"a".repeat(129)).validate().is_err(),
            "129 characters"
        );
        assert!(stream("bill ing").validate().is_err(), "a space");
        assert!(stream("billing/eu").validate().is_err(), "a slash");
        assert!(stream("billé").validate().is_err(), "a non-ASCII letter");
        assert!(
            stream(&"a".repeat(128)).validate().is_ok(),
            "128 characters"
        );
        assert!(
            stream("billing_v2.eu-west-1").validate().is_ok(),
            "every legal kind"
        );
    }

    #[test]
    fn a_stream_the_polling_form_refuses_fails_the_mount_too() {
        let consumer = ConsumerName::new("billing");
        assert!(KinesisFanOut::new("", consumer.clone()).validate().is_err());
        assert!(
            KinesisFanOut::new("orders", consumer)
                .create_if_missing(0)
                .validate()
                .is_err()
        );
    }
}
