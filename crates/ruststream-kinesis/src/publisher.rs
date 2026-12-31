//! [`KinesisPublisher`], its [`KinesisPublish`] policy, and the crate's publish steps.

// Without the `testing` feature a connection link has one variant, so a `match` on it has a
// single arm; the match stays so that the in-process arm has its place when the feature is on.
#![cfg_attr(
    not(feature = "testing"),
    allow(clippy::infallible_destructuring_match)
)]

use std::future::{Future, ready};
use std::sync::Arc;

use aws_sdk_kinesis::Client;
use aws_sdk_kinesis::primitives::Blob;
#[cfg(feature = "asyncapi")]
use ruststream::asyncapi::{Binding, Bindings};
use ruststream::runtime::{MapPublisher, PublishBuilder, PublishSink};
use ruststream::{
    FromFramework, HeaderMap, OutgoingFor, PairError, PublishMessageError, PublishOutcome,
    PublishPolicy, Publisher, Take,
};
#[cfg(feature = "asyncapi")]
use serde::Serialize;

#[cfg(feature = "asyncapi")]
use crate::stream::BINDING_KEY;

use crate::broker::{ConnectedKinesisBroker, CoreCell, Link};
use crate::claim::ReadEnvelopes;
use crate::envelope::{ChooseEnvelope, Envelope, EnvelopeHeaders, Framing, Inherit, Rsk, dispatch};
use crate::error::{KinesisError, sdk_err};
use crate::message::PARTITION_KEY_HEADER;
#[cfg(feature = "asyncapi")]
use crate::stream::EnvelopeBinding;

/// The per-message publish settings of this broker: what one call varies, against what the mount
/// site fixed on the policy.
///
/// Every field is optional, so a call says only what it changes, and a field no step touched
/// keeps what the policy holds. A handler body that names a setting bounds its injected slot on
/// this type - `Out<impl Publisher<Options = KinesisPublishOptions>, Marker>` - and takes the
/// steps themselves from [`KinesisPublishSteps`].
///
/// # Examples
///
/// ```
/// # #[cfg(feature = "testing")]
/// # mod demo {
/// use std::error::Error;
///
/// use ruststream::testing::TestApp;
/// use ruststream_kinesis::prelude::*;
/// use serde::{Deserialize, Serialize};
///
/// #[derive(Deserialize, Serialize, Outgoing)]
/// pub struct Order {
///     pub id: u64,
/// }
///
/// #[derive(Serialize, Outgoing)]
/// struct Journalled {
///     order: u64,
/// }
///
/// /// The slot the journal entries leave through.
/// #[derive(OutSlot)]
/// #[publishes(Journalled)]
/// struct Journal;
///
/// /// Every entry of one tenant lands on one shard, so they stay in order.
/// #[subscriber(KinesisStream::new("orders"))]
/// async fn record(
///     order: &Order,
///     Out(journal): Out<impl Publisher<Options = KinesisPublishOptions>, Journal>,
/// ) -> HandlerOutcome {
///     let sent = journal
///         .message(&Journalled { order: order.id })
///         .to("orders.journal")
///         .partition_key("tenant-acme")
///         .publish()
///         .await;
///     if sent.is_err() {
///         return HandlerOutcome::retry();
///     }
///     HandlerOutcome::ack()
/// }
///
/// /// The app `main` runs.
/// pub fn app() -> RustStream {
///     RustStream::new(AppInfo::new("orders", "0.1.0")).with_broker(KinesisBroker::new(), |b| {
///         b.include(record).out(Journal, Publish::default())
///     })
/// }
///
/// pub async fn keys_each_entry() -> Result<(), Box<dyn Error>> {
///     let tb = TestApp::start(app()).await?;
///     tb.broker::<KinesisBroker>()
///         .message(&Order { id: 7 })
///         .to("orders")
///         .publish()
///         .await?;
///
///     tb.out::<Journal>()
///         .assert_called_once()
///         .with_options(&KinesisPublishOptions {
///             partition_key: Some("tenant-acme".to_owned()),
///         });
///     Ok(())
/// }
/// # }
/// # #[cfg(feature = "testing")]
/// # fn main() -> Result<(), Box<dyn std::error::Error>> {
/// #     tokio::runtime::Builder::new_multi_thread()
/// #         .enable_all()
/// #         .build()?
/// #         .block_on(demo::keys_each_entry())
/// # }
/// # #[cfg(not(feature = "testing"))]
/// # fn main() {}
/// ```
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct KinesisPublishOptions {
    /// The record's partition key, named by
    /// [`partition_key`](KinesisPublishSteps::partition_key) on the publish builder.
    pub partition_key: Option<String>,
}

/// Publishes records to Kinesis streams; the destination is the stream's name.
///
/// The record's partition key is the unit of shard routing and per-key ordering. A publish names
/// it with [`partition_key`](KinesisPublishSteps::partition_key) on the publish builder; a record
/// that names none takes the key the mount site named on the policy
/// ([`KinesisPublish::partition_key`]), and without that a process-unique key spreads the records
/// across the shards. The other headers travel in the record's data, in the layout of the
/// publisher's [`Envelope`]: the broker's, or the one the policy names
/// ([`KinesisPublish::envelope`]). A header the envelope has no place for fails the publish with
/// [`KinesisError::Envelope`], which names the header and the stream. One publish is one
/// `PutRecord` call.
/// Buildable before `connect` and usable until `shutdown`; afterwards every publish reports
/// [`KinesisError::NotConnected`].
#[derive(Clone)]
pub struct KinesisPublisher<Env = Rsk> {
    cell: CoreCell,
    /// The partition key the mount site named on the policy this publisher was paired from,
    /// used by every record that does not name one of its own.
    partition_key: Option<Arc<str>>,
    /// The layout every record of this publisher is written in.
    envelope: Env,
    /// The envelopes the broker's subscriptions read, for the policy that names no envelope:
    /// such a publisher writes each stream the way it is read.
    read: Option<Arc<ReadEnvelopes>>,
}

impl<Env> std::fmt::Debug for KinesisPublisher<Env> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("KinesisPublisher").finish_non_exhaustive()
    }
}

impl<Env: Envelope> KinesisPublisher<Env> {
    pub(crate) fn new(cell: CoreCell, envelope: Env) -> Self {
        Self {
            cell,
            partition_key: None,
            envelope,
            read: None,
        }
    }

    /// The publisher a policy pairs into: the same connection, plus what the mount site named
    /// on that policy.
    pub(crate) fn keyed(cell: CoreCell, partition_key: Option<Arc<str>>, envelope: Env) -> Self {
        Self {
            cell,
            partition_key,
            envelope,
            read: None,
        }
    }

    /// Makes this publisher write each stream the way the subscriptions in `read` read it.
    pub(crate) fn following(mut self, read: Arc<ReadEnvelopes>) -> Self {
        self.read = Some(read);
        self
    }

    /// The envelope this publisher writes `stream` in.
    fn framing(&self, stream: &str) -> Framing {
        self.read
            .as_ref()
            .map_or(Framing::Own, |read| read.envelope_of(stream))
    }

    /// What this publisher speaks over, once `connect` (or the harness) has filled the cell.
    fn link(&self) -> Result<&Link, KinesisError> {
        self.cell.get().ok_or(KinesisError::NotConnected)
    }
}

/// The record's partition key, in the order the four places that can name one resolve.
///
/// The call's step first, then the `partition-key` header a call site wrote by hand (the portable
/// spelling, and what a message crossing from another broker carries), then the key the mount site
/// named on the policy - the only place a reply and an injected slot can be given one - and last a
/// process-unique key, because a record cannot go out without one.
///
/// One function for both transports: the in-process mode answers the key the service would, never
/// one of its own.
pub(crate) fn resolve_partition_key(
    options: Option<&KinesisPublishOptions>,
    headers: &HeaderMap,
    from_policy: Option<&str>,
) -> String {
    if let Some(key) = options.and_then(|options| options.partition_key.as_deref()) {
        return key.to_owned();
    }
    if let Some(named) = headers.get(PARTITION_KEY_HEADER) {
        return String::from_utf8_lossy(named).into_owned();
    }
    from_policy.map_or_else(spread_key, str::to_owned)
}

fn spread_key() -> String {
    use std::sync::atomic::{AtomicU64, Ordering};
    static SEQ: AtomicU64 = AtomicU64::new(0);
    format!(
        "rs-{}-{}",
        std::process::id(),
        SEQ.fetch_add(1, Ordering::Relaxed)
    )
}

impl<Env: Envelope> Publisher for KinesisPublisher<Env> {
    /// A record's data is a `Blob`, a vector the client keeps for the request, so the publisher
    /// takes the buffer the framework wrote: a publish that carries no header hands it straight
    /// through, and one that does spends it as the body of the envelope.
    type Payload = Take;
    type Error = KinesisError;
    /// The partition key is the one setting a Kinesis record varies per message, and
    /// [`KinesisPublishSteps`] is where a call site sets it.
    type Options = KinesisPublishOptions;

    fn carries_headers(&self, destination: &str) -> bool {
        self.framing(destination).carries_headers(&self.envelope)
    }

    /// A publish refused before the record is built (no connection yet, or one already shut
    /// down) hands the message back. Once the envelope has sealed the buffer into the record's
    /// data, the client owns it, so a refusal from the envelope or the service carries none.
    async fn send<'msg>(
        &self,
        msg: OutgoingFor<'msg, Take>,
        options: Option<&Self::Options>,
        _by: FromFramework,
    ) -> PublishOutcome<'msg, KinesisError, Take> {
        let core = match self.link() {
            Ok(Link::Aws(core)) => core,
            #[cfg(feature = "testing")]
            Ok(Link::InProcess(bus)) => {
                let framing = self.framing(msg.name());
                return bus.put(
                    msg,
                    options,
                    self.partition_key.as_deref(),
                    framing,
                    &self.envelope,
                );
            }
            Err(error) => return Err(PublishMessageError::with_message(error, msg)),
        };
        if let Err(error) = core.ensure_open() {
            return Err(PublishMessageError::with_message(error, msg));
        }
        let partition_key =
            resolve_partition_key(options, msg.headers(), self.partition_key.as_deref());
        // The resolved key rides the record's own field, which is this transport's wire for it:
        // a delivery reads it back into `PARTITION_KEY_HEADER`, where the cross-broker
        // `Partitioned` capability finds it. Stamping the header here as well would cost a map
        // copy per publish for a value the envelope drops on the next line.
        //
        // The stream name is the caller's string and outlives the message the record is built
        // from.
        let (stream, payload, headers) = msg.into_parts();
        let headers = EnvelopeHeaders::new(&headers);
        let data = dispatch!(
            self.framing(stream),
            &self.envelope,
            envelope => envelope.seal(headers, payload).map_err(|source| KinesisError::Envelope {
                stream: stream.to_owned(),
                source,
            }),
            unrouted => Err(KinesisError::Unrouted {
                stream: stream.to_owned(),
                envelope: unrouted,
            })
        )?;
        Ok(core
            .client
            .with(Client::put_record)
            .stream_name(stream)
            .partition_key(partition_key)
            .data(Blob::new(data))
            .send()
            .await
            .map(|_| ())
            .map_err(|e| KinesisError::Publish {
                stream: stream.to_owned(),
                source: sdk_err(&e),
            })?)
    }
}

/// The publish policy for [`KinesisPublisher`]: pure declaration, constructible anywhere,
/// paired with the connected broker by the runtime after `connect`.
///
/// # Examples
///
/// ```
/// # mod demo {
/// use ruststream_kinesis::KinesisPublish;
/// use ruststream_kinesis::prelude::*;
/// use serde::{Deserialize, Serialize};
///
/// #[derive(Deserialize)]
/// struct Order {
///     id: u64,
/// }
///
/// #[derive(Serialize, Outgoing)]
/// struct Journalled {
///     order: u64,
/// }
///
/// /// The slot the journal entries leave through.
/// #[derive(OutSlot)]
/// #[publishes(Journalled)]
/// struct Journal;
///
/// /// The body names no broker: the plain bound moves between brokers untouched.
/// #[subscriber(KinesisStream::new("orders"))]
/// async fn record(order: &Order, Out(journal): Out<impl Publisher, Journal>) -> HandlerOutcome {
///     let sent = journal
///         .message(&Journalled { order: order.id })
///         .to("orders.journal")
///         .publish()
///         .await;
///     if sent.is_err() {
///         return HandlerOutcome::retry();
///     }
///     HandlerOutcome::ack()
/// }
///
/// #[ruststream::app]
/// fn app() -> impl App {
///     RustStream::new(AppInfo::new("orders", "0.1.0")).with_broker(KinesisBroker::new(), |b| {
///         b.include(record).out(Journal, KinesisPublish::default())
///     })
/// }
/// # }
/// # fn main() {}
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
#[must_use]
pub struct KinesisPublish<Env = Inherit> {
    partition_key: Option<String>,
    envelope: Env,
}

/// The policy a mount site writes as `Publish::default()`: no partition key, the broker's
/// envelope. Only this form has a default, so the call infers it.
impl Default for KinesisPublish {
    fn default() -> Self {
        Self {
            partition_key: None,
            envelope: Inherit,
        }
    }
}

impl<Env> KinesisPublish<Env> {
    /// The partition key every record published through this policy carries unless the call
    /// names its own.
    ///
    /// This is the mount site's default, and the only key a reply can be given: a replying
    /// handler returns a value and never reaches a publish builder, so
    /// [`partition_key`](KinesisPublishSteps::partition_key) has no call site there. A slot the
    /// handler publishes through has one, and a step on that call wins over this. Without either
    /// the records spread across the stream's shards under a process-unique key.
    ///
    /// One key means one shard, and with it one shard's throughput: name it when the records
    /// have to stay mutually ordered, and leave it off otherwise.
    ///
    /// # Examples
    ///
    /// ```
    /// # mod demo {
    /// use ruststream_kinesis::KinesisPublish;
    /// use ruststream_kinesis::prelude::*;
    /// use serde::{Deserialize, Serialize};
    ///
    /// #[derive(Deserialize)]
    /// struct Order {
    ///     id: u64,
    /// }
    ///
    /// #[derive(Serialize, Outgoing)]
    /// struct Journalled {
    ///     order: u64,
    /// }
    ///
    /// /// The slot the journal entries leave through.
    /// #[derive(OutSlot)]
    /// #[publishes(Journalled)]
    /// struct Journal;
    ///
    /// /// The body names no broker: the plain bound moves between brokers untouched.
    /// #[subscriber(KinesisStream::new("orders"))]
    /// async fn record(order: &Order, Out(journal): Out<impl Publisher, Journal>) -> HandlerOutcome {
    ///     let sent = journal
    ///         .message(&Journalled { order: order.id })
    ///         .to("orders.journal")
    ///         .publish()
    ///         .await;
    ///     if sent.is_err() {
    ///         return HandlerOutcome::retry();
    ///     }
    ///     HandlerOutcome::ack()
    /// }
    ///
    /// #[ruststream::app]
    /// fn app() -> impl App {
    ///     RustStream::new(AppInfo::new("orders", "0.1.0")).with_broker(KinesisBroker::new(), |b| {
    ///         // Every journal entry on one shard, mutually ordered.
    ///         let journal = KinesisPublish::default().partition_key("journal-v1");
    ///         b.include(record).out(Journal, journal)
    ///     })
    /// }
    /// # }
    /// # fn main() {}
    /// ```
    pub fn partition_key(mut self, key: impl Into<String>) -> Self {
        self.partition_key = Some(key.into());
        self
    }

    /// The key a publisher paired from this policy carries.
    /// Writes the records of this position in `envelope`'s layout instead of the broker's.
    ///
    /// A reply or a slot whose stream another system reads is written in the layout that system
    /// reads, while the rest of the service keeps the broker's.
    ///
    /// # Examples
    ///
    /// ```
    /// # mod demo {
    /// use ruststream_kinesis::prelude::*;
    /// use serde::{Deserialize, Serialize};
    ///
    /// #[derive(Deserialize)]
    /// struct Order {
    ///     id: u64,
    /// }
    ///
    /// #[derive(Serialize, Outgoing)]
    /// #[outgoing(name = "orders.analytics")]
    /// struct Fact {
    ///     order: u64,
    /// }
    ///
    /// /// The analytics stream feeds a Firehose delivery stream, which takes the records raw.
    /// #[subscriber(KinesisStream::new("orders"), reply)]
    /// async fn project(order: &Order) -> Fact {
    ///     Fact { order: order.id }
    /// }
    ///
    /// #[ruststream::app]
    /// fn app() -> impl App {
    ///     RustStream::new(AppInfo::new("orders", "0.1.0")).with_broker(KinesisBroker::new(), |b| {
    ///         b.include(project).out_reply(Publish::default().envelope(NoOp))
    ///     })
    /// }
    /// # }
    /// # fn main() {}
    /// ```
    pub fn envelope<Named: Envelope>(self, envelope: Named) -> KinesisPublish<Named> {
        KinesisPublish {
            partition_key: self.partition_key,
            envelope,
        }
    }

    fn key(&self) -> Option<Arc<str>> {
        self.partition_key.as_deref().map(Arc::from)
    }

    /// What the records published through this policy add to their message object in the
    /// generated document.
    ///
    /// The key a single call names is not here: the document describes the mount, and a step on
    /// the publish builder is a property of one record. A policy that names no key says nothing,
    /// so the document carries no field the service did not fix.
    #[cfg(feature = "asyncapi")]
    fn message_binding<Default: Envelope>(&self) -> Bindings
    where
        Env: ChooseEnvelope<Default>,
    {
        let envelope = EnvelopeBinding::declared::<Env, Default>();
        if self.partition_key.is_none() && envelope.is_none() {
            return Bindings::new();
        }
        let body = KinesisMessageBinding {
            partition_key: self.partition_key.as_deref(),
            envelope,
        };
        Binding::extension(BINDING_KEY, &body)
            .map_or_else(|_| Bindings::new(), |binding| Bindings::new().with(binding))
    }
}

/// The stream a position publishes to, written onto that position's channel object.
///
/// The policy reads nothing of its own here: a policy holds this broker's settings and never a
/// destination, so the stream is the one the mount site resolved and the runtime handed over -
/// the reply type's `#[outgoing(name)]`, the `reply("dest")` clause, a slot entry's name. The
/// subscription side names its stream on the same object, so both ends of a channel report the
/// Kinesis stream behind it.
#[cfg(feature = "asyncapi")]
fn channel_binding(stream: &str) -> Bindings {
    let body = KinesisPublishChannelBinding { stream };
    Binding::extension(BINDING_KEY, &body)
        .map_or_else(|_| Bindings::new(), |binding| Bindings::new().with(binding))
}

/// What a record published through [`KinesisPublish`] writes into the generated document.
///
/// The partition key is the record's own routing field, which is where the specification puts an
/// ordering key on the brokers it does cover; the specification lists no Kinesis binding at all,
/// so this travels as an `x-` extension.
#[cfg(feature = "asyncapi")]
#[derive(Debug, Serialize)]
struct KinesisMessageBinding<'a> {
    #[serde(rename = "partitionKey", skip_serializing_if = "Option::is_none")]
    partition_key: Option<&'a str>,
    /// The envelope the policy names, present only where it names one.
    #[serde(skip_serializing_if = "Option::is_none")]
    envelope: Option<EnvelopeBinding>,
}

/// What a position publishing through [`KinesisPublish`] writes into its channel object.
///
/// The stream and nothing else: a publisher holds no read settings, and the document is built
/// before anything connects, so what an existing stream is like is the service's to answer.
#[cfg(feature = "asyncapi")]
#[derive(Debug, Serialize)]
struct KinesisPublishChannelBinding<'a> {
    stream: &'a str,
}

impl<Env> crate::sealed::PolicyKey for KinesisPublish<Env> {
    fn with_partition_key(self, key: String) -> Self {
        self.partition_key(key)
    }
}

impl<Env, Default> PublishPolicy<ConnectedKinesisBroker<Default>> for KinesisPublish<Env>
where
    Env: ChooseEnvelope<Default>,
    Default: Envelope,
{
    type Live = KinesisPublisher<Env::Chosen>;

    fn pair(
        self,
        connected: &ConnectedKinesisBroker<Default>,
    ) -> impl Future<Output = Result<Self::Live, PairError>> {
        let key = self.key();
        let mut publisher = connected.publisher_keyed(key, self.envelope);
        if Env::declared().is_none() {
            publisher = publisher.following(Arc::clone(&connected.envelopes));
        }
        ready(Ok(publisher))
    }

    #[cfg(feature = "asyncapi")]
    fn channel_bindings(&self, channel: &str) -> Bindings {
        channel_binding(channel)
    }

    /// The partition key is the record's own routing field, so it describes the message and not
    /// the channel the message goes to; the destination therefore has no part in it.
    #[cfg(feature = "asyncapi")]
    fn message_bindings(&self, _channel: &str) -> Bindings {
        self.message_binding::<Default>()
    }
}

/// The Kinesis publish settings, chained on a mount site after the position that named the
/// policy: `.out_reply(policy)`, `.out_retry(policy)` or `.out(marker, policy)`.
///
/// The publish-side mirror of [`KinesisSubscriberExt`](crate::KinesisSubscriberExt): the
/// framework names the position and the policy, and what this transport does with a record
/// beyond that is the broker's own vocabulary. A call that reaches the publish builder names its
/// own key with [`KinesisPublishSteps::partition_key`]; this settles the key for every record
/// published from the position, including the reply, which has no call site of its own.
///
/// A retry copy keeps the partition key of the record it copies: the copy carries the delivery's
/// `partition-key` header, and that header wins over the key named here, so on
/// `.out_retry(policy)` this setting leaves the copy's key unchanged. A copy written in
/// [`NoOp`](crate::NoOp) leaves without the delivery's headers and takes the key named here.
///
/// # Examples
///
/// ```
/// # mod demo {
/// use ruststream_kinesis::prelude::*;
/// use serde::{Deserialize, Serialize};
///
/// #[derive(Deserialize)]
/// struct Order {
///     id: u64,
/// }
///
/// /// The reply type names the stream it goes to; the mount site names how it is published.
/// #[derive(Serialize, Outgoing)]
/// #[outgoing(name = "receipts")]
/// struct Receipt {
///     id: u64,
/// }
///
/// #[subscriber(KinesisStream::new("orders"), reply)]
/// async fn confirm(order: &Order) -> Receipt {
///     Receipt { id: order.id }
/// }
///
/// #[ruststream::app]
/// fn app() -> impl App {
///     RustStream::new(AppInfo::new("orders", "0.1.0")).with_broker(KinesisBroker::new(), |b| {
///         b.include(confirm)
///             .out_reply(Publish::default())
///             .partition_key("tenant-acme")
///     })
/// }
/// # }
/// # fn main() {}
/// ```
///
/// The settings live on the policy the chain named, so a chain that named another broker's
/// policy - or no policy at all - does not have them.
pub trait KinesisPublishSettings: Sized {
    /// The partition key every record published from this position carries unless the call
    /// names its own. The mount-site spelling of [`KinesisPublish::partition_key`].
    // Not `#[must_use]`: on the `with_broker` path a mount chain commits when it drops, so the
    // settled chain is meant to be discarded, exactly as the framework's own steps are.
    #[allow(clippy::return_self_not_must_use)]
    fn partition_key(self, key: impl Into<String>) -> Self;
}

impl<T> KinesisPublishSettings for T
where
    T: MapPublisher<Policy: crate::sealed::PolicyKey>,
{
    fn partition_key(self, key: impl Into<String>) -> Self {
        let key = key.into();
        self.map_publisher(|policy| crate::sealed::PolicyKey::with_partition_key(policy, key))
    }
}

/// The Kinesis publish steps, on the framework's publish builder.
///
/// A step sets one field of [`KinesisPublishOptions`] for the single record the call sends. It is
/// a position on the builder rather than a value wrapping the publisher, so the record still
/// leaves through the entry the mount site named, carrying that entry's codec and transforms and
/// attributed to that entry's slot.
///
/// The bound is on the publisher's options type, so these steps appear on a builder over a
/// Kinesis publisher and on no other broker's.
///
/// # Examples
///
/// ```
/// # mod demo {
/// use ruststream_kinesis::prelude::*;
/// use serde::{Deserialize, Serialize};
///
/// #[derive(Deserialize)]
/// struct Order {
///     id: u64,
/// }
///
/// #[derive(Serialize, Outgoing)]
/// struct Journalled {
///     order: u64,
/// }
///
/// /// The slot the journal entries leave through.
/// #[derive(OutSlot)]
/// #[publishes(Journalled)]
/// struct Journal;
///
/// /// Every entry of one tenant lands on one shard, so they stay in order.
/// #[subscriber(KinesisStream::new("orders"))]
/// async fn record(
///     order: &Order,
///     Out(journal): Out<impl Publisher<Options = KinesisPublishOptions>, Journal>,
/// ) -> HandlerOutcome {
///     let sent = journal
///         .message(&Journalled { order: order.id })
///         .to("orders.journal")
///         .partition_key("tenant-acme")
///         .publish()
///         .await;
///     if sent.is_err() {
///         return HandlerOutcome::retry();
///     }
///     HandlerOutcome::ack()
/// }
///
/// #[ruststream::app]
/// fn app() -> impl App {
///     RustStream::new(AppInfo::new("orders", "0.1.0")).with_broker(KinesisBroker::new(), |b| {
///         b.include(record).out(Journal, Publish::default())
///     })
/// }
/// # }
/// # fn main() {}
/// ```
pub trait KinesisPublishSteps {
    /// Sends this one record under `key` as its partition key.
    ///
    /// The partition key picks the shard, and with it the order the record keeps against its
    /// neighbours. It wins over a `partition-key` header the call wrote by hand and over the key
    /// the mount site named on the policy.
    #[must_use]
    fn partition_key(self, key: impl Into<String>) -> Self;
}

impl<Sink, Body, Enc, Hdrs, Dest> KinesisPublishSteps
    for PublishBuilder<Sink, Body, Enc, Hdrs, Dest>
where
    Sink: PublishSink<Options = KinesisPublishOptions>,
{
    fn partition_key(mut self, key: impl Into<String>) -> Self {
        self.options_mut()
            .get_or_insert_with(KinesisPublishOptions::default)
            .partition_key = Some(key.into());
        self
    }
}

#[cfg(all(test, feature = "testing"))]
mod tests {
    use crate::raw_message::raw;
    use ruststream::runtime::{PublishError, PublishExt};
    use ruststream::testing::{InProcess, TestableBroker};
    use ruststream::{HeaderMap, Outgoing, Serialized};

    use super::*;
    use crate::{KinesisBroker, NoOp};

    /// Bytes the test already holds encoded: a serialized type publishes them as they are, so
    /// these checks stay about the headers rather than about a codec.
    #[derive(Outgoing, Serialized)]
    struct Payload(Vec<u8>);

    fn payload() -> Payload {
        Payload(b"payload".to_vec())
    }

    async fn connected() -> ConnectedKinesisBroker {
        KinesisBroker::new()
            .connect_in_process()
            .await
            .expect("the broker connects in process")
    }

    #[tokio::test]
    async fn the_step_carries_the_key_through_the_publish_builder() {
        let broker = connected().await;
        broker
            .publisher()
            .message(&payload())
            .to("jobs")
            .partition_key("tenant-acme")
            .publish()
            .await
            .expect("the publish succeeds");

        let published = broker.published("jobs");
        assert_eq!(published.len(), 1);
        assert_eq!(
            published[0].headers().get_str(PARTITION_KEY_HEADER),
            Some("tenant-acme")
        );
    }

    /// The step is the call's own answer, so it beats the header spelling of the same answer.
    #[tokio::test]
    async fn the_step_wins_over_a_key_the_call_site_wrote_by_hand() {
        let broker = connected().await;
        let mut headers = HeaderMap::new();
        headers.insert(PARTITION_KEY_HEADER, "written-by-hand");
        broker
            .publisher()
            .message(&payload())
            .to("jobs")
            .with_headers(headers)
            .partition_key("named-by-the-step")
            .publish()
            .await
            .expect("the publish succeeds");

        let published = broker.published("jobs");
        assert_eq!(
            published[0].headers().get_str(PARTITION_KEY_HEADER),
            Some("named-by-the-step")
        );
    }

    #[tokio::test]
    async fn the_steps_key_survives_a_call_that_names_other_headers() {
        let broker = connected().await;
        let mut headers = HeaderMap::new();
        headers.insert("x-tenant", "acme");
        broker
            .publisher()
            .message(&payload())
            .to("jobs")
            .with_headers(headers)
            .partition_key("named-by-the-step")
            .publish()
            .await
            .expect("the publish succeeds");

        let published = broker.published("jobs");
        assert_eq!(
            published[0].headers().get_str(PARTITION_KEY_HEADER),
            Some("named-by-the-step")
        );
        assert_eq!(published[0].headers().get_str("x-tenant"), Some("acme"));
    }

    /// The portable spelling stays: a message that arrives carrying the header - from another
    /// broker, or from a caller that writes headers by hand - keeps the key it carries.
    #[tokio::test]
    async fn a_publish_without_a_step_keeps_the_header_route() {
        let broker = connected().await;
        let mut headers = HeaderMap::new();
        headers.insert(PARTITION_KEY_HEADER, "by-hand");
        broker
            .publisher()
            .message(&raw(b"payload"))
            .to("jobs")
            .with_headers(headers)
            .publish()
            .await
            .expect("the publish succeeds");

        let published = broker.published("jobs");
        assert_eq!(
            published[0].headers().get_str(PARTITION_KEY_HEADER),
            Some("by-hand")
        );
    }

    /// A record cannot go out without a key, so the bottom of the ladder is a key that spreads
    /// the records rather than no key at all.
    #[tokio::test]
    async fn a_record_no_one_named_a_key_for_still_gets_one() {
        let broker = connected().await;
        broker
            .publisher()
            .message(&payload())
            .to("jobs")
            .publish()
            .await
            .expect("the publish succeeds");

        let published = broker.published("jobs");
        let key = published[0]
            .headers()
            .get_str(PARTITION_KEY_HEADER)
            .expect("the record carries a partition key");
        assert!(
            key.starts_with("rs-"),
            "expected the spreading fallback key, got {key:?}",
        );
    }

    /// The mount site's key is a default, not an override: it applies to every record that names
    /// none, and steps aside for one that does. The policy is the production one, paired against
    /// the broker connected in process - the same type a routes file names.
    #[tokio::test]
    async fn the_mount_sites_key_applies_until_a_publish_names_its_own() {
        let broker = connected().await;
        let publisher = KinesisPublish::default()
            .partition_key("named-on-the-mount")
            .pair(&broker)
            .await
            .expect("the policy pairs with the connected broker");

        publisher
            .message(&payload())
            .to("jobs")
            .publish()
            .await
            .expect("the publish succeeds");
        publisher
            .message(&payload())
            .to("jobs")
            .partition_key("named-on-the-call")
            .publish()
            .await
            .expect("the publish succeeds");

        let records = broker.published("jobs");
        assert_eq!(
            records[0].headers().get_str(PARTITION_KEY_HEADER),
            Some("named-on-the-mount")
        );
        assert_eq!(
            records[1].headers().get_str(PARTITION_KEY_HEADER),
            Some("named-on-the-call")
        );
    }

    /// A header the envelope has no place for fails the publish, and the error names the header
    /// and the stream, so the service that wrote it can tell which record and which header.
    #[tokio::test]
    async fn a_header_without_a_place_in_the_envelope_fails_naming_it_and_the_stream() {
        let broker = KinesisBroker::new()
            .envelope(NoOp)
            .connect_in_process()
            .await
            .expect("the broker connects in process");
        let mut headers = HeaderMap::new();
        headers.insert(PARTITION_KEY_HEADER, "travels-natively");
        headers.insert("x-tenant", "acme");

        let refused = broker
            .publisher()
            .message(&raw(b"payload"))
            .to("jobs")
            .with_headers(headers)
            .publish()
            .await;

        let Err(PublishError::Publish { source: err, .. }) = refused else {
            panic!("a header the envelope has no place for was published");
        };
        assert_eq!(
            err.to_string(),
            "kinesis record for 'jobs' does not fit its envelope: the envelope has no place for \
             header 'x-tenant'"
        );
        assert_eq!(broker.published("jobs").len(), 0, "nothing was written");
    }
}
