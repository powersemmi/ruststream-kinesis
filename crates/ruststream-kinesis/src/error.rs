//! The crate-level error type.

use std::error::Error as StdError;

use crate::envelope::EnvelopeError;

/// Errors returned by the Amazon Kinesis Data Streams broker.
///
/// One enum for the whole crate, variants by source, per the `RustStream` broker conventions.
/// The wrapped sources are boxed `std` errors formatted with their full cause chain, so the
/// public API does not leak the SDK's layered error types.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum KinesisError {
    /// A stream admin call (describe, create, shard listing) failed.
    #[error("kinesis stream error for '{stream}': {source}")]
    Stream {
        /// The stream the call was about.
        stream: String,
        /// The SDK's failure, with its cause chain.
        #[source]
        source: Box<dyn StdError + Send + Sync>,
    },

    /// Reading a shard failed permanently.
    #[error("kinesis read error on '{stream}' shard '{shard}': {source}")]
    Read {
        /// The stream the shard belongs to.
        stream: String,
        /// The shard the read targeted.
        shard: String,
        /// The SDK's failure, with its cause chain.
        #[source]
        source: Box<dyn StdError + Send + Sync>,
    },

    /// A delivered record is KPL-aggregated, which this crate does not deaggregate yet;
    /// failing loudly beats handing the handler an opaque protobuf blob.
    #[error("kinesis record on shard '{shard}' is KPL-aggregated (unsupported)")]
    AggregatedRecord {
        /// The shard the record arrived on.
        shard: String,
    },

    /// Writing a record failed.
    #[error("kinesis publish error to '{stream}': {source}")]
    Publish {
        /// The stream the record targeted.
        stream: String,
        /// The SDK's failure, with its cause chain.
        #[source]
        source: Box<dyn StdError + Send + Sync>,
    },

    /// The lease store failed.
    #[error("kinesis lease store error for stream '{stream}' shard '{shard}': {source}")]
    Lease {
        /// The stream the shard belongs to.
        stream: String,
        /// The shard whose lease was involved.
        shard: String,
        /// The store's failure.
        #[source]
        source: Box<dyn StdError + Send + Sync>,
    },

    /// The record's envelope could not write it: a header it has no place for, or a document
    /// its codec could not encode. Nothing was written.
    #[error("kinesis record for '{stream}' does not fit its envelope: {source}")]
    Envelope {
        /// The stream the record was published to.
        stream: String,
        /// What the envelope refused.
        #[source]
        source: EnvelopeError,
    },

    /// The enhanced fan-out consumer of a stream could not be had: it could not be described or
    /// registered, or it did not become active within a minute (a stream takes at most 20
    /// consumers, and at most five of them registering at once).
    #[error("kinesis consumer '{consumer}' of stream '{stream}': {source}")]
    Consumer {
        /// The stream the consumer reads.
        stream: String,
        /// The consumer's name.
        consumer: String,
        /// The service's answer, or what the wait last saw.
        #[source]
        source: Box<dyn StdError + Send + Sync>,
    },

    /// A publish through the default publisher to a stream that a subscription of this broker
    /// reads in an envelope of the service's own, on a broker with another envelope. The default
    /// publisher cannot write it: name it on the policy.
    #[error(
        "the subscription to '{stream}' reads the envelope `{envelope}`, which the default \
         publisher does not write on a broker with another envelope; name it on the policy with \
         `KinesisPublish::envelope`"
    )]
    Unrouted {
        /// The stream the message was published to.
        stream: String,
        /// The type of the envelope the subscription reads in.
        envelope: &'static str,
    },

    /// The handle is used before `connect` filled the shared connection, or after `shutdown`. A
    /// seek handle reports it after its subscription is dropped too.
    #[error("kinesis broker is not connected")]
    NotConnected,

    /// The broker already reads this stream.
    ///
    /// A broker leases and checkpoints a stream's shards under its one owner id, so a second
    /// subscription to the stream on the same broker would share those leases with the first and
    /// lose records. A service that reads one stream twice reads it through a second
    /// `KinesisBroker` with a lease store of its own.
    #[error(
        "kinesis broker already reads stream '{stream}': a second subscription would share its \
         shard leases and checkpoints; read the stream again through a second `KinesisBroker` \
         with a lease store of its own"
    )]
    AlreadySubscribed {
        /// The stream the refused subscription named.
        stream: String,
    },

    /// A stream descriptor is invalid.
    #[error("invalid kinesis descriptor: {0}")]
    Invalid(String),
}

/// Formats an SDK error with its full cause chain and boxes it.
pub(crate) fn sdk_err<E, R>(
    err: &aws_sdk_kinesis::error::SdkError<E, R>,
) -> Box<dyn StdError + Send + Sync>
where
    E: StdError + Send + Sync + 'static,
    R: std::fmt::Debug + Send + Sync + 'static,
{
    Box::from(aws_sdk_kinesis::error::DisplayErrorContext(err).to_string())
}
