//! The table of the streams this broker reads: what the default publisher writes before and after a
//! subscription opens, after it ends, and on a stream that another envelope reads.

use ruststream::runtime::PublishExt;
use ruststream::testing::InProcess;
use ruststream::{BytesMut, HeaderMap, Outgoing, PublishPolicy, Publisher, Serialized};
use ruststream_kinesis::envelope::{
    Body, Envelope, EnvelopeError, EnvelopeHeaders, MalformedHeaders, Rsk,
};
use ruststream_kinesis::{ConnectedKinesisBroker, KinesisPublisher};

use super::*;

async fn connected() -> ConnectedKinesisBroker {
    KinesisBroker::new()
        .connect_in_process()
        .await
        .expect("the in-process broker connects")
}

async fn publisher(broker: &ConnectedKinesisBroker) -> KinesisPublisher {
    KinesisPublish::default()
        .pair(broker)
        .await
        .expect("the default policy pairs")
}

#[derive(Outgoing, Serialized)]
struct Raw(Vec<u8>);

async fn refused_for_headers<Env: Envelope>(
    publisher: &KinesisPublisher<Env>,
    stream: &str,
) -> bool {
    let mut headers = HeaderMap::new();
    headers.insert("x-tenant", "acme");
    publisher
        .message(&Raw(b"body".to_vec()))
        .to(stream)
        .with_headers(headers)
        .publish()
        .await
        .is_err()
}

#[tokio::test]
async fn a_publisher_paired_before_the_subscription_follows_it() {
    let broker = connected().await;
    let publisher = publisher(&broker).await;
    assert!(!refused_for_headers(&publisher, "jobs").await);
    assert!(publisher.carries_headers("jobs"));

    let subscriber = broker
        .subscribe_stream(KinesisStream::new("jobs").envelope(NoOp))
        .await
        .expect("the subscription opens");

    assert!(refused_for_headers(&publisher, "jobs").await);
    assert!(!publisher.carries_headers("jobs"));
    assert!(publisher.carries_headers("other"));
    drop(subscriber);
}

#[tokio::test]
async fn a_publisher_paired_after_the_subscription_follows_it() {
    let broker = connected().await;
    let subscriber = broker
        .subscribe_stream(KinesisStream::new("jobs").envelope(NoOp))
        .await
        .expect("the subscription opens");
    let publisher = publisher(&broker).await;

    assert!(refused_for_headers(&publisher, "jobs").await);
    assert!(!refused_for_headers(&publisher, "other").await);
    drop(subscriber);
}

#[tokio::test]
async fn a_policy_that_names_an_envelope_and_a_broker_publisher_keep_theirs() {
    let broker = connected().await;
    let _subscriber = broker
        .subscribe_stream(KinesisStream::new("jobs").envelope(NoOp))
        .await
        .expect("the subscription opens");

    let named = KinesisPublish::default()
        .envelope(Rsk)
        .pair(&broker)
        .await
        .expect("the policy pairs");
    assert!(!refused_for_headers(&named, "jobs").await);
    assert!(!refused_for_headers(&broker.publisher(), "jobs").await);
    assert!(broker.publisher().carries_headers("jobs"));
}

/// A retry copy waiting for its delay outlives the subscription, so the stream keeps its format
/// until it is opened again.
#[tokio::test]
async fn the_stream_keeps_its_envelope_after_the_subscription_ends() {
    let broker = connected().await;
    let publisher = publisher(&broker).await;
    let subscriber = broker
        .subscribe_stream(KinesisStream::new("jobs").envelope(NoOp))
        .await
        .expect("the subscription opens");
    drop(subscriber);
    assert!(refused_for_headers(&publisher, "jobs").await);

    let _reopened = broker
        .subscribe_stream(KinesisStream::new("jobs"))
        .await
        .expect("the stream opens again");
    assert!(!refused_for_headers(&publisher, "jobs").await);
}

#[tokio::test]
async fn a_refused_second_subscription_leaves_the_first_ones_envelope() {
    let broker = connected().await;
    let publisher = publisher(&broker).await;
    let _first = broker
        .subscribe_stream(KinesisStream::new("jobs").envelope(NoOp))
        .await
        .expect("the subscription opens");

    let second = broker.subscribe_stream(KinesisStream::new("jobs")).await;

    assert!(second.is_err());
    assert!(refused_for_headers(&publisher, "jobs").await);
}

/// An envelope of the service's own.
#[derive(Debug, Clone, Copy)]
struct Tagged;

impl Envelope for Tagged {
    const NAME: &'static str = "tagged";

    fn seal(
        &self,
        _headers: EnvelopeHeaders<'_>,
        payload: BytesMut,
    ) -> Result<Vec<u8>, EnvelopeError> {
        Ok(Vec::from(payload))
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

#[tokio::test]
async fn a_services_own_envelope_is_refused_naming_it_and_the_way_out() {
    let broker = connected().await;
    let publisher = publisher(&broker).await;
    let _subscriber = broker
        .subscribe_stream(KinesisStream::new("jobs").envelope(Tagged))
        .await
        .expect("the subscription opens");

    let refused = publisher
        .message(&Raw(b"body".to_vec()))
        .to("jobs")
        .publish()
        .await
        .expect_err("the default publisher has no type to write it with")
        .to_string();

    for words in ["jobs", "Tagged", "KinesisPublish::envelope"] {
        assert!(refused.contains(words), "no {words:?} in: {refused}");
    }
}
