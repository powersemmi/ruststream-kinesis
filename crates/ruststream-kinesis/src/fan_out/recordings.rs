//! Recorded `SubscribeToShard` and control-plane responses, replayed through the SDK's own
//! replay client, for the protocol cases a local stack does not reproduce.
//!
//! The responses here are synthetic: written from the service's documented wire format (an
//! event-stream frame per event, the JSON shapes of the API reference), not yet captured from AWS.
//! A capture replaces a builder's output one for one; the cases the reader is tested on stay the
//! same.

use aws_config::{BehaviorVersion, Region};
use aws_sdk_kinesis::config::Credentials;
use aws_smithy_eventstream::frame::write_message_to;
use aws_smithy_http_client::test_util::{ReplayEvent, StaticReplayClient};
use aws_smithy_types::body::SdkBody;
use aws_smithy_types::event_stream::{Header, HeaderValue, Message};
use aws_smithy_types::retry::RetryConfig;

/// A response of the JSON protocol, as the service answers a call.
pub(crate) fn json(status: u16, body: &str) -> ReplayEvent {
    ReplayEvent::new(
        http::Request::builder()
            .uri("https://kinesis.us-east-1.amazonaws.com/")
            .body(SdkBody::empty())
            .expect("a request builds"),
        http::Response::builder()
            .status(status)
            .header("content-type", "application/x-amz-json-1.1")
            .body(SdkBody::from(body.to_owned()))
            .expect("a response builds"),
    )
}

/// A client that answers from `replay`, without the SDK's own retries, so every response a
/// test lists is one call the code under test made.
pub(crate) fn replay_client(replay: StaticReplayClient) -> aws_sdk_kinesis::Client {
    let config = aws_sdk_kinesis::Config::builder()
        .behavior_version(BehaviorVersion::latest())
        .region(Region::new("us-east-1"))
        .credentials_provider(Credentials::new("test", "test", None, None, "test"))
        .retry_config(RetryConfig::disabled())
        .http_client(replay)
        .build();
    aws_sdk_kinesis::Client::from_conf(config)
}

/// The operations the client called, in order.
pub(crate) fn targets(replay: &StaticReplayClient) -> Vec<String> {
    replay
        .actual_requests()
        .map(|request| {
            request
                .headers()
                .get("x-amz-target")
                .unwrap_or_default()
                .trim_start_matches("Kinesis_20131202.")
                .to_owned()
        })
        .collect()
}

fn frame(headers: &[(&'static str, &'static str)], payload: String) -> Vec<u8> {
    let message = headers
        .iter()
        .fold(Message::new(payload), |message, (name, value)| {
            message.add_header(Header::new(*name, HeaderValue::String((*value).into())))
        });
    let mut bytes = Vec::new();
    write_message_to(&message, &mut bytes).expect("a frame encodes");
    bytes
}

/// One frame of a `SubscribeToShard` response.
pub(crate) enum Frame {
    /// A `SubscribeToShardEvent` carrying these records, with this continuation (`None` at
    /// the end of a closed shard, where the event names the children instead).
    Event(
        &'static [(&'static str, &'static str)],
        Option<&'static str>,
    ),
    /// An exception event of this type.
    Exception(&'static str),
}

/// A `SubscribeToShard` response streaming `frames` after the initial response, then ending
/// as the service ends a subscription.
pub(crate) fn subscription(frames: &[Frame]) -> ReplayEvent {
    ReplayEvent::new(
        http::Request::builder()
            .uri("https://kinesis.us-east-1.amazonaws.com/")
            .body(SdkBody::empty())
            .expect("a request builds"),
        subscribed(frames),
    )
}

/// As [`subscription`], for a client that is answered by a function.
pub(crate) fn subscribed(frames: &[Frame]) -> http::Response<SdkBody> {
    let mut body = frame(
        &[
            (":message-type", "event"),
            (":event-type", "initial-response"),
        ],
        "{}".to_owned(),
    );
    for each in frames {
        body.extend(match each {
            Frame::Event(records, continuation) => frame(
                &[
                    (":message-type", "event"),
                    (":event-type", "SubscribeToShardEvent"),
                    (":content-type", "application/json"),
                ],
                event_json(records, *continuation),
            ),
            Frame::Exception(kind) => frame(
                &[(":message-type", "exception"), (":exception-type", kind)],
                format!(r#"{{"message":"synthetic {kind}"}}"#),
            ),
        });
    }
    http::Response::builder()
        .status(200)
        .header("content-type", "application/vnd.amazon.eventstream")
        .body(SdkBody::from(body))
        .expect("a response builds")
}

fn event_json(records: &[(&str, &str)], continuation: Option<&str>) -> String {
    let records = records
        .iter()
        .map(|(sequence, data)| {
            format!(
                r#"{{"SequenceNumber":"{sequence}","ApproximateArrivalTimestamp":1700000000,"Data":"{}","PartitionKey":"k"}}"#,
                aws_smithy_types::base64::encode(data)
            )
        })
        .collect::<Vec<_>>()
        .join(",");
    continuation.map_or_else(
        || {
            format!(
                r#"{{"Records":[{records}],"ContinuationSequenceNumber":null,"MillisBehindLatest":0,"ChildShards":[{{"ShardId":"shardId-000000000001","ParentShards":["shardId-000000000000"],"HashKeyRange":{{"StartingHashKey":"0","EndingHashKey":"340282366920938463463374607431768211455"}}}}]}}"#
            )
        },
        |continuation| {
            format!(
                r#"{{"Records":[{records}],"ContinuationSequenceNumber":"{continuation}","MillisBehindLatest":0}}"#
            )
        },
    )
}

/// A call the service refused with `code`, as an error response of the JSON protocol.
pub(crate) fn refused(code: &str) -> ReplayEvent {
    json(
        400,
        &format!(r#"{{"__type":"{code}","message":"synthetic {code}"}}"#),
    )
}

/// The starting position of every `SubscribeToShard` the client sent, in order: the type, and the
/// sequence number after a space where the position names one.
pub(crate) fn starting_positions(replay: &StaticReplayClient) -> Vec<String> {
    replay
        .actual_requests()
        .filter(|request| {
            request
                .headers()
                .get("x-amz-target")
                .is_some_and(|target| target.ends_with("SubscribeToShard"))
        })
        .map(|request| {
            let body: serde_json::Value = serde_json::from_slice(
                request
                    .body()
                    .bytes()
                    .expect("a subscription has a body in memory"),
            )
            .expect("a subscription is a JSON document");
            let position = &body["StartingPosition"];
            let kind = position["Type"].as_str().expect("a position has a type");
            position["SequenceNumber"]
                .as_str()
                .map_or_else(|| kind.to_owned(), |sequence| format!("{kind} {sequence}"))
        })
        .collect()
}
