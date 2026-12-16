//! The consumer a fan-out subscription reads as: described first, registered when missing, and
//! waited for until it is active.
//!
//! Every instance of a service shares one consumer, so the subscription never deregisters it, and
//! a consumer the infrastructure created is used as it is: describing it needs only
//! `kinesis:DescribeStreamConsumer`, and only a missing one needs `kinesis:RegisterStreamConsumer`.

use std::time::Duration;

use aws_sdk_kinesis::Client;
use aws_sdk_kinesis::operation::describe_stream_consumer::DescribeStreamConsumerError;
use aws_sdk_kinesis::operation::register_stream_consumer::RegisterStreamConsumerError;
use aws_sdk_kinesis::types::ConsumerStatus;
use tokio::time::Instant;

use super::ConsumerName;
use crate::error::{KinesisError, sdk_err};

/// How long a subscription waits for its consumer to become active.
const WAIT: Duration = Duration::from_mins(1);
/// The pause between two descriptions: well inside the 20 calls per second per stream the service
/// allows `DescribeStreamConsumer`.
const POLL: Duration = Duration::from_secs(1);

/// What one round of describing or registering learned.
enum Step {
    /// The consumer is active under this ARN.
    Active(String),
    /// Not active yet; describe again after the pause, for the reason given.
    Wait(String),
    /// Another instance registered it first; describe it again at once.
    Raced,
}

/// The ARN of `consumer` on the stream, registering the consumer when the stream lacks it.
///
/// # Errors
///
/// [`KinesisError::Consumer`] naming the stream and the consumer when the service refuses a call
/// for a reason waiting does not cure, or when the consumer is not active within a minute.
pub(super) async fn ensure(
    client: &Client,
    stream: &str,
    stream_arn: &str,
    consumer: &ConsumerName,
) -> Result<String, KinesisError> {
    let failed = |source: Box<dyn std::error::Error + Send + Sync>| KinesisError::Consumer {
        stream: stream.to_owned(),
        consumer: consumer.as_str().to_owned(),
        source,
    };
    let deadline = Instant::now() + WAIT;
    loop {
        let pause = match step(client, stream_arn, consumer).await.map_err(failed)? {
            Step::Active(arn) => return Ok(arn),
            Step::Raced => Duration::ZERO,
            Step::Wait(reason) => {
                if Instant::now() + POLL > deadline {
                    return Err(failed(Box::from(format!(
                        "not active after a minute ({reason}); a stream takes at most 20 \
                         consumers"
                    ))));
                }
                POLL
            }
        };
        tokio::time::sleep(pause).await;
    }
}

/// Describes the consumer once, and registers it when it is missing.
async fn step(
    client: &Client,
    stream_arn: &str,
    consumer: &ConsumerName,
) -> Result<Step, Box<dyn std::error::Error + Send + Sync>> {
    let described = client
        .describe_stream_consumer()
        .stream_arn(stream_arn)
        .consumer_name(consumer.as_str())
        .send()
        .await;
    let err = match described {
        Ok(output) => {
            let Some(description) = output.consumer_description() else {
                return Ok(Step::Wait("the service described no consumer".into()));
            };
            return Ok(match description.consumer_status() {
                ConsumerStatus::Active => Step::Active(description.consumer_arn().to_owned()),
                ConsumerStatus::Deleting => Step::Wait("the consumer is being deleted".into()),
                status => Step::Wait(format!("the consumer is {}", status.as_str())),
            });
        }
        Err(err) => err,
    };
    let Some(service) = err.as_service_error() else {
        return Err(sdk_err(&err));
    };
    if service.is_limit_exceeded_exception() {
        return Ok(Step::Wait(describe_refused(service)));
    }
    if !service.is_resource_not_found_exception() {
        return Err(sdk_err(&err));
    }
    let registered = client
        .register_stream_consumer()
        .stream_arn(stream_arn)
        .consumer_name(consumer.as_str())
        .send()
        .await;
    match registered {
        Ok(output) => Ok(match output.consumer() {
            Some(registered) if registered.consumer_status() == &ConsumerStatus::Active => {
                Step::Active(registered.consumer_arn().to_owned())
            }
            _ => Step::Wait("the consumer is CREATING".into()),
        }),
        Err(err) => match err.as_service_error() {
            Some(service) if service.is_resource_in_use_exception() => Ok(Step::Raced),
            // More than five consumers of the stream are registering at once.
            Some(service) if service.is_limit_exceeded_exception() => {
                Ok(Step::Wait(register_refused(service)))
            }
            _ => Err(sdk_err(&err)),
        },
    }
}

fn describe_refused(err: &DescribeStreamConsumerError) -> String {
    format!("the service throttled the description: {err}")
}

fn register_refused(err: &RegisterStreamConsumerError) -> String {
    format!("the service refused the registration for now: {err}")
}

#[cfg(test)]
mod tests {
    use aws_smithy_http_client::test_util::{ReplayEvent, StaticReplayClient};

    use super::*;
    use crate::fan_out::recordings::{json, refused, replay_client, targets};

    const STREAM_ARN: &str = "arn:aws:kinesis:us-east-1:000000000000:stream/orders";
    const CONSUMER_ARN: &str =
        "arn:aws:kinesis:us-east-1:000000000000:stream/orders/consumer/billing:1700000000";

    fn described(status: &str) -> ReplayEvent {
        json(
            200,
            &format!(
                r#"{{"ConsumerDescription":{{"ConsumerName":"billing","ConsumerARN":"{CONSUMER_ARN}","ConsumerStatus":"{status}","ConsumerCreationTimestamp":1700000000,"StreamARN":"{STREAM_ARN}"}}}}"#
            ),
        )
    }

    fn registered(status: &str) -> ReplayEvent {
        json(
            200,
            &format!(
                r#"{{"Consumer":{{"ConsumerName":"billing","ConsumerARN":"{CONSUMER_ARN}","ConsumerStatus":"{status}","ConsumerCreationTimestamp":1700000000}}}}"#
            ),
        )
    }

    async fn ensure_with(replay: &StaticReplayClient) -> Result<String, KinesisError> {
        ensure(
            &replay_client(replay.clone()),
            "orders",
            STREAM_ARN,
            &ConsumerName::new("billing"),
        )
        .await
    }

    #[tokio::test(start_paused = true)]
    async fn an_active_consumer_is_used_as_it_is() {
        let replay = StaticReplayClient::new(vec![described("ACTIVE")]);
        assert_eq!(
            ensure_with(&replay).await.ok().as_deref(),
            Some(CONSUMER_ARN)
        );
        assert_eq!(targets(&replay), ["DescribeStreamConsumer"]);
    }

    #[tokio::test(start_paused = true)]
    async fn a_missing_consumer_is_registered_and_waited_for() {
        let replay = StaticReplayClient::new(vec![
            refused("ResourceNotFoundException"),
            registered("CREATING"),
            described("CREATING"),
            described("ACTIVE"),
        ]);
        let started = Instant::now();
        assert_eq!(
            ensure_with(&replay).await.ok().as_deref(),
            Some(CONSUMER_ARN)
        );
        assert_eq!(
            targets(&replay),
            [
                "DescribeStreamConsumer",
                "RegisterStreamConsumer",
                "DescribeStreamConsumer",
                "DescribeStreamConsumer",
            ]
        );
        assert_eq!(started.elapsed(), 2 * POLL, "one description a second");
    }

    #[tokio::test(start_paused = true)]
    async fn a_deleting_consumer_is_registered_again_once_it_is_gone() {
        let replay = StaticReplayClient::new(vec![
            described("DELETING"),
            refused("ResourceNotFoundException"),
            registered("CREATING"),
            described("ACTIVE"),
        ]);
        assert_eq!(
            ensure_with(&replay).await.ok().as_deref(),
            Some(CONSUMER_ARN)
        );
        assert_eq!(
            targets(&replay),
            [
                "DescribeStreamConsumer",
                "DescribeStreamConsumer",
                "RegisterStreamConsumer",
                "DescribeStreamConsumer",
            ]
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_registration_another_instance_won_is_described_again_at_once() {
        let replay = StaticReplayClient::new(vec![
            refused("ResourceNotFoundException"),
            refused("ResourceInUseException"),
            described("ACTIVE"),
        ]);
        let started = Instant::now();
        assert_eq!(
            ensure_with(&replay).await.ok().as_deref(),
            Some(CONSUMER_ARN)
        );
        assert_eq!(started.elapsed(), Duration::ZERO);
    }

    #[tokio::test(start_paused = true)]
    async fn too_many_consumers_registering_at_once_is_retried() {
        let replay = StaticReplayClient::new(vec![
            refused("ResourceNotFoundException"),
            refused("LimitExceededException"),
            refused("ResourceNotFoundException"),
            registered("ACTIVE"),
        ]);
        assert_eq!(
            ensure_with(&replay).await.ok().as_deref(),
            Some(CONSUMER_ARN)
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_consumer_that_never_activates_fails_after_a_minute_naming_both() {
        let mut events = vec![refused("ResourceNotFoundException"), registered("CREATING")];
        events.extend((0..100).map(|_| described("CREATING")));
        let replay = StaticReplayClient::new(events);
        let started = Instant::now();
        let err = ensure_with(&replay).await.expect_err("the wait gives up");
        assert!(started.elapsed() <= WAIT, "{:?}", started.elapsed());
        assert!(
            started.elapsed() >= WAIT.saturating_sub(POLL),
            "{:?}",
            started.elapsed()
        );
        let message = err.to_string();
        assert!(matches!(err, KinesisError::Consumer { .. }), "{message}");
        assert!(
            message.contains("orders") && message.contains("billing"),
            "{message}"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_refusal_waiting_does_not_cure_fails_at_once() {
        let replay = StaticReplayClient::new(vec![refused("AccessDeniedException")]);
        let err = ensure_with(&replay).await.expect_err("access is denied");
        assert!(matches!(err, KinesisError::Consumer { .. }), "{err}");
        assert_eq!(targets(&replay), ["DescribeStreamConsumer"]);
    }
}
