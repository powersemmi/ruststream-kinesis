---
sidebar_position: 2
title: KinesisFanOut
description: "KinesisFanOut describes a subscription as a registered enhanced fan-out consumer: records are pushed to it over SubscribeToShard, with its own read throughput."
---

import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';

# KinesisFanOut

[`KinesisFanOut`](api:ruststream_kinesis::KinesisFanOut) describes one subscription as a registered enhanced fan-out consumer: the service pushes records to it as they arrive, over `SubscribeToShard`, with read throughput of its own.

[`KinesisFanOut::new`](api:ruststream_kinesis::KinesisFanOut::new) takes the stream name and a [`ConsumerName`](api:ruststream_kinesis::ConsumerName).
[`create_if_missing`](./create-if-missing.md) and [`batch_wait`](./batches.md) are the optional settings, and an `envelope(..)` can be named as for [`KinesisStream`](./kinesis-stream.md).
The descriptor goes where a stream name goes: the first argument of `#[subscriber]`, or the first argument of [`subscriber(source, body)`](api:ruststream::runtime::subscriber) in the manual form.
`start_at(..)` wraps it as it wraps any descriptor, and `handler.envelope(NoOp)` is the same mount-site step.
The subscription's name is the stream, and the [AsyncAPI document](../asyncapi/channels.md) reports the channel under `x-ruststream-kinesis` with `stream`, `consumer`, `shardCount` (when the descriptor creates the stream) and `envelope` (when one is named).

## Example

The stream `orders` is read by two consumers of one service.
`bill` reads as `billing` from the tip, and `audit_order` reads as `audit` from the oldest record the stream holds, in raw records.
A broker reads a stream once, so each consumer has a broker of its own.

<Tabs groupId="api">
<TabItem value="macros" label="Macros">

```rust reference="examples/kinesis_subscriptions_fan_out.rs#descriptor"
```

</TabItem>
<TabItem value="manual" label="Manual">

```rust reference="examples/manual/kinesis_subscriptions_fan_out.rs#descriptor"
```

</TabItem>
</Tabs>

## When to choose it

Choose `KinesisFanOut` when several applications read one stream, or when latency matters.
A [`KinesisStream`](./kinesis-stream.md) subscription polls, and every polling consumer shares the five reads a second and the 2 MB a second of each shard.
A fan-out consumer has its own 2 MB a second per shard, so adding an application takes nothing from the others.
Records are pushed as they arrive instead of waiting for the next poll.

The reader holds one `SubscribeToShard` per shard.
The service ends it after at most five minutes, and the reader subscribes again right after the last sequence number it received.
A transport error or an error event does the same.
Reading, leases, ordering across a split and [settlement](../settlement/index.md) work as for `KinesisStream`; delivery is at-least-once.
Checkpoints are keyed by stream and shard, so a service that switches between the two forms resumes where it stopped.
One broker reads a stream through one subscription of either form; the second is refused at startup.

Each fan-out subscription reads through an SDK client with a connection pool of its own, so a slow handler never stalls publishing or the other subscriptions.
The next event is read only when every record of the previous one is in the delivery channel, and unread bytes wait in the HTTP/2 window.

## The price

AWS bills a registered consumer per shard-hour and per GB delivered, until the consumer is deregistered.
A stream takes at most 20 consumers.
The crate never deregisters one: every instance of a service shares its consumer, and a consumer holds no data.
Deregister a consumer you no longer need with `DeregisterStreamConsumer`, or the bill continues.

## Registration and permissions

The consumer is looked up when the subscription opens at startup.
An active consumer is used as it is, which also covers a consumer that infrastructure created.
A consumer that is being created is waited for.
A consumer that is being deleted is waited for until it is gone, then registered again.
A missing consumer is registered and then waited for.
When two instances register the same name together, the one that loses uses the consumer the other created.
Every wait polls once a second and gives up after a minute with a [`KinesisError::Consumer`](api:ruststream_kinesis::KinesisError::Consumer) that names the stream and the consumer.

The service's credentials need `kinesis:DescribeStreamConsumer` and `kinesis:SubscribeToShard`.
Registering also needs `kinesis:RegisterStreamConsumer`.

A [`ConsumerName`](api:ruststream_kinesis::ConsumerName) is 1 to 128 characters of letters, digits, `_`, `.` and `-`.
Any other name stops the service at startup with a [`KinesisError::Invalid`](api:ruststream_kinesis::KinesisError::Invalid), before any request.
A stream or a consumer deleted while the service runs is reported on the subscription, and the shard's lease is released.

## Seeking

The service refuses a second subscription of one consumer to one shard within five seconds of the previous one.
The reader waits that time out, so a [seek](../positions/seek.md) on a fan-out subscription can take up to five seconds to land.
A throttled subscription waits a second and tries again.

## In process

Under [`TestApp`](api:ruststream::testing::TestApp) the subscription opens on the same per-stream log as `KinesisStream`.
The consumer exists and needs no registration, a bad consumer name is refused as in production, and positions and seeks behave as for `KinesisStream`.
