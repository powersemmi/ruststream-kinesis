---
sidebar_position: 4
title: Without headers
description: "NoOp is the envelope of a stream that holds the payload alone, and it changes what a retry, a cap, a dead letter and a reply do."
---

import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';

# Without headers

[`NoOp`](api:ruststream_kinesis::envelope::NoOp) is the envelope of a stream that holds the payload alone, and it changes what a retry, a cap, a dead letter and a reply do.

The record's data is the payload, byte for byte: what a Firehose delivery stream, a Lambda or a service in another language reads and writes.
A delivery carries the partition key, the [sequence number and the shard](headers.md) and no other header.
A publish that carries another header fails with [`KinesisError::Envelope`](api:ruststream_kinesis::KinesisError::Envelope), which names the header and the stream.
It is chosen the way any [envelope](envelope.md) is.
An [envelope of a service's own](envelope.md#an-envelope-of-your-own) that sets `CARRIES_HEADERS` to `false` behaves as `NoOp` does.

## Example

A browser SDK writes each click as a plain JSON record.

<Tabs groupId="api">
<TabItem value="macros" label="Macros">

```rust reference="examples/kinesis_context_envelope_noop.rs#noop"
```

</TabItem>
<TabItem value="manual" label="Manual">

```rust reference="examples/manual/kinesis_context_envelope_noop.rs#noop"
```

</TabItem>
</Tabs>

## Retries and dead letters

A [`retry_after`](../settlement/retry-after.md) copy goes back to the stream as the payload alone and is read again.
Each such copy logs a warning that it was sent without the delivery's headers.
A [`retry`](../settlement/index.md) with neither a cap nor a dead-letter stream holds the shard's checkpoint, as with any envelope.

[`max_attempts(1)`](../settlement/dead-letters.md), a `dead_letter(..)` on its own, and the two together allow one attempt.
The service starts, and with `.dead_letter("clicks.dead")` the first failure sends the payload, whole, to `clicks.dead`.
`max_attempts(1)` without a dead-letter stream checkpoints past that record.

## A cap above one does not start {/* #a-cap-above-one */}

A cap above one needs a count of the attempts, and on this stream nothing keeps one: Kinesis counts no deliveries, and a copy without headers carries no count back.
A service whose handler reads `refusal-orders` through `NoOp` with `.max_attempts(nonzero!(3u32))` does not start:

```text
ruststream: subscription failed: subscription `refusal-orders`: `max_attempts(3)` cannot be applied: nothing counts the attempts. The broker's count: this subscription does not declare that the broker counts its deliveries. The retry header: this subscription reads the payload alone, so a count on a copy never comes back to it. Subscribe in a mode in which the broker counts the deliveries itself, if the subscription has one, or read it in a format with headers, if the broker offers one; no publisher named with `.out_retry(..)` helps here. Or declare `max_attempts(1)`, which ends a message at its first failure and needs no count, or remove `.max_attempts(..)`
```

Kinesis has no mode in which it counts.
Declare `max_attempts(1)`, remove `.max_attempts(..)`, or read the stream in an envelope with headers, which its producers write too.

## The partition key of a copy {/* #partition-key-of-a-copy */}

A retry copy and a dead letter written in `NoOp` get a new partition key, or the one `.out_retry(..)` names, because the key of the delivery travels to a copy in a header.
Such a copy may land on another shard, it no longer keeps the order of the original's key, and `partition_key()` on the second delivery answers the new key.

## A stream another service reads

The default publisher knows how each subscription of this process reads its stream, and nothing about the other consumers.
A stream that another service reads in `NoOp` is written in the broker's envelope unless the publish policy names `NoOp`: `Publish::default().envelope(NoOp)`.

## A service that reads its own answers

Include the subscription that reads the stream before the handler that answers into it.
The broker learns how a stream is read when its subscription opens, and subscriptions open in the order they are included.
A reply sent before that is written in the broker's envelope.

## A reply under a publish layer

A service with a publish layer on the app and a subscription that reads `NoOp` starts.
A retry copy leaves without the layer's headers, and a warning says so.
A reply that a layer writes a header on is refused when it is sent: the log names the header and the stream, the reply is lost, and the delivery it answers is acknowledged.
Put the layer on a router of its own, with [`Router::publish_layer`](api:ruststream::runtime::Router::publish_layer), beside the handlers whose output it is meant for.
