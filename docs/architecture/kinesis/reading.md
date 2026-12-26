---
title: Reading
sidebar_position: 2
description: "A consumer reads a shard with an iterator: GetShardIterator places it on the shard's log, and every GetRecords returns records and the next iterator."
---

import {Diagram} from '@site/src/components/Diagrams';

export const words = {
  "title": "The five iterator types placed on a shard's log, and the loop of GetRecords calls that reads from there",
  "text": "The diagram as text",
  "shard": "One shard, records in arrival order",
  "next": "next",
  "horizon": ["TRIM_", "HORIZON"],
  "timestamp": ["AT_", "TIMESTAMP"],
  "atSequence": ["AT_", "SEQUENCE_", "NUMBER"],
  "afterSequence": ["AFTER_", "SEQUENCE_", "NUMBER"],
  "latest": ["LATEST"],
  "getIterator": ["GetShardIterator", "shard, iterator type, position"],
  "getRecords": ["GetRecords", "iterator, limit 1000 or the batch size"],
  "answer": ["Records and NextShardIterator:", "the iterator of the next read;", "none at the end of a closed shard"],
  "expiry": ["An iterator expires 5 minutes after it was issued.", "An empty read waits poll_interval, 1 s by default"],
  "type": "an iterator type",
  "iterator": "an iterator"
};

# Reading

A consumer reads a shard with an iterator: `GetShardIterator` places it on the shard's log, and
every `GetRecords` returns records and the next iterator.

<Diagram name="iterator" words={words} />

The iterator type says where the first read starts. `TRIM_HORIZON` starts at the oldest record the
shard still holds. `LATEST` starts after the newest one, so the reader sees only what arrives next.
`AT_TIMESTAMP` starts at the first record that arrived at or after a time, by its arrival
timestamp. `AT_SEQUENCE_NUMBER` starts at one record, and `AFTER_SEQUENCE_NUMBER` right after it.

Each [`KinesisPosition`](api:ruststream_kinesis::KinesisPosition) is one of those types:
`horizon()`, `latest()`, `timestamp(ms)` and `sequence(shard, seq)`, which names one record of one
shard. A stored checkpoint opens the shard after the record it names. A shard with no checkpoint
opens at `LATEST`, unless `start_at(..)` names another position. `start_at(..)` applies at
startup, to the shards this instance takes when the subscription opens, ahead of their checkpoints.
A position in the past also reads the closed shards, each to its end before its children, and a
child keeps its lease while it waits for its parents and then opens at the position. A finished
shard is read again only when this instance took all of its children too: otherwise another
instance may be reading a child, and the parent's older records would follow its newer ones.
A reader started
later, for a child shard or for a shard taken over from another instance, resumes from the
checkpoint. Without a checkpoint it opens `AT_SEQUENCE_NUMBER` of the first record the shard's
last reading read: each reading records that record in the shard's lease row before it hands the
record out, so an instance that takes the shard over redelivers what the previous owner read and
skips nothing. A child shard nobody has read opens at `TRIM_HORIZON`.

A `GetRecords` call returns up to 10,000 records or 10 MB. The crate asks for 1,000, or for the
batch size of a batch subscription. Every answer carries the next iterator, and the reader uses it
for its next call. An answer with no records makes the reader wait the descriptor's
[`poll_interval`](api:ruststream_kinesis::KinesisStream::poll_interval), one second by default,
before it reads again. That keeps the reader inside the five reads a second its shard allows.

An iterator expires five minutes after it was issued. A reader whose iterator expired fetches a new
one at the first record it handed out that has not settled. With no such record, and whenever a
reader starts again after a failure, it goes on from the checkpoint. After a seek or `start_at(..)`
the checkpoint counts only once this reading has written it or another instance has moved it; until
then the reader goes back to where it started. It never reopens at `LATEST` past a record it read.
A throttled read waits one poll interval and tries again with
the same iterator. Any other failed read is reported on the subscription's stream, and the reader
waits a second and retries its iterator, which is still good. After eleven failures in a row the
reader stops and releases its lease; the subscription takes the shard again when it next lists the
shards, and the new reader starts where the old one did.

[`KinesisStream`](api:ruststream_kinesis::KinesisStream) reads with the stream's shared throughput,
the five reads a second every consumer of a shard shares. A record that a producer aggregated with the Kinesis Producer Library is
reported as [`KinesisError::AggregatedRecord`](api:ruststream_kinesis::KinesisError::AggregatedRecord)
and is not handed to a handler.

## The fan-out reader

[`KinesisFanOut`](api:ruststream_kinesis::KinesisFanOut) reads a shard as a registered enhanced fan-out consumer, which has a dedicated 2 MB a second per shard.
The service pushes records over one `SubscribeToShard` per shard instead of the reader asking for them.
Shard discovery, leases, checkpoints and the order of a split's children are the ones above.

A subscription ends after five minutes at most, and the reader opens the next one right after the last continuation sequence number it received.
A transport error or an error event ends the subscription too, and the reader opens a new one the same way.

```mermaid
sequenceDiagram
    participant R as Reader
    participant K as Kinesis
    R->>K: SubscribeToShard(consumer, position)
    K-->>R: event: records, continuation sequence number
    K-->>R: event: records, continuation sequence number
    Note over K: five minutes pass, or an error
    K-->>R: subscription ends
    R->>R: wait out the five seconds
    R->>K: SubscribeToShard(consumer, after the continuation)
```

The service refuses a second subscription of one consumer to one shard within five seconds of the last one, so the reader waits that time out before it subscribes again.
A seek ends the subscription and opens a new one, so it can take up to five seconds to land.
A `LimitExceeded` answer makes the reader wait a second.
A stream or a consumer deleted while the reader runs is reported on the subscription, and the shard's lease is released.

The next event is read only when every record of the previous one is in the bounded delivery channel, which holds 64.
Unread bytes stay in the HTTP/2 stream window of 2 MiB, and the lease is renewed while the reader waits.
Each fan-out subscription reads through an SDK client with a connection pool of its own.

The last event of a closed shard carries its `ChildShards`.
The reader waits for the records of that event to settle and checkpoints `SHARD_END`.
The coordinator starts the children on its next listing, after their parents, as for a polling reader.

The consumer is registered at startup, when the subscription opens, and is never deregistered.

The model is Amazon Kinesis Data Streams' own
([`GetShardIterator`](https://docs.aws.amazon.com/kinesis/latest/APIReference/API_GetShardIterator.html),
[`GetRecords`](https://docs.aws.amazon.com/kinesis/latest/APIReference/API_GetRecords.html),
[enhanced fan-out](https://docs.aws.amazon.com/streams/latest/dev/enhanced-consumers.html),
[aggregation](https://github.com/awslabs/amazon-kinesis-producer/blob/master/aggregation-format.md)).
