---
sidebar_position: 3
title: Envelope
description: "Headers ride the record's data in the layout of an envelope: the default RSK2 block, a codec document, no envelope at all, or a layout of the service's own."
---

import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';

# Envelope

Headers ride the record's data in the layout of an envelope: the default `RSK2` block, a codec document, no envelope at all, or a layout of the service's own.

A Kinesis record carries a data blob and a partition key and nothing else.
The partition key travels in the record's own [partition-key field](../publishing/keys.md) whatever the envelope.
The other headers travel in the data, in the layout of an [`Envelope`](api:ruststream_kinesis::envelope::Envelope).
The crate ships three:

| Envelope | The record's data | Read by |
|---|---|---|
| [`Rsk`](api:ruststream_kinesis::envelope::Rsk), the default | the payload, with a binary header block in front of it when there are headers | every release of this crate |
| [`Framed`](api:ruststream_kinesis::envelope::Framed) | one document of a RustStream codec: `headers` and `payload` | any consumer with a JSON, CBOR or msgpack library |
| [`NoOp`](api:ruststream_kinesis::envelope::NoOp), [without headers](without-headers.md) | the payload alone | any consumer |

The envelope is chosen the way a codec is, and the most specific choice wins.
[`KinesisBroker::envelope`](api:ruststream_kinesis::KinesisBroker::envelope) sets the broker's.
A subscription overrides it with `.envelope(..)` after the handler at the mount site, or on its [`KinesisStream`](api:ruststream_kinesis::KinesisStream) on the manual path.
A publish position overrides it on its policy: `Publish::default().envelope(..)`.
The choice is a type, so it costs nothing per record.

A publish position that names no envelope, and the default publisher, write a stream in the envelope the subscription of this broker reads it in, and any other stream in the broker's.
This covers what this process reads: a stream that another service reads in another envelope takes it from the policy.
This holds for [an envelope of your own](#an-envelope-of-your-own) too: a retry copy, a dead letter and a reply are written with the subscription's value of it, also where the broker has an envelope of the same type with another value.
[`broker.publisher()`](api:ruststream_kinesis::KinesisBroker::publisher) always writes the broker's envelope.

A delivery finds its payload when it is made and reads the headers only when something asks for them.
A handler that reads no header never reads the header block.

A record the envelope does not recognise is somebody else's payload: it reaches the handler whole, with no headers.
A record the envelope recognises but whose header block does not parse reaches the handler with its payload and no envelope headers, and the subscription logs it with the stream and the envelope.

A record aggregated by the Kinesis Producer Library packs many user records into one.
The subscription reports it as [`KinesisError::AggregatedRecord`](api:ruststream_kinesis::KinesisError::AggregatedRecord), which the runtime logs, and moves on: the record is never handed to a handler, and the shard's checkpoint moves past it.

## The default envelope

A record with no headers is the plain payload.
A payload that itself begins with `RSK2` or `RSK1` gets an envelope with an empty header block, so it reads back whole instead of being taken for one.
The block is the four bytes `RSK2`, a big-endian `u32` length of the block, then each header as a big-endian `u32` name length, the name, a big-endian `u32` value length and the value.
So a value comes back byte for byte.
Records written by earlier releases in the `RSK1` text envelope still read back with their headers.
A record without the magic, or whose header block does not parse, reads as a payload with no headers.

## A codec document

Every record is one document, with or without headers.
The payload follows the convention of the CloudEvents JSON format.
In JSON, a payload that is a JSON text rides `payload` as that value, byte for byte: `{"headers":{"event":"created"},"payload":{"id":7}}`.
Any other payload rides `payload_base64` as a standard base64 string: `{"headers":{"event":"created"},"payload_base64":"CAc="}`.
In CBOR and msgpack the payload is always a byte string in `payload`.
Header values are text, and a publish whose header value is not UTF-8 fails.
A document is a frame only with `headers` and exactly one of the two payload fields; any other record is somebody else's payload.

A JSON payload is read where it lies in the record.
A base64 payload and a CBOR or msgpack byte string are decoded into a buffer of the delivery's own: one allocation per record that the binary envelope does not make.
The generated AsyncAPI document reports the envelope and the media type of its document beside the broker, the subscription or the policy that names it.

## An envelope of your own

A layout another system already writes is an [`Envelope`](api:ruststream_kinesis::envelope::Envelope) of the service.
`seal` writes a record, `body` finds the payload in one, and `read_headers` reads its headers on the first request.
A layout with no room for headers sets `CARRIES_HEADERS` to `false`, and then behaves as [`NoOp`](without-headers.md) does.
An envelope that keeps only some headers must keep `x-ruststream-retry-count` too.
Kinesis counts no deliveries, so without that header a cap on retries never acts, for `retry` and `retry_after` alike.
Writing a stream that a subscription reads in such an envelope costs the default publisher one shared lock and one indirect call for each record.
What `seal` refuses is not written: the publish fails with the envelope's error.

## Testing

The harness's [`TestApp`](../testing/index.md) writes a record into a stream in the envelope its subscription reads it in, a service's own included, and into any other stream in the broker's.
It knows `KinesisBroker` in the default envelope and in `NoOp`, and in `Framed` over each codec whose feature the crate has on (`json`, `cbor`, `msgpack`).
A test of a broker in an envelope of the service's own registers that broker once: `ruststream::register_testable_broker!(KinesisBroker<TenantLine>);`.

## Example

### The default envelope

A payment's signature, raw bytes no text header could carry, travels in the envelope and reaches the handler unchanged.
The ledger entry grows with the signature, so a payment whose entry Kinesis refuses is retried at once and leaves for `payments.unrecorded` after four deliveries.

<Tabs groupId="api">
<TabItem value="macros" label="Macros">

```rust reference="examples/kinesis_context_envelope.rs#envelope"
```

</TabItem>
<TabItem value="manual" label="Manual">

```rust reference="examples/manual/kinesis_context_envelope.rs#envelope"
```

</TabItem>
</Tabs>

### A codec document

The order and its receipt both travel as JSON documents, the tenant header inside them.

<Tabs groupId="api">
<TabItem value="macros" label="Macros">

```rust reference="examples/kinesis_context_envelope_framed.rs#framed"
```

</TabItem>
<TabItem value="manual" label="Manual">

```rust reference="examples/manual/kinesis_context_envelope_framed.rs#framed"
```

</TabItem>
</Tabs>

### An envelope of your own

Here the layout is one `tenant=<name>` line in front of the payload.

<Tabs groupId="api">
<TabItem value="macros" label="Macros">

```rust reference="examples/kinesis_context_envelope_custom.rs#custom"
```

</TabItem>
<TabItem value="manual" label="Manual">

```rust reference="examples/manual/kinesis_context_envelope_custom.rs#custom"
```

</TabItem>
</Tabs>
