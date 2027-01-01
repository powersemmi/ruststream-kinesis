//! The integration suite, one test binary: each file under `tests/` is a module of it.

mod live;

mod asyncapi_kinesis;
mod conformance_kinesis;
// The round trips run every built-in envelope, `Framed` over JSON and CBOR included.
#[cfg(all(feature = "json", feature = "cbor"))]
mod envelope_kinesis;
mod fan_out_kinesis;
mod harness_kinesis;
mod in_process_kinesis;
mod integration_kinesis;
mod leases_kinesis;
mod positions_kinesis;
mod prelude_kinesis;
mod runtimes_kinesis;
mod seek_waits_kinesis;
mod shards_kinesis;
mod split_instances_kinesis;
mod split_start_kinesis;
mod streams_kinesis;
mod tip_kinesis;

/// Bytes a case already holds encoded, published as they are.
#[derive(ruststream::Outgoing, ruststream::Serialized)]
struct Raw(Vec<u8>);
