//! The integration suite, one test binary: each file under `tests/` is a module of it.

mod live;
#[path = "../src/raw_message.rs"]
mod raw_message;

mod asyncapi_kinesis;
mod batch_wait_kinesis;
mod conformance_kinesis;
// The round trips run every built-in envelope, `Framed` over JSON and CBOR included.
#[cfg(all(feature = "json", feature = "cbor"))]
mod envelope_kinesis;
mod fan_out_kinesis;
mod harness_kinesis;
mod in_process_kinesis;
mod integration_kinesis;
mod leases_kinesis;
mod noop;
mod own_envelope_kinesis;
mod positions_kinesis;
mod prelude_kinesis;
mod runtimes_kinesis;
mod seek_waits_kinesis;
mod shards_kinesis;
mod split_instances_kinesis;
mod split_start_kinesis;
mod streams_kinesis;
mod tip_kinesis;
