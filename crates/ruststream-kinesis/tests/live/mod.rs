//! The gate the live suites share: when a run is supposed to reach a stack, a skip is a defect.
//!
//! A live test skips when `KINESIS_TEST_ENDPOINT` is unset, which is what keeps the suites usable
//! during development: `cargo test` on a laptop with no stack passes. The same skip in CI is a
//! lie, because the job stood a stack up first, and a suite that returns before its first
//! assertion reports `ok` exactly like one that ran. The live job therefore sets
//! `RUSTSTREAM_REQUIRE_LIVE`, and under that flag every skip becomes a failure naming what it
//! wanted.

use std::collections::BTreeSet;
use std::sync::Mutex;
use std::{mem, thread};

use aws_config::{BehaviorVersion, Region};
use aws_sdk_kinesis::operation::delete_stream::DeleteStreamError;
use tokio::runtime::Builder;

/// The variable a job sets to say it stood a stack up, so skipping past it is a defect.
pub(crate) const REQUIRE_LIVE: &str = "RUSTSTREAM_REQUIRE_LIVE";

/// Whether this run is required to reach a live stack.
fn required() -> bool {
    std::env::var(REQUIRE_LIVE).is_ok_and(|value| !value.is_empty())
}

/// The endpoint from `name`, or `None` to skip the test.
///
/// # Panics
///
/// Panics when [`REQUIRE_LIVE`] is set and `name` is not: a job that stood a stack up and then
/// lost its address is a broken job, and the tests behind it would have passed without running.
pub(crate) fn url(name: &str) -> Option<String> {
    match std::env::var(name) {
        Ok(value) if !value.is_empty() => Some(value),
        _ => {
            assert!(
                !required(),
                "{REQUIRE_LIVE} is set, so this suite must run, but {name} is unset or empty",
            );
            None
        }
    }
}

/// The streams a test made on the stand, deleted when it ends, a failed one too. A stream left
/// behind counts against the stand's shard limit, and past a hundred of them `LocalStack` finds no
/// stream for a consumer.
#[derive(Default)]
pub(crate) struct Streams(Mutex<BTreeSet<String>>);

impl Streams {
    /// Takes `name` to delete at the end, and hands it back.
    pub(crate) fn own<Name: Into<String>>(&self, name: Name) -> String {
        let name = name.into();
        self.0
            .lock()
            .expect("the names are not poisoned")
            .insert(name.clone());
        name
    }
}

impl Drop for Streams {
    fn drop(&mut self) {
        let names = mem::take(self.0.get_mut().expect("the names are not poisoned"));
        if names.is_empty() {
            return;
        }
        let Ok(endpoint) = std::env::var("KINESIS_TEST_ENDPOINT") else {
            return;
        };
        // A thread and a runtime of its own: `drop` cannot await, and the test's runtime may be
        // a single thread that is here.
        let deleted = thread::spawn(move || delete(&endpoint, names)).join();
        // A panic here during the test's own would abort the run and hide the failure.
        if deleted.is_err() {
            eprintln!("the test's streams stay on the stand");
        }
    }
}

/// Asks the stand to delete `names`, without waiting for them to go.
fn delete(endpoint: &str, names: BTreeSet<String>) {
    let runtime = Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("a runtime starts");
    runtime.block_on(async {
        let config = aws_config::defaults(BehaviorVersion::latest())
            .endpoint_url(endpoint)
            .region(Region::new("us-east-1"))
            .test_credentials()
            .load()
            .await;
        let client = aws_sdk_kinesis::Client::new(&config);
        for name in names {
            let answer = client
                .delete_stream()
                .stream_name(&name)
                .enforce_consumer_deletion(true)
                .send()
                .await;
            // A test that failed before it made the stream has nothing to delete.
            if let Err(err) = answer
                && !err
                    .as_service_error()
                    .is_some_and(DeleteStreamError::is_resource_not_found_exception)
            {
                eprintln!("the stream '{name}' stays on the stand: {err}");
            }
        }
    });
}
