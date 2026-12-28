//! When a read from the tip was asked for, told by the service's clock.
//!
//! The tip names no place to come back to. The time it was asked for does, so a read that broke
//! before its first record reopens at that time. A time later than the service's clock would skip
//! records, so every error here goes towards an earlier one: a record read twice, never skipped.

use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use aws_sdk_kinesis::config::interceptors::BeforeDeserializationInterceptorContextRef;
use aws_sdk_kinesis::config::{ConfigBag, Intercept, RuntimeComponents};
use aws_sdk_kinesis::error::BoxError;
use aws_sdk_kinesis::primitives::{DateTime, DateTimeFormat};
use tokio::time::Instant;

/// How far behind the system clock a time is taken while no answer has carried the service's. The
/// service refuses a request signed more than five minutes off its own clock, so a system clock
/// that works at all is not further ahead than that.
const UNTOLD_MARGIN: Duration = Duration::from_mins(5);

/// The service's clock, as its answers to the shard listings tell it.
#[derive(Debug, Default)]
pub(crate) struct ServerClock {
    /// The service's time, in milliseconds, and when this process learnt it.
    told: Mutex<Option<(u64, Instant)>>,
}

impl ServerClock {
    /// The service's time now or a little before it, in whole seconds as milliseconds.
    pub(crate) fn now(&self) -> u64 {
        self.at(Instant::now())
    }

    /// The service's time at `then`, a moment of this process, or a little before it.
    pub(crate) fn at(&self, then: Instant) -> u64 {
        let told = *self.told.lock().expect("server clock mutex poisoned");
        let millis = match told {
            // The time told plus or minus what lies between here, so a system clock that jumps
            // does not move it.
            Some((server, at)) => server
                .saturating_add(millis(then.saturating_duration_since(at)))
                .saturating_sub(millis(at.saturating_duration_since(then))),
            None => millis(
                SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .unwrap_or_default()
                    .saturating_sub(then.elapsed())
                    .saturating_sub(UNTOLD_MARGIN),
            ),
        };
        millis - millis % 1000
    }

    /// Whether an answer has carried the service's time.
    pub(crate) fn is_told(&self) -> bool {
        self.told
            .lock()
            .expect("server clock mutex poisoned")
            .is_some()
    }

    /// Takes the `Date` header of an answer that has just arrived.
    ///
    /// The instant is taken after the answer is in, at or after the moment the service stamped
    /// it, so what passes from it is never more than what passed for the service. The header's
    /// whole seconds, and an instant that stands still while the machine sleeps, err the same way.
    /// A moment before the answer has no such guard against sleep, so one that matters later is
    /// turned into the service's time at the first answer after it.
    fn learn(&self, date: &str) {
        let Ok(date) = DateTime::from_str(date, DateTimeFormat::HttpDate) else {
            return;
        };
        if let Ok(seconds) = u64::try_from(date.secs()) {
            *self.told.lock().expect("server clock mutex poisoned") =
                Some((seconds.saturating_mul(1000), Instant::now()));
        }
    }

    /// Learns the clock from the answer to the call it is put on.
    pub(crate) fn listener(self: &Arc<Self>) -> Listener {
        Listener(Arc::clone(self))
    }
}

fn millis(duration: Duration) -> u64 {
    u64::try_from(duration.as_millis()).unwrap_or(u64::MAX)
}

/// Hands a call's `Date` header to a [`ServerClock`].
#[derive(Debug)]
pub(crate) struct Listener(Arc<ServerClock>);

impl Intercept for Listener {
    fn name(&self) -> &'static str {
        "ServerClockListener"
    }

    fn read_before_deserialization(
        &self,
        context: &BeforeDeserializationInterceptorContextRef<'_>,
        _components: &RuntimeComponents,
        _config: &mut ConfigBag,
    ) -> Result<(), BoxError> {
        if let Some(date) = context.response().headers().get("date") {
            self.0.learn(date);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use tokio::time::advance;

    use super::*;

    /// A time told in 2001 stays in 2001 however far off the system clock is, moves with what has
    /// passed since, and is rounded down to the second.
    #[tokio::test(start_paused = true)]
    async fn a_told_time_moves_with_the_time_passed_and_rounds_down() {
        let clock = ServerClock::default();
        clock.learn("Sun, 09 Sep 2001 01:46:40 GMT");
        assert_eq!(clock.now(), 1_000_000_000_000);
        advance(Duration::from_millis(2999)).await;
        assert_eq!(clock.now(), 1_000_000_002_000);
    }

    /// An answer without a readable date leaves what is known as it was.
    #[tokio::test(start_paused = true)]
    async fn an_unreadable_date_is_passed_over() {
        let clock = ServerClock::default();
        clock.learn("Sun, 09 Sep 2001 01:46:40 GMT");
        clock.learn("yesterday");
        assert_eq!(clock.now(), 1_000_000_000_000);
    }

    #[test]
    fn a_time_never_told_is_taken_behind_the_system_clock() {
        let system = || {
            millis(
                SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .expect("after 1970"),
            )
        };
        let margin = millis(UNTOLD_MARGIN);
        let before = system();
        let now = ServerClock::default().now();
        assert!(now <= system() - margin, "{now}");
        assert!(now + 1000 > before - margin, "{now}");
    }
}
