//! The retry policy of a client.

use http::HeaderMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

/// How often and how long the client waits before it sends a request again.
///
/// The policy belongs to the [`crate::Client`] that holds it: a rule in its `Rules` carries it,
/// `client.rules_mut()` changes it, and the change is used by the very next request.
///
/// **The default waits for nothing**: every duration is zero, so a request goes out as soon
/// as it is made, a 5xx or a communication error is sent again at once, and a 429 is an
/// error at once (no `Retry-After` is waited out). A caller that wants the API to be spared
/// sets the waits it wants — `client.rules_mut().fallback_mut().retry.rate_limit_wait = ..`.
///
/// Two kinds of waiting are told apart:
///
/// * a 429 (too many requests): the `Retry-After` header when the answer has one (plus
///   [`retry_after_margin`](Self::retry_after_margin), because the request must not come a
///   moment too soon), otherwise [`rate_limit_wait`](Self::rate_limit_wait). At most
///   [`rate_limit_tries`](Self::rate_limit_tries) waits in a row (five by default), and a
///   [`rate_limit_wait`](Self::rate_limit_wait) of zero (the default) makes a 429 an error
///   at once, however many waits are allowed.
/// * a 5xx or a communication error: an exponential backoff from
///   [`base_delay`](Self::base_delay) up to [`max_delay`](Self::max_delay), with jitter
///   when [`jitter`](Self::jitter) is on, at most [`max_attempts`](Self::max_attempts)
///   attempts in all. With a [`base_delay`](Self::base_delay) of zero (the default) the
///   attempts follow each other without a pause.
#[derive(Debug, Clone, PartialEq)]
pub struct RetryPolicy {
    /// How many attempts a 5xx or a communication error gets in all (1 = no retry).
    pub max_attempts: u32,
    /// The wait before the first retry of a 5xx or a communication error.
    pub base_delay: Duration,
    /// The longest wait between two attempts, whatever the backoff and the jitter work out to.
    pub max_delay: Duration,
    /// What each further wait is multiplied by (`2.0`: 500 ms, 1 s, 2 s, ...).
    pub multiplier: f64,
    /// Whether the backoff is jittered: each wait lands between half of it and all of it.
    pub jitter: bool,
    /// The wait after a 429 that has no `Retry-After` header. Zero: a 429 is an error at once.
    pub rate_limit_wait: Duration,
    /// How many times in a row a 429 is waited out before it is given up on.
    pub rate_limit_tries: u32,
    /// The margin added to what `Retry-After` says.
    pub retry_after_margin: Duration,
    /// The largest `Retry-After` that is believed; a bigger one is read as this.
    pub retry_after_max: Duration,
}

impl RetryPolicy {
    /// The same policy with every wait taken out: a request goes out as soon as it is
    /// made, a 5xx is sent again at once, and a 429 is an error at once.
    ///
    /// The client uses this for the URLs no [`crate::Rules`] rule names.
    #[must_use]
    pub fn without_waits(&self) -> Self {
        Self {
            base_delay: Duration::ZERO,
            max_delay: Duration::ZERO,
            jitter: false,
            rate_limit_wait: Duration::ZERO,
            retry_after_margin: Duration::ZERO,
            ..self.clone()
        }
    }
}

impl Default for RetryPolicy {
    fn default() -> Self {
        Self {
            max_attempts: 3,
            base_delay: Duration::ZERO,
            max_delay: Duration::ZERO,
            multiplier: 2.0,
            jitter: false,
            rate_limit_wait: Duration::ZERO,
            rate_limit_tries: 5,
            retry_after_margin: Duration::ZERO,
            retry_after_max: Duration::from_secs(86_400),
        }
    }
}

impl RetryPolicy {
    /// A policy with the default values.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// The wait before retry number `retry` (1 = the first retry) of a 5xx or a communication error.
    ///
    /// `base_delay * multiplier^(retry - 1)`, held under [`max_delay`](Self::max_delay) and,
    /// with [`jitter`](Self::jitter), between half of that and all of it.
    #[must_use]
    pub fn backoff(&self, retry: u32) -> Duration {
        let steps = retry.saturating_sub(1) as i32;
        let factor = self.multiplier.powi(steps);
        let seconds = self.base_delay.as_secs_f64() * factor;
        if seconds.is_nan() {
            return self.max_delay;
        }
        let capped = if self.max_delay.is_zero() {
            // A zero cap would swallow every delay; read it as "no cap" so that setting only
            // `base_delay` does what it says.
            seconds
        } else {
            seconds.min(self.max_delay.as_secs_f64())
        };
        let seconds = if self.jitter {
            capped * (0.5 + 0.5 * random_unit())
        } else {
            capped
        };
        Duration::from_secs_f64(seconds.max(0.0))
    }

    /// The wait `Retry-After` asks for: seconds, held under
    /// [`retry_after_max`](Self::retry_after_max), plus
    /// [`retry_after_margin`](Self::retry_after_margin).
    ///
    /// `None` when the answer has no such header or it is not a number of seconds (a date
    /// is not understood; the configured wait is used then).
    #[must_use]
    pub fn retry_after(&self, headers: &HeaderMap) -> Option<Duration> {
        let seconds: u64 = headers
            .get(http::header::RETRY_AFTER)?
            .to_str()
            .ok()?
            .trim()
            .parse()
            .ok()?;
        Some(Duration::from_secs(seconds).min(self.retry_after_max) + self.retry_after_margin)
    }
}

/// A number in `[0, 1)`, from a counter mixed with the clock (no random-number crate for this).
fn random_unit() -> f64 {
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let mut x = COUNTER.fetch_add(1, Ordering::Relaxed)
        ^ SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0x9E37_79B9_7F4A_7C15, |d| d.as_nanos() as u64);
    // xorshift64*
    x ^= x >> 12;
    x ^= x << 25;
    x ^= x >> 27;
    let x = x.wrapping_mul(0x2545_F491_4F6C_DD1D);
    (x >> 11) as f64 / (1u64 << 53) as f64
}

/// `1 h 0 min`-style text for a wait in the log.
pub(crate) fn describe_wait(wait: Duration) -> String {
    let total = wait.as_secs();
    match total {
        0..=119 => format!("{} s", total),
        120..=7199 => format!("{} min", total / 60),
        _ => format!("{:.1} h", total as f64 / 3600.0),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use http::header::HeaderValue;

    fn headers(value: &str) -> HeaderMap {
        let mut h = HeaderMap::new();
        h.insert(
            http::header::RETRY_AFTER,
            HeaderValue::from_str(value).unwrap(),
        );
        h
    }

    #[test]
    fn the_backoff_doubles_and_stops_at_the_maximum() {
        let policy = RetryPolicy {
            base_delay: Duration::from_millis(500),
            multiplier: 2.0,
            jitter: false,
            max_delay: Duration::from_secs(2),
            ..RetryPolicy::default()
        };
        assert_eq!(policy.backoff(1), Duration::from_millis(500));
        assert_eq!(policy.backoff(2), Duration::from_secs(1));
        assert_eq!(policy.backoff(3), Duration::from_secs(2));
        assert_eq!(
            policy.backoff(9),
            Duration::from_secs(2),
            "held at max_delay"
        );
    }

    #[test]
    fn a_zero_cap_does_not_swallow_the_backoff() {
        let policy = RetryPolicy {
            base_delay: Duration::from_millis(500),
            jitter: false,
            max_delay: Duration::ZERO,
            ..RetryPolicy::default()
        };
        assert_eq!(policy.backoff(1), Duration::from_millis(500));
        assert_eq!(policy.backoff(3), Duration::from_secs(2));
    }

    #[test]
    fn the_jitter_stays_between_half_and_all() {
        let policy = RetryPolicy {
            base_delay: Duration::from_secs(1),
            multiplier: 2.0,
            jitter: true,
            max_delay: Duration::from_secs(60),
            ..RetryPolicy::default()
        };
        for retry in 1..=8 {
            let full = policy.backoff(retry);
            let plain = RetryPolicy {
                jitter: false,
                ..policy.clone()
            }
            .backoff(retry);
            assert!(full >= plain / 2, "{full:?} of {plain:?}");
            assert!(full <= plain, "{full:?} of {plain:?}");
        }
    }

    #[test]
    fn retry_after_is_read_as_seconds_with_a_margin() {
        let policy = RetryPolicy {
            retry_after_margin: Duration::from_secs(5),
            retry_after_max: Duration::from_secs(86_400),
            ..RetryPolicy::default()
        };
        assert_eq!(policy.retry_after(&HeaderMap::new()), None);
        assert_eq!(
            policy.retry_after(&headers("225")),
            Some(Duration::from_secs(230))
        );
        assert_eq!(
            policy.retry_after(&headers("Wed, 21 Oct 2026 07:28:00 GMT")),
            None,
            "a date is not understood: the configured wait is used"
        );
        assert_eq!(
            policy.retry_after(&headers("99999999")),
            Some(Duration::from_secs(86_405)),
            "held at retry_after_max"
        );
        let tight = RetryPolicy {
            retry_after_margin: Duration::from_millis(250),
            retry_after_max: Duration::from_secs(3),
            ..RetryPolicy::default()
        };
        assert_eq!(
            tight.retry_after(&headers("10")),
            Some(Duration::from_millis(3250))
        );
    }

    #[test]
    fn waits_are_told_in_the_unit_that_reads_best() {
        assert_eq!(describe_wait(Duration::from_secs(30)), "30 s");
        assert_eq!(describe_wait(Duration::from_secs(1800)), "30 min");
        assert_eq!(describe_wait(Duration::from_secs(3600)), "60 min");
        assert_eq!(describe_wait(Duration::from_secs(10_800)), "3.0 h");
    }
}
