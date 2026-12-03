//! The spacing between the requests of one client.

use std::time::Duration;

/// The least time the same [`crate::Client`] leaves between two requests.
///
/// The gap is measured from [`std::time::Instant`] of the request before and is waited
/// out right before the next request goes out (never as a fixed sleep after a request:
/// a slow request has already spent the interval). Requests of another client are not
/// waited for — the record is per client, so two clients in one process do not slow each
/// other down.
///
/// The default, a `min_interval` of zero, spaces nothing.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct RequestInterval {
    /// The least time between two requests of one client. Zero: no spacing.
    pub min_interval: Duration,
}

impl RequestInterval {
    /// An interval of `min_interval` (`Duration::ZERO`: no spacing).
    #[must_use]
    pub fn new(min_interval: Duration) -> Self {
        Self { min_interval }
    }

    /// Whether the interval spaces anything at all.
    #[must_use]
    pub fn is_enabled(&self) -> bool {
        !self.min_interval.is_zero()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_zero_interval_is_off() {
        let interval = RequestInterval::default();
        assert!(!interval.is_enabled());
        assert!(RequestInterval::new(Duration::from_millis(200)).is_enabled());
    }
}
