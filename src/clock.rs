//! The time a client reads and waits on.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::{Duration, Instant};

/// What a [`crate::Client`] uses to read the time and to wait.
///
/// The wait of a request (the interval between requests, the backoff after a 5xx or a
/// communication error, the wait after a 429) goes through this trait, so that tests can
/// replace it with a clock that moves without waiting: [`SystemClock`] is the real one.
pub trait Clock: Send + Sync {
    /// The current monotonic time, used to tell how long ago the last request went out.
    fn now(&self) -> Instant;

    /// Waits for `duration`.
    ///
    /// The future is boxed so that the trait stays usable as `dyn Clock`, which the
    /// [`Client`](crate::Client) holds.
    fn sleep(&self, duration: Duration) -> Pin<Box<dyn Future<Output = ()> + Send + '_>>;
}

/// The real time: [`Instant::now`] and [`tokio::time::sleep`].
#[derive(Debug, Clone, Copy, Default)]
pub struct SystemClock;

impl SystemClock {
    /// A new system clock (it holds nothing).
    #[must_use]
    pub fn new() -> Self {
        Self
    }
}

impl Clock for SystemClock {
    fn now(&self) -> Instant {
        Instant::now()
    }

    fn sleep(&self, duration: Duration) -> Pin<Box<dyn Future<Output = ()> + Send + '_>> {
        Box::pin(async move {
            if !duration.is_zero() {
                tokio::time::sleep(duration).await;
            }
        })
    }
}

impl<T: Clock + ?Sized> Clock for Arc<T> {
    fn now(&self) -> Instant {
        (**self).now()
    }

    fn sleep(&self, duration: Duration) -> Pin<Box<dyn Future<Output = ()> + Send + '_>> {
        (**self).sleep(duration)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn the_system_clock_moves_forward() {
        let clock = SystemClock::new();
        let before = clock.now();
        clock.sleep(Duration::from_millis(2)).await;
        assert!(clock.now() >= before);
        let shared = Arc::new(SystemClock);
        shared.sleep(Duration::from_millis(2)).await;
        assert!(shared.now() >= before);
    }
}
