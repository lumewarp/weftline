use std::future::Future;
use std::time::Duration;

use tokio::time::{Instant, sleep};

/// Polls `probe` until it yields `Some`, or panics with a message naming
/// `what` after `timeout`.
///
/// Tests use this instead of sleeping a fixed amount of time so that a slow
/// machine cannot make them flaky and a broken fake cannot make them hang.
pub async fn wait_until<T, F, Fut>(timeout: Duration, what: impl Into<String>, mut probe: F) -> T
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Option<T>>,
{
    let what = what.into();
    let deadline = Instant::now() + timeout;
    loop {
        if let Some(value) = probe().await {
            return value;
        }
        let now = Instant::now();
        if now >= deadline {
            panic!("timed out after {timeout:?} waiting for {what}");
        }
        sleep((deadline - now).min(Duration::from_millis(10))).await;
    }
}
