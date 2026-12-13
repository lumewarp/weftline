//! Retry classification, `Retry-After` parsing, and jittered exponential backoff.

use std::collections::hash_map::RandomState;
use std::error::Error as StdError;
use std::hash::{BuildHasher, Hasher};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use chrono::{DateTime, Utc};
use http::{HeaderMap, StatusCode};

use crate::llm::wire::is_quota_exhausted;

/// Maximum delay honoured from `Retry-After` or exponential backoff.
pub(crate) const MAX_RETRY_DELAY: Duration = Duration::from_secs(60);

/// Default base delay for exponential backoff.
pub(crate) const DEFAULT_RETRY_BASE_DELAY: Duration = Duration::from_millis(500);

static JITTER_COUNTER: AtomicU64 = AtomicU64::new(0);

/// Returns true if an HTTP status + body should be retried (before any output).
pub(crate) fn is_retryable_status(status: StatusCode, body: &str) -> bool {
    match status.as_u16() {
        429 => !is_quota_exhausted(body),
        500 | 502 | 503 | 504 => true,
        _ => false,
    }
}

/// Returns true if a `reqwest::Error` before any output arrived is retryable
/// (connect errors or connection drops, excluding TLS certificate errors).
pub(crate) fn is_retryable_transport_error(err: &reqwest::Error) -> bool {
    if is_tls_certificate_error(err) {
        return false;
    }
    if err.is_connect() {
        return true;
    }
    // A disconnect before any bytes or headers arrive surfaces as a request/body
    // error (e.g. hyper IncompleteMessage, ConnectionReset, BrokenPipe, Eof).
    if err.is_request() || err.is_body() {
        let mut current: Option<&(dyn StdError + 'static)> = Some(err);
        while let Some(e) = current {
            let msg = e.to_string().to_ascii_lowercase();
            if msg.contains("connection closed")
                || msg.contains("connection reset")
                || msg.contains("broken pipe")
                || msg.contains("unexpected eof")
                || msg.contains("incomplete message")
                || msg.contains("channel closed")
                || msg.contains("error reading a body")
                || msg.contains("early eof")
            {
                return true;
            }
            current = e.source();
        }
    }
    false
}

fn is_tls_certificate_error(err: &reqwest::Error) -> bool {
    let mut current: Option<&(dyn StdError + 'static)> = Some(err);
    while let Some(e) = current {
        let msg = e.to_string().to_ascii_lowercase();
        if msg.contains("certificate") || msg.contains("unknownissuer") {
            return true;
        }
        current = e.source();
    }
    false
}

/// Parses `Retry-After` (delta-seconds or HTTP-date) or `retry-after-ms`,
/// capped at [`MAX_RETRY_DELAY`].
pub(crate) fn parse_retry_after(headers: &HeaderMap, now: DateTime<Utc>) -> Option<Duration> {
    if let Some(val) = headers.get(http::header::RETRY_AFTER)
        && let Ok(s) = val.to_str()
    {
        let s = s.trim();
        if let Ok(secs) = s.parse::<f64>()
            && secs.is_finite()
            && secs >= 0.0
        {
            return Some(Duration::from_secs_f64(secs).min(MAX_RETRY_DELAY));
        }
        if let Ok(dt) = DateTime::parse_from_rfc2822(s) {
            let delta = dt.with_timezone(&Utc).signed_duration_since(now);
            let dur = delta.to_std().unwrap_or(Duration::ZERO);
            return Some(dur.min(MAX_RETRY_DELAY));
        }
    }

    if let Some(val) = headers.get("retry-after-ms")
        && let Ok(s) = val.to_str()
        && let Ok(ms) = s.trim().parse::<u64>()
    {
        return Some(Duration::from_millis(ms).min(MAX_RETRY_DELAY));
    }

    None
}

/// Computes exponential backoff with equal jitter in `[0.5 * cap_delay, cap_delay]`,
/// capped at [`MAX_RETRY_DELAY`].
pub(crate) fn backoff_delay(base: Duration, attempt: u32) -> Duration {
    if base.is_zero() {
        return Duration::ZERO;
    }
    let mult = 1u32.checked_shl(attempt.min(16)).unwrap_or(u32::MAX);
    let exp = base.saturating_mul(mult).min(MAX_RETRY_DELAY);
    let half_nanos = exp.as_nanos() / 2;
    let jitter_frac = pseudo_random_unit();
    let jitter_nanos = (half_nanos as f64 * jitter_frac) as u128;
    let total_nanos = (half_nanos + jitter_nanos).min(MAX_RETRY_DELAY.as_nanos());
    Duration::from_nanos(total_nanos as u64)
}

fn pseudo_random_unit() -> f64 {
    let mut hasher = RandomState::new().build_hasher();
    hasher.write_u64(JITTER_COUNTER.fetch_add(1, Ordering::Relaxed));
    let bits = hasher.finish();
    // Map upper 53 bits to [0.0, 1.0).
    ((bits >> 11) as f64) / ((1u64 << 53) as f64)
}

#[cfg(test)]
mod tests {
    use super::*;
    use http::HeaderValue;

    #[test]
    fn retry_after_caps_at_60s() {
        let mut headers = HeaderMap::new();
        headers.insert(http::header::RETRY_AFTER, HeaderValue::from_static("3600"));
        assert_eq!(
            parse_retry_after(&headers, Utc::now()),
            Some(MAX_RETRY_DELAY)
        );

        let future = Utc::now() + chrono::Duration::seconds(3600);
        headers.insert(
            http::header::RETRY_AFTER,
            HeaderValue::from_str(&future.to_rfc2822()).unwrap(),
        );
        assert_eq!(
            parse_retry_after(&headers, Utc::now()),
            Some(MAX_RETRY_DELAY)
        );
    }

    #[test]
    fn backoff_delay_caps_at_60s_and_is_bounded() {
        let d = backoff_delay(Duration::from_secs(10), 10);
        assert!(d >= Duration::from_secs(30) && d <= MAX_RETRY_DELAY);
    }
}
