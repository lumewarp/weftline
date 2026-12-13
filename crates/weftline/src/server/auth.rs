//! Constant-time bearer token authentication for plugins.

use axum::http::{HeaderMap, header::AUTHORIZATION};
use subtle::ConstantTimeEq;

use crate::settings::Settings;

/// Extracts a `Bearer <token>` value from `Authorization`.
pub(crate) fn extract_bearer(headers: &HeaderMap) -> Option<&str> {
    let raw = headers.get(AUTHORIZATION)?.to_str().ok()?;
    let (scheme, token) = raw.split_once(' ')?;
    if scheme.eq_ignore_ascii_case("bearer") && !token.is_empty() {
        Some(token)
    } else {
        None
    }
}

/// Checks `token` against every configured plugin in constant time without
/// short-circuiting, returning the authenticated plugin name if matched.
///
/// Tokens are never logged.
pub(crate) fn authenticate(settings: &Settings, headers: &HeaderMap) -> Option<String> {
    let token = extract_bearer(headers)?;
    let token_bytes = token.as_bytes();

    let mut matched: Option<&str> = None;
    for (name, plugin) in &settings.plugins {
        let eq = token_bytes.ct_eq(plugin.token.expose().as_bytes());
        if bool::from(eq) {
            matched = Some(name.as_str());
        }
    }
    matched.map(str::to_owned)
}
