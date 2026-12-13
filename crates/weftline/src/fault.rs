//! Named crash points for the crash suite.

/// With the `test-hooks` feature, SIGKILLs this process when
/// `WEFTLINE_TEST_CRASH_AT` is `name` or `name#N` (the Nth time it is reached,
/// counting from 1). Otherwise does nothing.
#[cfg(feature = "test-hooks")]
#[allow(unsafe_code)]
pub fn point(name: &str) {
    use std::collections::HashMap;
    use std::sync::{Mutex, OnceLock};

    static HITS: OnceLock<Mutex<HashMap<String, u32>>> = OnceLock::new();
    let Ok(target) = std::env::var("WEFTLINE_TEST_CRASH_AT") else {
        return;
    };
    let (wanted, nth) = match target.split_once('#') {
        Some((wanted, nth)) => (wanted, nth.parse().expect("crash point count")),
        None => (target.as_str(), 1),
    };
    if wanted != name {
        return;
    }
    let mut hits = HITS
        .get_or_init(Mutex::default)
        .lock()
        .expect("crash points");
    let count = hits.entry(name.to_owned()).or_insert(0);
    *count += 1;
    if *count == nth {
        eprintln!("test crash point reached: {name}#{nth}");
        // SAFETY: signalling our own process has no memory-safety preconditions.
        unsafe { libc::kill(libc::getpid(), libc::SIGKILL) };
        std::thread::park();
    }
}

#[cfg(not(feature = "test-hooks"))]
#[inline(always)]
pub fn point(_name: &str) {}
