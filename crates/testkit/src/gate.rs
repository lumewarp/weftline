use std::sync::Arc;

use tokio::sync::watch;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum State {
    Idle,
    Reached,
    Open,
}

#[derive(Debug)]
struct Inner {
    state: watch::Sender<State>,
}

/// A one-way latch used to hold a fake response at a known point.
///
/// A response calls [`Gate::wait`] internally. Tests wait for
/// [`Gate::reached`] (which returns only once something is actually blocked)
/// and then call [`Gate::open`]. This avoids sleeping in tests.
#[derive(Clone, Debug)]
pub struct Gate {
    inner: Arc<Inner>,
}

impl Default for Gate {
    fn default() -> Self {
        Self::new()
    }
}

impl Gate {
    pub fn new() -> Self {
        let (state, _) = watch::channel(State::Idle);
        Self {
            inner: Arc::new(Inner { state }),
        }
    }

    /// Releases everything waiting at the gate. Later waits pass at once.
    pub fn open(&self) {
        self.inner.state.send_replace(State::Open);
    }

    /// Waits until at least one fake response is blocked at the gate.
    pub async fn reached(&self) {
        let mut rx = self.inner.state.subscribe();
        loop {
            match *rx.borrow_and_update() {
                State::Reached | State::Open => return,
                State::Idle => {}
            }
            if rx.changed().await.is_err() {
                return;
            }
        }
    }

    /// Blocks until the test opens the gate. Called by the fakes.
    pub(crate) async fn wait(&self) {
        let mut rx = self.inner.state.subscribe();
        if *rx.borrow_and_update() == State::Open {
            return;
        }
        self.inner.state.send_replace(State::Reached);
        loop {
            if *rx.borrow_and_update() == State::Open {
                return;
            }
            if rx.changed().await.is_err() {
                return;
            }
        }
    }
}
