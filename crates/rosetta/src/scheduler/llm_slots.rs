//! Fair LLM slot allocator with per-agent reserves and per-session round-robin.

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::sync::{Arc, Mutex};

use tokio::sync::oneshot;

use crate::ports::Permit;
use crate::types::SessionKey;

#[derive(Clone, Debug, PartialEq, Eq)]
enum SlotKind {
    Reserved(String),
    Shared,
}

struct Waiter {
    id: u64,
    agent: String,
    tx: oneshot::Sender<LlmPermit>,
}

struct LlmSlotsInner {
    reserve: HashMap<String, usize>,
    shared_capacity: usize,
    reserved_in_use: HashMap<String, usize>,
    shared_in_use: usize,
    next_waiter_id: u64,
    /// Active waiting sessions in round-robin order.
    session_order: VecDeque<SessionKey>,
    /// Per-session queue of waiters in arrival order.
    session_waiters: HashMap<SessionKey, VecDeque<Waiter>>,
}

fn available_kind_for(
    agent: &str,
    reserve: &HashMap<String, usize>,
    reserved_in_use: &HashMap<String, usize>,
    shared_in_use: usize,
    shared_capacity: usize,
) -> Option<SlotKind> {
    if let Some(&cap) = reserve.get(agent) {
        let used = reserved_in_use.get(agent).copied().unwrap_or(0);
        if used < cap {
            return Some(SlotKind::Reserved(agent.to_owned()));
        }
    }
    if shared_in_use < shared_capacity {
        return Some(SlotKind::Shared);
    }
    None
}

impl LlmSlotsInner {
    fn new(concurrency: usize, llm_reserve: &BTreeMap<String, usize>) -> Self {
        let mut reserve = HashMap::new();
        let mut total_reserved = 0usize;
        for (agent, &count) in llm_reserve {
            if count > 0 {
                reserve.insert(agent.clone(), count);
                total_reserved = total_reserved.saturating_add(count);
            }
        }
        let shared_capacity = concurrency.saturating_sub(total_reserved);
        Self {
            reserve,
            shared_capacity,
            reserved_in_use: HashMap::new(),
            shared_in_use: 0,
            next_waiter_id: 1,
            session_order: VecDeque::new(),
            session_waiters: HashMap::new(),
        }
    }

    /// Checks whether `agent` can take a slot right now, preferring its own reserve.
    fn available_kind(&self, agent: &str) -> Option<SlotKind> {
        available_kind_for(
            agent,
            &self.reserve,
            &self.reserved_in_use,
            self.shared_in_use,
            self.shared_capacity,
        )
    }

    fn claim_kind(&mut self, kind: &SlotKind) {
        match kind {
            SlotKind::Reserved(agent) => {
                *self.reserved_in_use.entry(agent.clone()).or_insert(0) += 1;
            }
            SlotKind::Shared => {
                self.shared_in_use += 1;
            }
        }
    }

    fn release_kind(&mut self, kind: &SlotKind) {
        match kind {
            SlotKind::Reserved(agent) => {
                if let Some(used) = self.reserved_in_use.get_mut(agent) {
                    *used -= 1;
                    if *used == 0 {
                        self.reserved_in_use.remove(agent);
                    }
                }
            }
            SlotKind::Shared => {
                self.shared_in_use -= 1;
            }
        }
    }

    fn enqueue(
        &mut self,
        agent: String,
        session: SessionKey,
        tx: oneshot::Sender<LlmPermit>,
    ) -> u64 {
        let id = self.next_waiter_id;
        self.next_waiter_id = self.next_waiter_id.wrapping_add(1);
        let queue = self
            .session_waiters
            .entry(session.clone())
            .or_insert_with(|| {
                self.session_order.push_back(session);
                VecDeque::new()
            });
        queue.push_back(Waiter { id, agent, tx });
        id
    }

    fn remove_waiter(&mut self, session: &SessionKey, id: u64) {
        let empty = if let Some(queue) = self.session_waiters.get_mut(session) {
            queue.retain(|w| w.id != id);
            queue.is_empty()
        } else {
            false
        };
        if empty {
            self.session_waiters.remove(session);
            if let Some(pos) = self.session_order.iter().position(|s| s == session) {
                self.session_order.remove(pos);
            }
        }
    }

    /// Hands any available slots to eligible waiters in arrival / round-robin order.
    /// Waiters that cannot use a free slot are skipped without blocking others.
    fn wake_waiters(&mut self, slots: &Arc<LlmSlots>) {
        loop {
            let mut granted = false;
            let mut idx = 0;

            while idx < self.session_order.len() {
                let session = self.session_order[idx].clone();
                let mut chosen: Option<(Waiter, SlotKind)> = None;
                let mut queue_empty = false;

                if let Some(queue) = self.session_waiters.get_mut(&session) {
                    // Prune closed waiters and pick the first waiter in this session that can be served.
                    let mut w_idx = 0;
                    while w_idx < queue.len() {
                        if queue[w_idx].tx.is_closed() {
                            queue.remove(w_idx);
                            continue;
                        }
                        if let Some(kind) = available_kind_for(
                            &queue[w_idx].agent,
                            &self.reserve,
                            &self.reserved_in_use,
                            self.shared_in_use,
                            self.shared_capacity,
                        ) {
                            let waiter = queue.remove(w_idx).expect("index in bounds");
                            chosen = Some((waiter, kind));
                            break;
                        }
                        w_idx += 1;
                    }
                    queue_empty = queue.is_empty();
                }

                if let Some((waiter, kind)) = chosen {
                    let permit = LlmPermit {
                        slots: Arc::clone(slots),
                        kind: kind.clone(),
                        armed: true,
                    };
                    match waiter.tx.send(permit) {
                        Ok(()) => {
                            self.claim_kind(&kind);
                            // Rotate this session to the back of the line, or remove it if empty.
                            self.session_order.remove(idx);
                            if queue_empty {
                                self.session_waiters.remove(&session);
                            } else {
                                self.session_order.push_back(session);
                            }
                            granted = true;
                            break;
                        }
                        Err(mut permit) => {
                            // Receiver dropped concurrently: disarm so Drop does not re-lock.
                            permit.armed = false;
                            drop(permit);
                            if queue_empty {
                                self.session_waiters.remove(&session);
                                self.session_order.remove(idx);
                            }
                            // Stay at `idx` (or re-check) without advancing if removed.
                            continue;
                        }
                    }
                }

                if queue_empty {
                    self.session_waiters.remove(&session);
                    self.session_order.remove(idx);
                } else {
                    idx += 1;
                }
            }

            if !granted {
                break;
            }
        }
    }
}

pub(crate) struct LlmSlots {
    inner: Mutex<LlmSlotsInner>,
}

impl std::fmt::Debug for LlmSlots {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LlmSlots").finish_non_exhaustive()
    }
}

struct LlmPermit {
    slots: Arc<LlmSlots>,
    kind: SlotKind,
    armed: bool,
}

impl Drop for LlmPermit {
    fn drop(&mut self) {
        if self.armed {
            self.slots.release(&self.kind);
        }
    }
}

struct WaiterGuard {
    slots: Arc<LlmSlots>,
    session: SessionKey,
    id: u64,
    armed: bool,
}

impl Drop for WaiterGuard {
    fn drop(&mut self) {
        if self.armed {
            let mut inner = self.slots.inner.lock().unwrap_or_else(|e| e.into_inner());
            inner.remove_waiter(&self.session, self.id);
        }
    }
}

impl LlmSlots {
    pub(crate) fn new(concurrency: usize, llm_reserve: &BTreeMap<String, usize>) -> Arc<Self> {
        Arc::new(Self {
            inner: Mutex::new(LlmSlotsInner::new(concurrency, llm_reserve)),
        })
    }

    pub(crate) async fn acquire(self: &Arc<Self>, agent: &str, session: &SessionKey) -> Permit {
        // Declare `rx` before `guard` so on cancellation `guard` drops first
        // (removing the waiter while unlocked from `LlmPermit::drop`) and `rx`
        // drops second (releasing any permit already sent into the channel).
        let rx = {
            let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(kind) = inner.available_kind(agent) {
                inner.claim_kind(&kind);
                return Box::new(LlmPermit {
                    slots: Arc::clone(self),
                    kind,
                    armed: true,
                });
            }
            let (tx, rx) = oneshot::channel();
            let id = inner.enqueue(agent.to_owned(), session.clone(), tx);
            (rx, id)
        };

        let (rx, id) = rx;
        let mut guard = WaiterGuard {
            slots: Arc::clone(self),
            session: session.clone(),
            id,
            armed: true,
        };

        let permit = rx
            .await
            .expect("LlmSlots waiter sender is never dropped while LlmSlots is alive");
        guard.armed = false;
        Box::new(permit)
    }

    fn release(self: &Arc<Self>, kind: &SlotKind) {
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        inner.release_kind(kind);
        inner.wake_waiters(self);
    }

    #[cfg(test)]
    pub(crate) fn is_idle(&self) -> bool {
        let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        inner.shared_in_use == 0
            && inner.reserved_in_use.is_empty()
            && inner.session_order.is_empty()
            && inner.session_waiters.is_empty()
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;

    fn sess(name: &str) -> SessionKey {
        SessionKey {
            plugin: "p".into(),
            name: name.into(),
        }
    }

    #[tokio::test]
    async fn reserve_used_first_then_shared_and_never_blocked_by_other_waiters() {
        let mut reserve = BTreeMap::new();
        reserve.insert("incident".into(), 1);
        let slots = LlmSlots::new(2, &reserve); // 1 reserved for incident, 1 shared

        // incident takes its reserved slot first, then the shared slot.
        let p_inc_res = slots.acquire("incident", &sess("i1")).await;
        let p_inc_shared = slots.acquire("incident", &sess("i2")).await;

        // Now both slots are full. Queue a non-reserved waiter first, then an incident waiter.
        let s_disc = Arc::clone(&slots);
        let disc_fut = tokio::spawn(async move { s_disc.acquire("discord", &sess("d1")).await });
        tokio::task::yield_now().await;

        let s_inc = Arc::clone(&slots);
        let inc_fut = tokio::spawn(async move { s_inc.acquire("incident", &sess("i3")).await });
        tokio::task::yield_now().await;

        // Release incident's reserved slot: discord cannot use it, incident MUST get it without being blocked!
        drop(p_inc_res);
        let p_inc3 = tokio::time::timeout(Duration::from_secs(1), inc_fut)
            .await
            .expect("incident waiter must not be blocked by discord waiter")
            .unwrap();

        // Release the shared slot: now discord gets it.
        drop(p_inc_shared);
        let p_disc = tokio::time::timeout(Duration::from_secs(1), disc_fut)
            .await
            .expect("discord waiter must get freed shared slot")
            .unwrap();

        drop(p_inc3);
        drop(p_disc);
        assert!(slots.is_idle());
    }

    #[tokio::test]
    async fn dropped_waiter_passes_slot_on_and_leaves_no_memory() {
        let slots = LlmSlots::new(1, &BTreeMap::new());
        let p1 = slots.acquire("a", &sess("s1")).await;

        // Enqueue waiter 1 and waiter 2.
        let s2 = sess("s2");
        let s3 = sess("s3");
        let mut fut1 = Box::pin(slots.acquire("a", &s2));
        let mut fut2 = Box::pin(slots.acquire("a", &s3));

        // Poll both once so they register as waiters.
        let waker = std::task::Waker::noop();
        let mut cx = std::task::Context::from_waker(waker);
        assert!(fut1.as_mut().poll(&mut cx).is_pending());
        assert!(fut2.as_mut().poll(&mut cx).is_pending());

        // Release p1 -> hands permit into fut1's oneshot channel.
        drop(p1);
        // Drop fut1 WITHOUT polling it again -> permit must be passed on to fut2!
        drop(fut1);

        let p3 = tokio::time::timeout(Duration::from_secs(1), fut2)
            .await
            .expect("slot handed to dropped waiter must pass to next waiter");
        drop(p3);
        assert!(slots.is_idle());
    }
}
