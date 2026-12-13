//! Tracks connected plugins, active hooks (`PluginLink`), and active subscriptions.

use std::collections::{BTreeSet, HashMap};
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use serde_json::json;
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;

use crate::ports::{DeltaSender, HookCallError, PluginLink, Store, to_value};
use crate::rpc::{CallError, Peer};
use crate::types::{Cursor, HookCall, HookPoint, HookReply};

use super::subscription::{ParsedFilter, PumpConfig, spawn_pump};

pub(crate) type ConnId = u64;

const SUPERSEDED_NOTIFY_TIMEOUT: Duration = Duration::from_secs(1);
const TOO_MANY_PENDING_RETRY: Duration = Duration::from_millis(20);

#[derive(Clone)]
struct HookEntry {
    conn_id: ConnId,
    peer: Peer,
}

#[derive(Clone)]
struct SubEntry {
    conn_id: ConnId,
    peer: Peer,
    stop: CancellationToken,
    done_rx: watch::Receiver<bool>,
    last_sent: Arc<AtomicI64>,
}

impl SubEntry {
    async fn wait_stopped(&self) {
        let mut rx = self.done_rx.clone();
        while !*rx.borrow_and_update() {
            if rx.changed().await.is_err() {
                break;
            }
        }
    }
}

/// Who is connected and which hooks and subscriptions they serve.
///
/// Created before [`serve`](crate::server::serve), since the hook runner needs it
/// as a [`PluginLink`].
pub struct PluginHub {
    next_conn_id: AtomicU64,
    hooks: Mutex<HashMap<(String, HookPoint), HookEntry>>,
    hook_gen: watch::Sender<u64>,
    subscriptions: Mutex<HashMap<(String, String), SubEntry>>,
}

impl PluginHub {
    pub fn new() -> Arc<Self> {
        let (hook_gen, _) = watch::channel(0);
        Arc::new(Self {
            next_conn_id: AtomicU64::new(1),
            hooks: Mutex::new(HashMap::new()),
            hook_gen,
            subscriptions: Mutex::new(HashMap::new()),
        })
    }

    pub(crate) fn alloc_conn_id(&self) -> ConnId {
        self.next_conn_id.fetch_add(1, Ordering::Relaxed)
    }

    /// Registers `points` for `(plugin, conn_id)`. Last connection wins; any
    /// superseded connection is notified with `superseded { "hook": point }`.
    pub(crate) async fn register_hooks(
        &self,
        plugin: &str,
        conn_id: ConnId,
        peer: &Peer,
        points: &BTreeSet<HookPoint>,
    ) {
        let mut superseded = Vec::new();
        {
            let mut hooks = self.hooks.lock().expect("hooks lock poisoned");
            for &point in points {
                let key = (plugin.to_owned(), point);
                if let Some(old) = hooks.insert(
                    key,
                    HookEntry {
                        conn_id,
                        peer: peer.clone(),
                    },
                ) && old.conn_id != conn_id
                {
                    superseded.push((old.peer, point));
                }
            }
        }
        if !points.is_empty() {
            self.hook_gen.send_modify(|g| *g = g.wrapping_add(1));
        }
        for (old_peer, point) in superseded {
            let _ = tokio::time::timeout(
                SUPERSEDED_NOTIFY_TIMEOUT,
                old_peer.notify("superseded", json!({ "hook": point })),
            )
            .await;
        }
    }

    /// Starts (or takes over) a subscription pump for `(plugin, name)`.
    ///
    /// If another connection owns `(plugin, name)`, its pump is stopped first,
    /// then it is sent `superseded { "subscription": name }`, then the new pump starts.
    /// If the same connection already owns it, the old pump is stopped and restarted
    /// from `acked`.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn start_subscription(
        &self,
        plugin: &str,
        name: &str,
        conn_id: ConnId,
        conn_stop: &CancellationToken,
        peer: Peer,
        filter: ParsedFilter,
        acked: Cursor,
        store: Arc<dyn Store>,
        deltas: DeltaSender,
    ) -> bool {
        let key = (plugin.to_owned(), name.to_owned());

        loop {
            let prev = {
                let mut subs = self
                    .subscriptions
                    .lock()
                    .expect("subscriptions lock poisoned");
                if conn_stop.is_cancelled() {
                    return false;
                }
                if let Some(old) = subs.remove(&key) {
                    Some(old)
                } else {
                    let sub_stop = conn_stop.child_token();
                    let last_sent = Arc::new(AtomicI64::new(acked));
                    let done_rx = spawn_pump(PumpConfig {
                        plugin: plugin.to_owned(),
                        name: name.to_owned(),
                        filter,
                        acked,
                        store,
                        deltas,
                        peer: peer.clone(),
                        last_sent: Arc::clone(&last_sent),
                        stop: sub_stop.clone(),
                    });
                    subs.insert(
                        key,
                        SubEntry {
                            conn_id,
                            peer,
                            stop: sub_stop,
                            done_rx,
                            last_sent,
                        },
                    );
                    return true;
                }
            };

            if let Some(old) = prev {
                old.stop.cancel();
                old.wait_stopped().await;
                if old.conn_id != conn_id {
                    let _ = tokio::time::timeout(
                        SUPERSEDED_NOTIFY_TIMEOUT,
                        old.peer
                            .notify("superseded", json!({ "subscription": name })),
                    )
                    .await;
                }
            }
        }
    }

    /// Returns `Some(last_sent)` if `(plugin, name)` is currently active on `conn_id`.
    pub(crate) fn subscription_last_sent(
        &self,
        plugin: &str,
        name: &str,
        conn_id: ConnId,
    ) -> Option<Cursor> {
        let subs = self
            .subscriptions
            .lock()
            .expect("subscriptions lock poisoned");
        let entry = subs.get(&(plugin.to_owned(), name.to_owned()))?;
        if entry.conn_id != conn_id {
            return None;
        }
        Some(entry.last_sent.load(Ordering::Acquire))
    }

    /// Stops any active pump for `(plugin, name)` and waits for it to exit.
    pub(crate) async fn stop_subscription(&self, plugin: &str, name: &str) {
        let old = {
            let mut subs = self
                .subscriptions
                .lock()
                .expect("subscriptions lock poisoned");
            subs.remove(&(plugin.to_owned(), name.to_owned()))
        };
        if let Some(old) = old {
            old.stop.cancel();
            old.wait_stopped().await;
        }
    }

    /// Removes all hooks and subscriptions belonging to `conn_id`.
    pub(crate) fn disconnect(&self, conn_id: ConnId) {
        {
            let mut hooks = self.hooks.lock().expect("hooks lock poisoned");
            hooks.retain(|_, entry| entry.conn_id != conn_id);
        }
        let stopped: Vec<SubEntry> = {
            let mut subs = self
                .subscriptions
                .lock()
                .expect("subscriptions lock poisoned");
            let keys: Vec<(String, String)> = subs
                .iter()
                .filter(|&(_, v)| v.conn_id == conn_id)
                .map(|(k, _)| k.clone())
                .collect();
            keys.into_iter().filter_map(|k| subs.remove(&k)).collect()
        };
        for entry in stopped {
            entry.stop.cancel();
        }
    }
}

#[async_trait]
impl PluginLink for PluginHub {
    async fn call_hook(
        &self,
        plugin: &str,
        call: HookCall,
        timeout: Duration,
    ) -> Result<HookReply, HookCallError> {
        let deadline = tokio::time::Instant::now() + timeout;
        let params = to_value(&call);
        let key = (plugin.to_owned(), call.point);
        let mut gen_rx = self.hook_gen.subscribe();

        loop {
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                return Err(HookCallError::Timeout);
            }

            gen_rx.borrow_and_update();
            let entry = {
                let hooks = self.hooks.lock().expect("hooks lock poisoned");
                hooks.get(&key).cloned()
            };

            let Some(entry) = entry else {
                match tokio::time::timeout(remaining, gen_rx.changed()).await {
                    Ok(Ok(())) => continue,
                    Ok(Err(_)) | Err(_) => return Err(HookCallError::Timeout),
                }
            };

            match entry
                .peer
                .request("hook.call", params.clone(), remaining)
                .await
            {
                Ok(val) => {
                    return serde_json::from_value::<HookReply>(val)
                        .map_err(|e| HookCallError::Invalid(format!("invalid hook reply: {e}")));
                }
                Err(CallError::Timeout) => return Err(HookCallError::Timeout),
                Err(CallError::Rpc(rpc_err)) => {
                    return Err(HookCallError::Invalid(format!(
                        "plugin returned rpc error: {rpc_err}"
                    )));
                }
                Err(CallError::Serialize(e)) => {
                    return Err(HookCallError::Invalid(format!(
                        "failed to serialize hook call: {e}"
                    )));
                }
                Err(CallError::Closed) => {
                    {
                        let mut hooks = self.hooks.lock().expect("hooks lock poisoned");
                        if hooks
                            .get(&key)
                            .is_some_and(|cur| cur.conn_id == entry.conn_id)
                        {
                            hooks.remove(&key);
                        }
                    }
                    continue;
                }
                Err(CallError::TooManyPending) => {
                    let wait = remaining.min(TOO_MANY_PENDING_RETRY);
                    tokio::select! {
                        _ = tokio::time::sleep(wait) => {}
                        _ = gen_rx.changed() => {}
                    }
                    continue;
                }
            }
        }
    }
}
