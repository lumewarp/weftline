//! Subscription filter parsing, canonicalization, and per-subscription delivery pump.

use std::collections::{BTreeSet, HashSet, VecDeque};
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};

use chrono::Utc;
use serde::Serialize;
use serde_json::Value;
use tokio::sync::{broadcast, watch};
use tokio_util::sync::CancellationToken;

use crate::ports::{DeltaSender, Store, to_value};
use crate::rpc::Peer;
use crate::settings::PluginSettings;
use crate::types::{Cursor, Delta, Event, EventFilter, EventType, MessageId, RunId, Timestamp};

use super::validate::ValidationError;

const BATCH_SIZE: u32 = 128;
const COMPLETED_RING_CAP: usize = 4096;

#[derive(Clone, Debug)]
pub(crate) struct ParsedFilter {
    pub(crate) canonical: String,
    pub(crate) event_filter: EventFilter,
    pub(crate) wants_deltas: bool,
    pub(crate) delta_observe: BTreeSet<String>,
    pub(crate) delta_agents: Option<BTreeSet<String>>,
}

#[derive(Serialize)]
struct CanonicalFilter {
    origin: &'static str,
    agents: Option<BTreeSet<String>>,
    types: Option<BTreeSet<String>>,
}

/// Parses and canonicalizes `events.subscribe`'s `filter` object.
pub(crate) fn parse_filter(
    plugin: &PluginSettings,
    raw: Option<Value>,
) -> Result<ParsedFilter, ValidationError> {
    let obj = match raw {
        None | Some(Value::Null) => serde_json::Map::new(),
        Some(Value::Object(map)) => map,
        Some(_) => {
            return Err(ValidationError::Params(
                "field 'filter' must be a JSON object".into(),
            ));
        }
    };

    let origin_str = match obj.get("origin") {
        None | Some(Value::Null) => "self",
        Some(Value::String(s)) => match s.as_str() {
            "self" => "self",
            "any" => "any",
            other => {
                return Err(ValidationError::Invalid(format!(
                    "invalid filter.origin '{other}': expected 'self' or 'any'"
                )));
            }
        },
        Some(_) => {
            return Err(ValidationError::Params(
                "field 'filter.origin' must be a string".into(),
            ));
        }
    };

    let agents_set: Option<BTreeSet<String>> = match obj.get("agents") {
        None | Some(Value::Null) => None,
        Some(Value::Array(arr)) => {
            let mut set = BTreeSet::new();
            for (idx, item) in arr.iter().enumerate() {
                let s = item.as_str().ok_or_else(|| {
                    ValidationError::Params(format!("filter.agents[{idx}] must be a string"))
                })?;
                set.insert(s.to_owned());
            }
            Some(set)
        }
        Some(_) => {
            return Err(ValidationError::Params(
                "field 'filter.agents' must be an array of strings".into(),
            ));
        }
    };

    let types_set: Option<BTreeSet<String>> = match obj.get("types") {
        None | Some(Value::Null) => None,
        Some(Value::Array(arr)) => {
            let mut set = BTreeSet::new();
            for (idx, item) in arr.iter().enumerate() {
                let s = item.as_str().ok_or_else(|| {
                    ValidationError::Params(format!("filter.types[{idx}] must be a string"))
                })?;
                set.insert(s.to_owned());
            }
            Some(set)
        }
        Some(_) => {
            return Err(ValidationError::Params(
                "field 'filter.types' must be an array of strings".into(),
            ));
        }
    };

    let canonical = serde_json::to_string(&CanonicalFilter {
        origin: origin_str,
        agents: agents_set.clone(),
        types: types_set.clone(),
    })
    .expect("CanonicalFilter always serializes");

    let (stored_types, wants_deltas) = match &types_set {
        None => (None, true),
        Some(raw_types) => {
            let mut matched = Vec::new();
            let mut seen = HashSet::new();
            let mut deltas = false;
            for entry in raw_types {
                match entry.as_str() {
                    "run.*" => {
                        for kind in [
                            EventType::RunQueued,
                            EventType::RunStarted,
                            EventType::RunSuspended,
                            EventType::RunResumed,
                            EventType::RunCompleted,
                            EventType::RunFailed,
                            EventType::RunCancelled,
                            EventType::RunSteered,
                        ] {
                            if seen.insert(kind) {
                                matched.push(kind);
                            }
                        }
                    }
                    "message.*" => {
                        deltas = true;
                        if seen.insert(EventType::MessageCompleted) {
                            matched.push(EventType::MessageCompleted);
                        }
                    }
                    "model.*" => {
                        if seen.insert(EventType::ModelCompleted) {
                            matched.push(EventType::ModelCompleted);
                        }
                    }
                    "session.*" => {
                        if seen.insert(EventType::SessionReset) {
                            matched.push(EventType::SessionReset);
                        }
                    }
                    "tool.*" => {
                        for kind in [EventType::ToolStarted, EventType::ToolCompleted] {
                            if seen.insert(kind) {
                                matched.push(kind);
                            }
                        }
                    }
                    "message.delta" => {
                        deltas = true;
                    }
                    exact => {
                        if let Some(kind) = parse_exact_event_type(exact)
                            && seen.insert(kind)
                        {
                            matched.push(kind);
                        }
                        // Unknown type names are ignored (protocol section 10).
                    }
                }
            }
            (Some(matched), deltas)
        }
    };

    let observe_set = if origin_str == "any" {
        plugin.observe.clone()
    } else {
        BTreeSet::new()
    };

    let event_filter = EventFilter {
        own: true,
        observe: observe_set.iter().cloned().collect(),
        agents: agents_set.as_ref().map(|s| s.iter().cloned().collect()),
        types: stored_types,
    };

    Ok(ParsedFilter {
        canonical,
        event_filter,
        wants_deltas,
        delta_observe: observe_set,
        delta_agents: agents_set,
    })
}

fn parse_exact_event_type(s: &str) -> Option<EventType> {
    match s {
        "run.queued" => Some(EventType::RunQueued),
        "run.started" => Some(EventType::RunStarted),
        "run.suspended" => Some(EventType::RunSuspended),
        "run.resumed" => Some(EventType::RunResumed),
        "run.completed" => Some(EventType::RunCompleted),
        "run.failed" => Some(EventType::RunFailed),
        "run.cancelled" => Some(EventType::RunCancelled),
        "run.steered" => Some(EventType::RunSteered),
        "message.completed" => Some(EventType::MessageCompleted),
        "model.completed" => Some(EventType::ModelCompleted),
        "session.reset" => Some(EventType::SessionReset),
        "tool.started" => Some(EventType::ToolStarted),
        "tool.completed" => Some(EventType::ToolCompleted),
        _ => None,
    }
}

#[derive(Serialize)]
struct EventNotification<'a> {
    subscription: &'a str,
    #[serde(flatten)]
    event: &'a Event,
}

#[derive(Serialize)]
struct DeltaNotification<'a> {
    subscription: &'a str,
    #[serde(rename = "type")]
    kind: &'static str,
    time: Timestamp,
    agent: &'a str,
    session: String,
    run_id: &'a RunId,
    data: DeltaData<'a>,
}

#[derive(Serialize)]
struct DeltaData<'a> {
    message_id: &'a MessageId,
    turn: u32,
    text: &'a str,
}

struct RecentIds {
    set: HashSet<String>,
    order: VecDeque<String>,
    cap: usize,
}

impl RecentIds {
    fn new(cap: usize) -> Self {
        Self {
            set: HashSet::new(),
            order: VecDeque::new(),
            cap,
        }
    }

    fn insert(&mut self, id: String) {
        if self.set.insert(id.clone()) {
            self.order.push_back(id);
            while self.order.len() > self.cap {
                if let Some(old) = self.order.pop_front() {
                    self.set.remove(&old);
                }
            }
        }
    }

    fn contains(&self, id: &str) -> bool {
        self.set.contains(id)
    }
}

struct DoneGuard(watch::Sender<bool>);

impl Drop for DoneGuard {
    fn drop(&mut self) {
        self.0.send_replace(true);
    }
}

pub(crate) struct PumpConfig {
    pub(crate) plugin: String,
    pub(crate) name: String,
    pub(crate) filter: ParsedFilter,
    pub(crate) acked: Cursor,
    pub(crate) store: Arc<dyn Store>,
    pub(crate) deltas: DeltaSender,
    pub(crate) peer: Peer,
    pub(crate) last_sent: Arc<AtomicI64>,
    pub(crate) stop: CancellationToken,
}

/// Spawns the per-subscription delivery task and returns a receiver that becomes
/// `true` once the task has completely exited.
pub(crate) fn spawn_pump(cfg: PumpConfig) -> watch::Receiver<bool> {
    let (done_tx, done_rx) = watch::channel(false);
    tokio::spawn(async move {
        let _done = DoneGuard(done_tx);
        run_pump(cfg).await;
    });
    done_rx
}

async fn run_pump(cfg: PumpConfig) {
    let mut cursor_rx = cfg.store.watch_cursor();
    let mut cursor = cfg.acked;
    let mut completed = RecentIds::new(COMPLETED_RING_CAP);

    // Phase 1: catch up from `acked` to the current committed cursor.
    // Subscribe to deltas before the final check so we don't miss live deltas
    // once caught up, and discard any pre-catch-up deltas right when caught up.
    let mut delta_rx: Option<broadcast::Receiver<Arc<Delta>>> =
        cfg.filter.wants_deltas.then(|| cfg.deltas.subscribe());

    loop {
        if cfg.stop.is_cancelled() {
            return;
        }
        let latest = *cursor_rx.borrow_and_update();
        if cursor >= latest {
            break;
        }
        let batch = tokio::select! {
            biased;
            _ = cfg.stop.cancelled() => return,
            res = cfg.store.read_events(&cfg.plugin, &cfg.filter.event_filter, cursor, BATCH_SIZE) => {
                match res {
                    Ok(b) => b,
                    Err(err) => {
                        tracing::error!(plugin = %cfg.plugin, subscription = %cfg.name, error = %err, "failed to read events during catch-up");
                        // A silent subscription looks healthy. Closing makes the
                        // plugin reconnect and go on from its last ack.
                        cfg.peer.close();
                        return;
                    }
                }
            }
        };

        if !send_batch(&cfg, &batch.events, &mut completed).await {
            return;
        }
        cursor = batch.scanned_to;
        if batch.events.is_empty() && cursor >= *cursor_rx.borrow_and_update() {
            break;
        }
    }

    // Discard any deltas queued while we were catching up (deltas are live-only).
    if let Some(rx) = delta_rx.as_mut() {
        loop {
            match rx.try_recv() {
                Ok(_) | Err(broadcast::error::TryRecvError::Lagged(_)) => continue,
                Err(broadcast::error::TryRecvError::Empty) => break,
                Err(broadcast::error::TryRecvError::Closed) => {
                    delta_rx = None;
                    break;
                }
            }
        }
    }

    // Phase 2: live mode.
    loop {
        if cfg.stop.is_cancelled() {
            return;
        }

        let latest = *cursor_rx.borrow_and_update();
        if latest > cursor {
            loop {
                if cfg.stop.is_cancelled() {
                    return;
                }

                // Engine sends all deltas before committing `message.completed`.
                // Drain waiting deltas first so no delta ever arrives after its `message.completed`.
                drain_deltas(&cfg, &mut delta_rx, &completed);

                let batch = tokio::select! {
                    biased;
                    _ = cfg.stop.cancelled() => return,
                    res = cfg.store.read_events(&cfg.plugin, &cfg.filter.event_filter, cursor, BATCH_SIZE) => {
                        match res {
                            Ok(b) => b,
                            Err(err) => {
                                tracing::error!(plugin = %cfg.plugin, subscription = %cfg.name, error = %err, "failed to read events");
                                cfg.peer.close();
                                return;
                            }
                        }
                    }
                };

                // Drain again right before emitting the batch in case deltas arrived
                // concurrently with `read_events` for a `message.completed` in this batch.
                drain_deltas(&cfg, &mut delta_rx, &completed);

                if !send_batch(&cfg, &batch.events, &mut completed).await {
                    return;
                }
                cursor = batch.scanned_to;

                if cursor >= *cursor_rx.borrow_and_update() {
                    break;
                }
            }
            continue;
        }

        match delta_rx.as_mut() {
            Some(rx) => {
                tokio::select! {
                    biased;
                    _ = cfg.stop.cancelled() => return,
                    res = rx.recv() => {
                        match res {
                            Ok(delta) => {
                                if !send_delta(&cfg, &delta, &completed) {
                                    return;
                                }
                            }
                            Err(broadcast::error::RecvError::Lagged(_)) => {}
                            Err(broadcast::error::RecvError::Closed) => {
                                delta_rx = None;
                            }
                        }
                    }
                    res = cursor_rx.changed() => {
                        if res.is_err() {
                            return;
                        }
                    }
                }
            }
            None => {
                tokio::select! {
                    biased;
                    _ = cfg.stop.cancelled() => return,
                    res = cursor_rx.changed() => {
                        if res.is_err() {
                            return;
                        }
                    }
                }
            }
        }
    }
}

async fn send_batch(cfg: &PumpConfig, events: &[Event], completed: &mut RecentIds) -> bool {
    for ev in events {
        if cfg.stop.is_cancelled() {
            return false;
        }
        if ev.kind == EventType::MessageCompleted
            && let Some(mid) = ev.data.get("message_id").and_then(Value::as_str)
        {
            completed.insert(mid.to_owned());
        }
        let payload = to_value(&EventNotification {
            subscription: &cfg.name,
            event: ev,
        });
        cfg.last_sent.fetch_max(ev.cursor, Ordering::Release);
        let sent = tokio::select! {
            biased;
            _ = cfg.stop.cancelled() => return false,
            res = cfg.peer.notify("event", payload) => res,
        };
        if sent.is_err() {
            return false;
        }
    }
    true
}

fn drain_deltas(
    cfg: &PumpConfig,
    delta_rx: &mut Option<broadcast::Receiver<Arc<Delta>>>,
    completed: &RecentIds,
) {
    let Some(rx) = delta_rx.as_mut() else {
        return;
    };
    loop {
        match rx.try_recv() {
            Ok(delta) => {
                if !send_delta(cfg, &delta, completed) {
                    return;
                }
            }
            Err(broadcast::error::TryRecvError::Lagged(_)) => continue,
            Err(broadcast::error::TryRecvError::Empty) => break,
            Err(broadcast::error::TryRecvError::Closed) => {
                *delta_rx = None;
                break;
            }
        }
    }
}

/// Returns `false` only if the connection is closed.
fn send_delta(cfg: &PumpConfig, delta: &Delta, completed: &RecentIds) -> bool {
    if completed.contains(delta.message_id.as_str()) {
        return true;
    }
    if !delta_visible(cfg, delta) {
        return true;
    }
    let payload = to_value(&DeltaNotification {
        subscription: &cfg.name,
        kind: "message.delta",
        time: Utc::now(),
        agent: &delta.agent,
        session: delta.session.to_string(),
        run_id: &delta.run_id,
        data: DeltaData {
            message_id: &delta.message_id,
            turn: delta.turn,
            text: &delta.text,
        },
    });
    match cfg.peer.try_notify("event", payload) {
        Ok(()) | Err(crate::rpc::TryNotifyError::Full) => true,
        Err(crate::rpc::TryNotifyError::Closed) => false,
    }
}

fn delta_visible(cfg: &PumpConfig, delta: &Delta) -> bool {
    let visible =
        delta.session.plugin == cfg.plugin || cfg.filter.delta_observe.contains(&delta.agent);
    if !visible {
        return false;
    }
    if let Some(agents) = &cfg.filter.delta_agents {
        return agents.contains(&delta.agent);
    }
    true
}
