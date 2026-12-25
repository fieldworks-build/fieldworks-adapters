use chrono::{SecondsFormat, Utc};
use fieldworks_adapter_core::*;
use rumqttc::{AsyncClient, ClientError, Event, EventLoop, Outgoing, Packet, QoS, Request};
use serde::Deserialize;
use std::{
    collections::{hash_map::RandomState, HashMap},
    hash::{BuildHasher, Hasher},
    sync::{Arc, Mutex, OnceLock, RwLock},
    time::{Duration, Instant},
};
use tokio::sync::{broadcast, oneshot, watch};
use tokio::task::JoinHandle;

// ── Connection status ─────────────────────────────────────────────────────────

#[derive(Debug, Clone, PartialEq)]
pub enum ConnStatus {
    Connecting,
    Connected,
    Error(String),
}

// ── Received MQTT message ─────────────────────────────────────────────────────

#[derive(Debug, Clone)]
pub struct ReceivedMessage {
    pub topic: String,
    pub payload: String,
    pub timestamp: String,
    pub retain: bool,
}

impl ReceivedMessage {
    /// The message as a VQT. A retained message is the broker's stored copy, of
    /// unknown age, so it is never better than uncertain.
    pub fn to_vqt(&self) -> Vqt {
        let vqt = parse_mqtt_payload(&self.topic, &self.payload, &self.timestamp);
        if self.retain {
            possibly_stale(vqt)
        } else {
            vqt
        }
    }
}

/// Lower a good value to uncertain. Uncertain and bad stay as they are.
pub fn possibly_stale(mut vqt: Vqt) -> Vqt {
    if vqt.quality == Quality::Good {
        vqt.quality = Quality::Uncertain;
    }
    vqt
}

// ── Reading from the broadcast channel ────────────────────────────────────────

/// The current message for `topic`, or None if nothing arrives within `timeout`.
///
/// The broker answers a subscription with its retained copy first, so after one
/// this waits up to `live_wait` for the publisher itself, then settles for it.
pub async fn await_reading(
    rx: &mut broadcast::Receiver<ReceivedMessage>,
    topic: &str,
    timeout: Duration,
    live_wait: Duration,
) -> Option<ReceivedMessage> {
    let mut retained = None;
    let mut deadline = tokio::time::Instant::now() + timeout;
    loop {
        match tokio::time::timeout_at(deadline, rx.recv()).await {
            Ok(Ok(msg)) if msg.topic == topic => {
                if !msg.retain {
                    return Some(msg);
                }
                // Only the first copy starts the wait: other calls subscribing
                // to the topic make the broker send more.
                if retained.is_none() {
                    deadline = deadline.min(tokio::time::Instant::now() + live_wait);
                }
                retained = Some(msg);
            }
            Ok(Ok(_)) | Ok(Err(broadcast::error::RecvError::Lagged(_))) => continue,
            Ok(Err(broadcast::error::RecvError::Closed)) | Err(_) => return retained,
        }
    }
}

/// The latest message per topic seen during `duration`. A retained copy never
/// replaces a live message: the broker sends one to every listener whenever any
/// call subscribes.
pub async fn collect_latest(
    rx: &mut broadcast::Receiver<ReceivedMessage>,
    duration: Duration,
) -> HashMap<String, ReceivedMessage> {
    let mut seen: HashMap<String, ReceivedMessage> = HashMap::new();
    let _ = tokio::time::timeout(duration, async {
        loop {
            match rx.recv().await {
                Ok(msg) => {
                    let have_live = seen.get(&msg.topic).is_some_and(|m| !m.retain);
                    if !(msg.retain && have_live) {
                        seen.insert(msg.topic.clone(), msg);
                    }
                }
                Err(broadcast::error::RecvError::Lagged(n)) => {
                    tracing::warn!("receiver lagged, missed {n} messages");
                }
                Err(broadcast::error::RecvError::Closed) => break,
            }
        }
    })
    .await;
    seen
}

// ── Subscriptions ─────────────────────────────────────────────────────────────

/// Topic filters in use, with the number of calls using each. All calls share
/// one client, and an UNSUBSCRIBE ends the filter for every one of them.
#[derive(Clone, Default)]
pub struct Subscriptions(Arc<Mutex<HashMap<String, usize>>>);

/// One call's use of a topic filter. Released on drop, so a cancelled call
/// can't leave it subscribed.
pub struct Subscription {
    users: Subscriptions,
    client: AsyncClient,
    filter: String,
}

impl Subscriptions {
    /// Subscribe to `filter`. Always sends SUBSCRIBE, even if another call has
    /// the filter: that is what makes the broker send its retained messages.
    pub async fn open(
        &self,
        client: &AsyncClient,
        filter: &str,
    ) -> Result<Subscription, ClientError> {
        *self
            .0
            .lock()
            .unwrap()
            .entry(filter.to_string())
            .or_insert(0) += 1;
        let subscription = Subscription {
            users: self.clone(),
            client: client.clone(),
            filter: filter.to_string(),
        };
        client.subscribe(filter, QoS::AtMostOnce).await?;
        Ok(subscription)
    }
}

impl Drop for Subscription {
    fn drop(&mut self) {
        let mut users = self.users.0.lock().unwrap();
        let Some(count) = users.get_mut(&self.filter) else {
            return;
        };
        *count -= 1;
        if *count == 0 {
            users.remove(&self.filter);
            // Sent under the lock, so it can't overtake a new call's SUBSCRIBE.
            // If the queue is full the filter stays subscribed: extra traffic,
            // not wrong values.
            if let Err(e) = self.client.try_unsubscribe(&self.filter) {
                tracing::warn!("could not unsubscribe '{}': {e}", self.filter);
            }
        }
    }
}

// ── Topology config ───────────────────────────────────────────────────────────
//
// Loaded from topology.yaml at connect time.
//
// Example topology.yaml:
//
//   tags:
//     - tag_id: "factory/pump01/flow_rate"
//       name: "Pump 01 Flow Rate"
//       description: "Inlet pump volumetric flow"
//       units: "m3/h"
//       data_type: "float"
//       writable: false
//       process_area: "raw_water"
//       equipment_id: "pump_01"
//       normal_range:
//         min: 0.0
//         max: 500.0
//
//   write_permissions:
//     "factory/pump01/speed_setpoint":
//       min: 0.0
//       max: 60.0
//       units: "Hz"

#[derive(Debug, Deserialize)]
pub struct TopologyTag {
    pub tag_id: String,
    pub name: String,
    #[serde(default)]
    pub description: String,
    #[serde(default)]
    pub units: String,
    #[serde(default = "default_data_type")]
    pub data_type: String,
    #[serde(default)]
    pub writable: bool,
    #[serde(default)]
    pub process_area: String,
    #[serde(default)]
    pub equipment_id: String,
    pub normal_range: Option<TopologyRange>,
}

fn default_data_type() -> String {
    "float".to_string()
}

#[derive(Debug, Deserialize)]
pub struct TopologyRange {
    pub min: f64,
    pub max: f64,
}

#[derive(Debug, Clone, Deserialize, Default)]
pub struct WritePermission {
    pub min: Option<f64>,
    pub max: Option<f64>,
    pub units: Option<String>,
}

#[derive(Debug, Deserialize, Default)]
pub struct TopologyConfig {
    #[serde(default)]
    pub tags: Vec<TopologyTag>,
    #[serde(default)]
    pub write_permissions: HashMap<String, WritePermission>,
}

pub fn load_topology() -> TopologyConfig {
    let candidates = ["topology.yaml", "topology.yml", "../topology.yaml"];
    for path in &candidates {
        if let Ok(content) = std::fs::read_to_string(path) {
            match serde_yaml::from_str::<TopologyConfig>(&content) {
                Ok(config) => {
                    tracing::info!("loaded topology from {path}");
                    return config;
                }
                Err(e) => tracing::warn!("failed to parse {path}: {e}"),
            }
        }
    }
    tracing::warn!("no topology.yaml found — discover_tags returns scan cache; all writes denied");
    TopologyConfig::default()
}

// ── Active connection ─────────────────────────────────────────────────────────

pub struct MqttConnection {
    pub client: AsyncClient,
    pub handle: JoinHandle<()>,
    pub host: String,
    pub port: u16,
    pub protocol_version: String,
    pub connected_at: Instant,
    /// Latest VQT per topic, updated by the event loop background task.
    pub cache: Arc<RwLock<HashMap<String, Vqt>>>,
    /// Broadcast channel used by read_tag and scan to receive incoming messages.
    pub msg_tx: broadcast::Sender<ReceivedMessage>,
    pub subscriptions: Subscriptions,
    pub writes: Writes,
    pub status_rx: watch::Receiver<ConnStatus>,
    pub last_error: Arc<Mutex<Option<String>>>,
    pub topology: TopologyConfig,
}

// ── Writes ────────────────────────────────────────────────────────────────────

/// Writes waiting for the broker's acknowledgement.
///
/// rumqttc doesn't say which packet ID a publish got, only the IDs in the order
/// it sent them. So `send()` queues the publish and the entry under one lock,
/// which keeps `waiting` in the order the event loop sends.
#[derive(Clone, Default)]
pub struct Writes(Arc<Mutex<WriteState>>);

#[derive(Default)]
struct WriteState {
    connected: bool,
    waiting: Vec<Waiting>,
}

struct Waiting {
    /// None until the event loop has sent the publish.
    packet_id: Option<u16>,
    done: oneshot::Sender<()>,
}

impl WriteState {
    fn sent(&mut self, packet_id: u16) {
        if let Some(next) = self.waiting.iter_mut().find(|w| w.packet_id.is_none()) {
            next.packet_id = Some(packet_id);
        }
    }

    fn acknowledged(&mut self, packet_id: u16) {
        let found = self
            .waiting
            .iter()
            .position(|w| w.packet_id == Some(packet_id));
        if let Some(i) = found {
            // The caller may have stopped waiting.
            let _ = self.waiting.remove(i).done.send(());
        }
    }
}

impl Writes {
    /// Queue a publish. The receiver resolves when the broker acknowledges it,
    /// and fails if the connection drops first. An error means nothing was sent.
    pub fn send(
        &self,
        client: &AsyncClient,
        topic: &str,
        payload: &str,
    ) -> Result<oneshot::Receiver<()>, String> {
        let mut state = self.0.lock().unwrap();
        if !state.connected {
            return Err("the connection to the broker is down".into());
        }
        client
            .try_publish(topic, QoS::AtLeastOnce, false, payload)
            .map_err(|e| e.to_string())?;
        let (done, outcome) = oneshot::channel();
        state.waiting.push(Waiting {
            packet_id: None,
            done,
        });
        Ok(outcome)
    }

    pub fn connected(&self) {
        self.0.lock().unwrap().connected = true;
    }

    /// The event loop sent the next queued publish.
    pub fn sent(&self, packet_id: u16) {
        self.0.lock().unwrap().sent(packet_id);
    }

    pub fn acknowledged(&self, packet_id: u16) {
        self.0.lock().unwrap().acknowledged(packet_id);
    }

    /// The connection dropped: give up on every write, and take them out of
    /// rumqttc so none goes out after a reconnect.
    pub fn dropped(&self, event_loop: &mut EventLoop) {
        let mut state = self.0.lock().unwrap();
        // A failed attempt to connect has no writes to give up on, and `clean()`
        // would move queued subscriptions to where a new session discards them.
        if !state.connected {
            return;
        }
        state.connected = false;
        // Events rumqttc hadn't handed over yet. Left there, an old packet ID or
        // acknowledgement would be matched to a write on the next connection.
        event_loop.state.events.retain(|event| match event {
            Event::Outgoing(Outgoing::Publish(packet_id)) => {
                state.sent(*packet_id);
                false
            }
            Event::Incoming(Packet::PubAck(ack)) => {
                state.acknowledged(ack.pkid);
                false
            }
            _ => true,
        });
        event_loop.clean();
        event_loop
            .pending
            .retain(|request| !matches!(request, Request::Publish(_)));
        // A publish held back because its packet ID was still in use.
        event_loop.state.collision = None;
        state.waiting.clear();
    }
}

/// What is known about a write that left the adapter.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum WriteOutcome {
    /// The broker has the message.
    Acknowledged,
    /// The broker may or may not have it.
    Unknown,
}

impl WriteOutcome {
    fn as_str(self) -> &'static str {
        match self {
            Self::Acknowledged => "acknowledged",
            Self::Unknown => "unknown",
        }
    }
}

/// Publish a write and wait for the broker to acknowledge it. `audit` runs once
/// for every write that was sent, even if the caller is cancelled meanwhile.
pub async fn write_and_confirm(
    writes: &Writes,
    client: &AsyncClient,
    tag_id: &str,
    payload: &str,
    timeout: Duration,
    audit: impl FnOnce(WriteOutcome) + Send + 'static,
) -> Result<(), AdapterError> {
    let error = |code, message| AdapterError {
        code,
        message,
        tag_id: Some(tag_id.to_string()),
    };
    let acknowledged = writes.send(client, tag_id, payload).map_err(|e| {
        error(
            ErrorCode::ConnectionError,
            format!("Write to '{tag_id}' refused, nothing was sent: {e}"),
        )
    })?;
    // Its own task: a cancelled call drops this future, but the write is out.
    let confirmation = tokio::spawn(async move {
        let result = tokio::time::timeout(timeout, acknowledged).await;
        audit(match result {
            Ok(Ok(())) => WriteOutcome::Acknowledged,
            _ => WriteOutcome::Unknown,
        });
        result
    });
    let (code, cause) = match confirmation.await {
        Ok(Ok(Ok(()))) => return Ok(()),
        Ok(Err(_)) => (
            ErrorCode::Timeout,
            format!("the broker did not acknowledge it within {timeout:?}"),
        ),
        _ => (
            ErrorCode::ConnectionError,
            "the connection dropped before the broker acknowledged it".into(),
        ),
    };
    Err(error(
        code,
        format!(
            "'{tag_id}' may or may not have been written: {cause}. \
             Read the tag before writing again."
        ),
    ))
}

// ── Client ID ─────────────────────────────────────────────────────────────────

/// The client ID every instance used by default before fieldworks-adapters#29.
/// Still the default with `clean_session: false`: the broker files a saved
/// session under its client ID, so a new one each start would never find it.
pub const FIXED_CLIENT_ID: &str = "fieldworks-mqtt-mcp";

/// A new client ID. A broker drops a client when another connects with the same
/// ID, so two instances must not share one. 18 letters and digits: MQTT 3.1.1
/// only obliges brokers to accept up to 23 of them.
pub fn new_client_id() -> String {
    // The standard library seeds each RandomState from the operating system.
    let random = RandomState::new().build_hasher().finish();
    format!("fieldworks{:08x}", random as u32)
}

/// This process's client ID, for a caller that doesn't set one.
pub fn default_client_id() -> &'static str {
    static ID: OnceLock<String> = OnceLock::new();
    ID.get_or_init(new_client_id)
}

// ── Reconnecting ──────────────────────────────────────────────────────────────

/// Waits before each reconnect in a row; the last one repeats.
const RECONNECT_WAITS: [Duration; 6] = [
    Duration::ZERO,
    Duration::from_millis(250),
    Duration::from_millis(500),
    Duration::from_secs(1),
    Duration::from_secs(2),
    Duration::from_secs(5),
];
/// A connection that lasted this long was a working one.
const STABLE: Duration = Duration::from_secs(10);
/// This many short connections in a row look like a client ID clash.
const CLASH_DROPS: u32 = 3;

/// How long to wait before reconnecting, and whether the drops look like two
/// clients taking one ID from each other.
///
/// Only a connection that lasts resets the wait. In a clash every connect
/// succeeds, so resetting on success would keep the loop tight.
#[derive(Default)]
pub struct Reconnect {
    connected_at: Option<Instant>,
    drops: usize,
    short_connections: u32,
}

/// What to do about one dropped or failed connection.
#[derive(Debug, PartialEq)]
pub struct Dropped {
    pub wait: Duration,
    /// Another client may be using this ID.
    pub clash: bool,
    /// `clash` has just become true.
    pub warn: bool,
}

impl Reconnect {
    pub fn connected(&mut self, now: Instant) {
        self.connected_at = Some(now);
    }

    /// A connection dropped, or an attempt to connect failed.
    pub fn dropped(&mut self, now: Instant) -> Dropped {
        match self.connected_at.take() {
            Some(at) if now.duration_since(at) >= STABLE => *self = Self::default(),
            Some(_) => self.short_connections += 1,
            None => self.short_connections = 0,
        }
        let wait = RECONNECT_WAITS[self.drops.min(RECONNECT_WAITS.len() - 1)];
        self.drops += 1;
        Dropped {
            wait,
            clash: self.short_connections >= CLASH_DROPS,
            warn: self.short_connections == CLASH_DROPS,
        }
    }
}

// ── Event loop task ───────────────────────────────────────────────────────────

/// Runs in a background tokio task. Drives the rumqttc event loop and:
/// - Signals ConnAck via the watch channel so connect() can wait for confirmation.
/// - Updates the topic cache on every incoming PUBLISH.
/// - Broadcasts each incoming PUBLISH to all active read_tag / scan receivers.
/// - Reconnects after a drop, waiting longer each time (see `Reconnect`).
pub async fn run_event_loop(
    mut event_loop: EventLoop,
    cache: Arc<RwLock<HashMap<String, Vqt>>>,
    msg_tx: broadcast::Sender<ReceivedMessage>,
    status_tx: watch::Sender<ConnStatus>,
    last_error: Arc<Mutex<Option<String>>>,
    writes: Writes,
) {
    let client_id = event_loop.mqtt_options.client_id();
    let mut reconnect = Reconnect::default();
    loop {
        match event_loop.poll().await {
            Ok(Event::Incoming(Packet::ConnAck(_))) => {
                reconnect.connected(Instant::now());
                writes.connected();
                let _ = status_tx.send(ConnStatus::Connected);
                tracing::info!("mqtt: connected");
            }
            Ok(Event::Incoming(Packet::Publish(p))) => {
                let timestamp = Utc::now().to_rfc3339_opts(SecondsFormat::Millis, true);
                let payload_str = String::from_utf8_lossy(&p.payload).to_string();
                let msg = ReceivedMessage {
                    topic: p.topic,
                    payload: payload_str,
                    timestamp,
                    retain: p.retain,
                };

                cache
                    .write()
                    .unwrap()
                    .insert(msg.topic.clone(), msg.to_vqt());

                let _ = msg_tx.send(msg);
            }
            Ok(Event::Outgoing(Outgoing::Publish(packet_id))) => writes.sent(packet_id),
            Ok(Event::Incoming(Packet::PubAck(ack))) => writes.acknowledged(ack.pkid),
            Ok(Event::Incoming(Packet::Disconnect)) => {
                let _ = status_tx.send(ConnStatus::Error("disconnected by broker".into()));
                tracing::info!("mqtt: disconnected by broker");
            }
            Err(e) => {
                writes.dropped(&mut event_loop);
                let mut msg = e.to_string();
                let dropped = reconnect.dropped(Instant::now());
                if dropped.clash {
                    msg = format!(
                        "{msg}; the connection keeps dropping, another client may be using \
                         client ID '{client_id}'"
                    );
                }
                // Once per clash: it can go on for as long as both clients run.
                if dropped.warn || !dropped.clash {
                    tracing::warn!("mqtt event loop error: {msg}");
                }
                let _ = status_tx.send(ConnStatus::Error(msg.clone()));
                *last_error.lock().unwrap() = Some(msg);
                // The next poll reconnects.
                tokio::time::sleep(dropped.wait).await;
            }
            _ => {}
        }
    }
}

// ── Payload parsing ───────────────────────────────────────────────────────────

/// Parse an MQTT payload bytes into a VQT.
///
/// Supported payload formats (tried in order):
/// 1. JSON object with a `"value"` key:
///    `{"value": 42.3, "quality": "good", "timestamp": "...", "units": "bar"}`
/// 2. Raw float string: `"42.3"`
/// 3. Raw bool-like string: `"true"`, `"false"`, `"1"`, `"0"`, `"on"`, `"off"`, …
/// 4. Arbitrary string (falls through as TagValue::Text).
pub fn parse_mqtt_payload(topic: &str, payload: &str, timestamp: &str) -> Vqt {
    // JSON with "value" key
    if let Ok(json) = serde_json::from_str::<serde_json::Value>(payload) {
        if let Some(v) = json.get("value") {
            let value = json_to_tag_value(v, payload);
            let quality = json
                .get("quality")
                .and_then(|q| q.as_str())
                .map(str_to_quality)
                .unwrap_or(Quality::Good);
            let ts = json
                .get("timestamp")
                .and_then(|t| t.as_str())
                .unwrap_or(timestamp)
                .to_string();
            let units = json
                .get("units")
                .and_then(|u| u.as_str())
                .unwrap_or("")
                .to_string();
            return Vqt {
                tag_id: topic.to_string(),
                value,
                quality,
                timestamp: ts,
                units,
            };
        }
    }

    let s = payload.trim();

    if let Ok(f) = s.parse::<f64>() {
        return Vqt {
            tag_id: topic.to_string(),
            value: TagValue::Float(f),
            quality: Quality::Good,
            timestamp: timestamp.to_string(),
            units: String::new(),
        };
    }

    match s.to_ascii_lowercase().as_str() {
        "true" | "1" | "on" | "open" | "active" | "high" => {
            return Vqt {
                tag_id: topic.to_string(),
                value: TagValue::Bool(true),
                quality: Quality::Good,
                timestamp: timestamp.to_string(),
                units: String::new(),
            };
        }
        "false" | "0" | "off" | "closed" | "inactive" | "low" => {
            return Vqt {
                tag_id: topic.to_string(),
                value: TagValue::Bool(false),
                quality: Quality::Good,
                timestamp: timestamp.to_string(),
                units: String::new(),
            };
        }
        _ => {}
    }

    Vqt {
        tag_id: topic.to_string(),
        value: TagValue::Text(payload.to_string()),
        quality: Quality::Good,
        timestamp: timestamp.to_string(),
        units: String::new(),
    }
}

fn json_to_tag_value(v: &serde_json::Value, fallback: &str) -> TagValue {
    if let Some(f) = v.as_f64() {
        TagValue::Float(f)
    } else if let Some(b) = v.as_bool() {
        TagValue::Bool(b)
    } else if let Some(s) = v.as_str() {
        TagValue::Text(s.to_string())
    } else {
        TagValue::Text(fallback.to_string())
    }
}

pub fn str_to_quality(s: &str) -> Quality {
    match s {
        "good" => Quality::Good,
        "uncertain" => Quality::Uncertain,
        _ => Quality::Bad,
    }
}

// ── Tag descriptor helpers ────────────────────────────────────────────────────

pub fn topology_tag_to_descriptor(t: &TopologyTag) -> TagDescriptor {
    TagDescriptor {
        tag_id: t.tag_id.clone(),
        name: t.name.clone(),
        description: t.description.clone(),
        units: t.units.clone(),
        data_type: t.data_type.clone(),
        writable: t.writable,
        process_area: t.process_area.clone(),
        equipment_id: t.equipment_id.clone(),
        normal_range: t.normal_range.as_ref().map(|r| NormalRange {
            min: r.min,
            max: r.max,
        }),
    }
}

pub fn vqt_to_descriptor(vqt: &Vqt) -> TagDescriptor {
    let data_type = match &vqt.value {
        TagValue::Float(_) => "float",
        TagValue::Bool(_) => "boolean",
        TagValue::Text(_) => "string",
    }
    .to_string();
    TagDescriptor {
        tag_id: vqt.tag_id.clone(),
        name: vqt
            .tag_id
            .split('/')
            .next_back()
            .unwrap_or(&vqt.tag_id)
            .to_string(),
        description: String::new(),
        units: vqt.units.clone(),
        data_type,
        writable: false,
        process_area: String::new(),
        equipment_id: String::new(),
        normal_range: None,
    }
}

// ── Topic tree builder ────────────────────────────────────────────────────────

/// Build a nested JSON object from a flat topic → leaf map.
/// `"factory/pump01/flow"` becomes `{"factory": {"pump01": {"flow": <leaf>}}}`.
pub fn build_topic_tree(
    topics: impl IntoIterator<Item = (String, serde_json::Value)>,
) -> serde_json::Value {
    let mut root = serde_json::Map::new();
    for (topic, leaf) in topics {
        let parts: Vec<&str> = topic.split('/').collect();
        insert_path(&mut root, &parts, leaf);
    }
    serde_json::Value::Object(root)
}

fn insert_path(
    node: &mut serde_json::Map<String, serde_json::Value>,
    path: &[&str],
    value: serde_json::Value,
) {
    match path {
        [] => {}
        [leaf] => {
            node.insert(leaf.to_string(), value);
        }
        [head, tail @ ..] => {
            let child = node
                .entry(head.to_string())
                .or_insert_with(|| serde_json::Value::Object(serde_json::Map::new()));
            if let serde_json::Value::Object(m) = child {
                insert_path(m, tail, value);
            }
        }
    }
}

// ── Audit log ─────────────────────────────────────────────────────────────────

/// Append a write event to `write_audit.jsonl` (append-only, one JSON object per line).
/// Pure validation for write_tag. Extracted so it can be unit-tested without a live connection.
pub fn validate_write(
    perm: &WritePermission,
    value: &serde_json::Value,
    units: &str,
    tag_id: &str,
) -> Result<WriteValue, AdapterError> {
    let write_value = if let Some(f) = value.as_f64() {
        if let Some(min) = perm.min {
            if f < min {
                return Err(AdapterError {
                    code: ErrorCode::InvalidValue,
                    message: format!(
                        "Value {f} is below the configured minimum {min} for '{tag_id}'."
                    ),
                    tag_id: Some(tag_id.to_string()),
                });
            }
        }
        if let Some(max) = perm.max {
            if f > max {
                return Err(AdapterError {
                    code: ErrorCode::InvalidValue,
                    message: format!(
                        "Value {f} exceeds the configured maximum {max} for '{tag_id}'."
                    ),
                    tag_id: Some(tag_id.to_string()),
                });
            }
        }
        WriteValue::Float(f)
    } else if let Some(b) = value.as_bool() {
        WriteValue::Bool(b)
    } else {
        return Err(AdapterError {
            code: ErrorCode::InvalidValue,
            message: "write_tag value must be a number or boolean. String values are not writable."
                .into(),
            tag_id: Some(tag_id.to_string()),
        });
    };

    if let Some(ref configured_units) = perm.units {
        if !configured_units.is_empty() && configured_units != units {
            return Err(AdapterError {
                code: ErrorCode::InvalidValue,
                message: format!(
                    "Units mismatch for '{tag_id}': expected '{configured_units}', got '{units}'."
                ),
                tag_id: Some(tag_id.to_string()),
            });
        }
    }

    Ok(write_value)
}

/// One line of `write_audit.jsonl`.
fn audit_entry(
    tag_id: &str,
    value: &serde_json::Value,
    units: &str,
    operator_id: &str,
    reason: &str,
    outcome: WriteOutcome,
) -> serde_json::Value {
    serde_json::json!({
        "timestamp": Utc::now().to_rfc3339_opts(SecondsFormat::Millis, true),
        "tag_id": tag_id,
        "value": value,
        "units": units,
        "operator_id": operator_id,
        "reason": reason,
        "outcome": outcome.as_str(),
    })
}

pub fn log_write_audit(
    tag_id: &str,
    value: &serde_json::Value,
    units: &str,
    operator_id: &str,
    reason: &str,
    outcome: WriteOutcome,
) {
    use std::io::Write;
    let entry = audit_entry(tag_id, value, units, operator_id, reason, outcome);
    match std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open("write_audit.jsonl")
    {
        Ok(mut f) => {
            let _ = writeln!(f, "{entry}");
        }
        Err(e) => tracing::error!("failed to write audit log: {e}"),
    }
}

// ── Tests ─────────────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests;
