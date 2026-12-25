#![allow(dead_code)]

use crate::connection::{
    self, await_reading, build_topic_tree, collect_latest, load_topology, log_write_audit,
    topology_tag_to_descriptor, validate_write, vqt_to_descriptor, write_and_confirm, ConnStatus,
    MqttConnection, ReceivedMessage, Subscriptions, Writes,
};
use chrono::{SecondsFormat, Utc};
use fieldworks_adapter_core::*;
use rmcp::{
    handler::server::{router::tool::ToolRouter, wrapper::Parameters},
    model::{CallToolResult, Implementation, ProtocolVersion, ServerCapabilities, ServerConfig},
    schemars, tool, tool_handler, tool_router, ErrorData as McpError, ServerHandler,
};
use rumqttc::{AsyncClient, MqttOptions};
use serde_json::json;
use std::{
    collections::HashMap,
    sync::{Arc, Mutex, RwLock},
    time::{Duration, Instant},
};
use tokio::sync::{broadcast, watch};

// ── Parameter structs ─────────────────────────────────────────────────────────

#[derive(Debug, serde::Deserialize, schemars::JsonSchema)]
struct ConnectParams {
    #[schemars(description = "Hostname or IP address of the MQTT broker.")]
    host: String,
    #[schemars(description = "Port number. Typically 1883 (plain) or 8883 (TLS).")]
    port: u16,
    #[schemars(description = "Connection timeout in milliseconds. Default 5000.")]
    timeout_ms: Option<u32>,
    #[schemars(description = "Protocol-specific options object. Supported keys: \
        client_id (string), username (string), password (string), \
        keep_alive_secs (integer), clean_session (bool). \
        client_id must be unique on the broker; the default is, so set it only if the broker \
        restricts client IDs or clean_session is false.")]
    options: Option<serde_json::Value>,
}

#[derive(Debug, serde::Deserialize, schemars::JsonSchema)]
struct DisconnectParams {
    #[schemars(description = "Human-readable reason for disconnection. Logged to audit trail.")]
    reason: Option<String>,
}

#[derive(Debug, serde::Deserialize, schemars::JsonSchema)]
struct DiscoverTagsParams {
    #[schemars(
        description = "Filter to tags belonging to this process area. Must match a process_area in topology.yaml."
    )]
    process_area: Option<String>,
    #[schemars(description = "Filter to tags belonging to this equipment instance.")]
    equipment_id: Option<String>,
    #[schemars(
        description = "Include extended metadata (description, normal range). Default true."
    )]
    include_metadata: Option<bool>,
}

#[derive(Debug, serde::Deserialize, schemars::JsonSchema)]
struct ScanParams {
    #[schemars(
        description = "MQTT wildcard subscription pattern. Supports + (single level) and # (multi-level). Default: #"
    )]
    topic_pattern: Option<String>,
    #[schemars(description = "Observation window in milliseconds. Default 5000.")]
    scan_duration_ms: Option<u32>,
}

#[derive(Debug, serde::Deserialize, schemars::JsonSchema)]
struct GetTopicTreeParams {
    #[schemars(
        description = "Topic prefix to scope the tree (e.g. 'factory/pump01'). Default: empty (full tree)."
    )]
    topic_prefix: Option<String>,
    #[schemars(
        description = "Include current VQT values for leaf nodes. Significantly increases response size. Default false."
    )]
    include_values: Option<bool>,
}

#[derive(Debug, serde::Deserialize, schemars::JsonSchema)]
struct ReadTagParams {
    #[schemars(
        description = "Tag identifier (MQTT topic path) as returned by discover_tags or scan."
    )]
    tag_id: String,
}

#[derive(Debug, serde::Deserialize, schemars::JsonSchema)]
struct ReadTagHistoryParams {
    #[schemars(description = "Tag identifier.")]
    tag_id: String,
    #[schemars(description = "Window start. ISO 8601 UTC. Example: 2024-01-15T08:00:00.000Z")]
    start_time: String,
    #[schemars(description = "Window end. ISO 8601 UTC. Example: 2024-01-15T09:00:00.000Z")]
    end_time: String,
    #[schemars(
        description = "Maximum data points to return. Adapter may downsample to fit. Default 1000."
    )]
    max_points: Option<u32>,
    #[schemars(
        description = "Quality filter: good or good_or_uncertain. Default: no filter (all quality levels returned)."
    )]
    quality_filter: Option<String>,
}

#[derive(Debug, serde::Deserialize, schemars::JsonSchema)]
struct WriteTagParams {
    #[schemars(description = "Tag identifier. Must appear in topology write_permissions.")]
    tag_id: String,
    #[schemars(
        description = "Value to write: number or boolean. Strings are not writable. \
        Must be within the configured engineering range."
    )]
    value: serde_json::Value,
    #[schemars(
        description = "Engineering units of the provided value. Validated against tag configuration."
    )]
    units: String,
    #[schemars(
        description = "Identifier of the operator who approved this write. Logged to audit trail."
    )]
    operator_id: String,
    #[schemars(description = "Human-readable reason for the write. Logged to audit trail.")]
    reason: String,
}

// ── Helpers ───────────────────────────────────────────────────────────────────

fn fw_error(err: AdapterError) -> CallToolResult {
    CallToolResult::structured_error(json!({ "error": err }))
}

fn not_connected(tag_id: Option<&str>) -> CallToolResult {
    fw_error(AdapterError {
        code: ErrorCode::ConnectionError,
        message: "Not connected to an MQTT broker. Call connect first.".into(),
        tag_id: tag_id.map(str::to_string),
    })
}

/// One `scan` result: the reading, whether it is old, and whether it is the
/// broker's stored copy.
fn scan_entry(msg: &ReceivedMessage) -> serde_json::Value {
    let vqt = msg.to_vqt();
    json!({
        "topic": msg.topic,
        "last_value": vqt.value,
        "quality": vqt.quality,
        "timestamp": vqt.timestamp,
        "stale": vqt.stale,
        "retain": msg.retain,
    })
}

/// A value from the cache, for when no message arrived.
fn from_cache(vqt: Vqt) -> Vqt {
    vqt.mark_stale()
}

/// How long `write_tag` waits for the broker's acknowledgement.
const WRITE_TIMEOUT: Duration = Duration::from_secs(5);
/// How long `read_tag` waits for any message.
const READ_TIMEOUT: Duration = Duration::from_secs(10);
/// How long `read_tag` waits for a live message once it has the retained one.
/// A topic published less often than this reads as uncertain.
const LIVE_WAIT: Duration = Duration::from_secs(3);

fn now_iso() -> String {
    Utc::now().to_rfc3339_opts(SecondsFormat::Millis, true)
}

const CAPABILITIES: &[&str] = &[
    "connect",
    "disconnect",
    "discover_tags",
    "scan",
    "get_topic_tree",
    "read_tag",
    "read_tag_history",
    "write_tag",
    "get_server_info",
];

// ── Server struct ─────────────────────────────────────────────────────────────

#[derive(Clone)]
pub struct MqttMcpServer {
    inner: Arc<tokio::sync::Mutex<Option<MqttConnection>>>,
    tool_router: ToolRouter<MqttMcpServer>,
}

impl MqttMcpServer {
    pub fn new() -> Self {
        Self {
            inner: Arc::new(tokio::sync::Mutex::new(None)),
            tool_router: Self::tool_router(),
        }
    }
}

// ── Tool implementations ──────────────────────────────────────────────────────

#[tool_router]
impl MqttMcpServer {
    // ── connect ───────────────────────────────────────────────────────────────

    #[tool(
        description = "Establish connection to the MQTT broker. If already connected, the existing connection is replaced.",
        annotations(
            read_only_hint = false,
            destructive_hint = false,
            idempotent_hint = true,
            open_world_hint = true
        )
    )]
    async fn connect(
        &self,
        Parameters(ConnectParams {
            host,
            port,
            timeout_ms,
            options,
        }): Parameters<ConnectParams>,
    ) -> Result<CallToolResult, McpError> {
        let mut inner = self.inner.lock().await;

        // Tear down any existing connection first.
        if let Some(old) = inner.take() {
            let _ = old.client.disconnect().await;
            old.handle.abort();
        }

        // Build MqttOptions from params + options blob.
        let clean_session = options
            .as_ref()
            .and_then(|o| o.get("clean_session"))
            .and_then(|v| v.as_bool())
            .unwrap_or(true);
        let client_id = client_id(&options, clean_session);
        let mut mqtt_opts = MqttOptions::new(client_id, &host, port);

        let keep_alive = options
            .as_ref()
            .and_then(|o| o.get("keep_alive_secs"))
            .and_then(|v| v.as_u64())
            .unwrap_or(60);
        mqtt_opts.set_keep_alive(Duration::from_secs(keep_alive));

        mqtt_opts.set_clean_session(clean_session);

        if let (Some(u), Some(p)) = (opt_str(&options, "username"), opt_str(&options, "password")) {
            mqtt_opts.set_credentials(u, p);
        }

        let (client, event_loop) = AsyncClient::new(mqtt_opts, 64);
        let cache = Arc::new(RwLock::new(HashMap::new()));
        let (msg_tx, _) = broadcast::channel(1024);
        let (status_tx, status_rx) = watch::channel(ConnStatus::Connecting);
        let last_error: Arc<Mutex<Option<String>>> = Arc::new(Mutex::new(None));

        let writes = Writes::default();
        let handle = tokio::spawn(connection::run_event_loop(
            event_loop,
            cache.clone(),
            msg_tx.clone(),
            status_tx,
            last_error.clone(),
            writes.clone(),
        ));

        // Wait for ConnAck or error within timeout.
        let timeout_dur = Duration::from_millis(timeout_ms.unwrap_or(5000) as u64);
        let mut wait_rx = status_rx.clone();

        let result = tokio::time::timeout(timeout_dur, async {
            loop {
                match &*wait_rx.borrow_and_update() {
                    ConnStatus::Connected => return Ok(()),
                    ConnStatus::Error(e) => return Err(e.clone()),
                    ConnStatus::Connecting => {}
                }
                if wait_rx.changed().await.is_err() {
                    return Err("connection channel closed".into());
                }
            }
        })
        .await;

        match result {
            Ok(Ok(())) => {}
            Ok(Err(e)) => {
                handle.abort();
                return Ok(fw_error(AdapterError {
                    code: ErrorCode::ConnectionError,
                    message: format!("Failed to connect to {host}:{port} — {e}"),
                    tag_id: None,
                }));
            }
            Err(_) => {
                handle.abort();
                return Ok(fw_error(AdapterError {
                    code: ErrorCode::Timeout,
                    message: format!(
                        "Connection to {host}:{port} timed out after {}ms",
                        timeout_ms.unwrap_or(5000)
                    ),
                    tag_id: None,
                }));
            }
        }

        let topology = load_topology();

        *inner = Some(MqttConnection {
            client,
            handle,
            host: host.clone(),
            port,
            protocol_version: "3.1.1".into(),
            connected_at: Instant::now(),
            cache,
            msg_tx,
            subscriptions: Subscriptions::default(),
            writes,
            status_rx,
            last_error,
            topology,
        });

        Ok(CallToolResult::structured(json!({
            "connected": true,
            "server_name": format!("{host}:{port}"),
            "protocol_version": "3.1.1",
            "timestamp": now_iso(),
        })))
    }

    // ── disconnect ────────────────────────────────────────────────────────────

    #[tool(
        description = "Cleanly terminate the connection to the MQTT broker. \
        Sends MQTT DISCONNECT before closing.",
        annotations(
            read_only_hint = false,
            destructive_hint = false,
            idempotent_hint = true,
            open_world_hint = true
        )
    )]
    async fn disconnect(
        &self,
        Parameters(DisconnectParams { reason }): Parameters<DisconnectParams>,
    ) -> Result<CallToolResult, McpError> {
        let mut inner = self.inner.lock().await;
        let ts = now_iso();

        match inner.take() {
            None => {
                // Already disconnected — return success, it's idempotent.
                Ok(CallToolResult::structured(json!({
                    "disconnected": true,
                    "timestamp": ts,
                })))
            }
            Some(conn) => {
                if let Some(r) = &reason {
                    tracing::info!("disconnect requested: {r}");
                }
                let _ = conn.client.disconnect().await;
                // Give the event loop ~50ms to flush the DISCONNECT packet.
                tokio::time::sleep(Duration::from_millis(50)).await;
                conn.handle.abort();

                Ok(CallToolResult::structured(json!({
                    "disconnected": true,
                    "timestamp": ts,
                })))
            }
        }
    }

    // ── discover_tags ─────────────────────────────────────────────────────────

    #[tool(
        description = "Enumerate available tags with metadata. Returns topology.yaml tags when present, \
        falling back to the in-memory topic cache populated by scan and read_tag. \
        Supports optional filtering by process_area or equipment_id.",
        annotations(read_only_hint = true, open_world_hint = true)
    )]
    async fn discover_tags(
        &self,
        Parameters(DiscoverTagsParams {
            process_area,
            equipment_id,
            include_metadata: _,
        }): Parameters<DiscoverTagsParams>,
    ) -> Result<CallToolResult, McpError> {
        let inner = self.inner.lock().await;
        match inner.as_ref() {
            None => return Ok(not_connected(None)),
            Some(conn) => {
                let mut tags: Vec<TagDescriptor> = if conn.topology.tags.is_empty() {
                    // No topology loaded — return the scan cache as thin descriptors.
                    conn.cache
                        .read()
                        .unwrap()
                        .values()
                        .map(vqt_to_descriptor)
                        .collect()
                } else {
                    conn.topology
                        .tags
                        .iter()
                        .map(topology_tag_to_descriptor)
                        .collect()
                };

                // Apply filters.
                if let Some(ref pa) = process_area {
                    tags.retain(|t| &t.process_area == pa);
                }
                if let Some(ref eq) = equipment_id {
                    tags.retain(|t| &t.equipment_id == eq);
                }

                Ok(CallToolResult::structured(json!({ "tags": tags })))
            }
        }
    }

    // ── scan ──────────────────────────────────────────────────────────────────

    #[tool(
        description = "Discover active MQTT topics by subscribing to a wildcard pattern and \
        collecting published messages over a defined observation window. \
        Returns the set of topics seen during the window with their last VQT. \
        Stale true means the value is old, whatever its timestamp says: with retain true, nothing \
        was published during the window and the value is the broker's stored copy. \
        Quality uncertain with stale false is a live value the publisher doubts.",
        annotations(read_only_hint = true, open_world_hint = true)
    )]
    async fn scan(
        &self,
        Parameters(ScanParams {
            topic_pattern,
            scan_duration_ms,
        }): Parameters<ScanParams>,
    ) -> Result<CallToolResult, McpError> {
        let (client, msg_tx, subs) = {
            let inner = self.inner.lock().await;
            match inner.as_ref() {
                None => return Ok(not_connected(None)),
                Some(c) => (c.client.clone(), c.msg_tx.clone(), c.subscriptions.clone()),
            }
        };

        let pattern = topic_pattern.as_deref().unwrap_or("#").to_string();
        let duration = Duration::from_millis(scan_duration_ms.unwrap_or(5000) as u64);

        // Subscribe to broadcast BEFORE the MQTT subscribe so we don't miss
        // the first flush of retained messages.
        let mut rx = msg_tx.subscribe();

        let _subscription = match subs.open(&client, &pattern).await {
            Ok(s) => s,
            Err(e) => {
                return Ok(fw_error(AdapterError {
                    code: ErrorCode::ConnectionError,
                    message: format!("Failed to subscribe to '{pattern}': {e}"),
                    tag_id: None,
                }))
            }
        };

        let seen = collect_latest(&mut rx, duration).await;
        let entries: Vec<serde_json::Value> = seen.values().map(scan_entry).collect();
        Ok(CallToolResult::structured(json!({ "entries": entries })))
    }

    // ── get_topic_tree ────────────────────────────────────────────────────────

    #[tool(
        description = "Return the complete MQTT topic address space as a nested hierarchical object. \
        Intentionally expensive — scans for the full duration. \
        Use for topology onboarding only, not at query runtime.",
        annotations(read_only_hint = true, open_world_hint = true)
    )]
    async fn get_topic_tree(
        &self,
        Parameters(GetTopicTreeParams {
            topic_prefix,
            include_values,
        }): Parameters<GetTopicTreeParams>,
    ) -> Result<CallToolResult, McpError> {
        let (client, msg_tx, subs) = {
            let inner = self.inner.lock().await;
            match inner.as_ref() {
                None => return Ok(not_connected(None)),
                Some(c) => (c.client.clone(), c.msg_tx.clone(), c.subscriptions.clone()),
            }
        };

        let prefix = topic_prefix.as_deref().unwrap_or("").to_string();
        let wildcard = if prefix.is_empty() {
            "#".to_string()
        } else {
            format!("{prefix}/#")
        };
        let include_vals = include_values.unwrap_or(false);

        // Use a longer window than scan — the tree is a full snapshot.
        let duration = Duration::from_millis(10_000);

        let mut rx = msg_tx.subscribe();

        let _subscription = match subs.open(&client, &wildcard).await {
            Ok(s) => s,
            Err(e) => {
                return Ok(fw_error(AdapterError {
                    code: ErrorCode::ConnectionError,
                    message: format!("Failed to subscribe to '{wildcard}': {e}"),
                    tag_id: None,
                }))
            }
        };

        let leaves: HashMap<String, serde_json::Value> = collect_latest(&mut rx, duration)
            .await
            .into_iter()
            .map(|(topic, msg)| {
                let leaf = if include_vals {
                    serde_json::to_value(msg.to_vqt()).unwrap()
                } else {
                    json!({ "tag_id": msg.topic })
                };
                (topic, leaf)
            })
            .collect();

        Ok(CallToolResult::structured(build_topic_tree(leaves)))
    }

    // ── read_tag ──────────────────────────────────────────────────────────────

    #[tool(
        description = "Read the current value of a single tag by its MQTT topic path. \
        Waits up to 10 seconds for a message. If the broker only has a stored (retained) value, \
        returns it after 3 seconds with quality uncertain and stale true: it may be old, whatever \
        its timestamp says. Stale false means the value is live. \
        Returns a VQT envelope. Quality is always present.",
        annotations(read_only_hint = true, open_world_hint = true)
    )]
    async fn read_tag(
        &self,
        Parameters(ReadTagParams { tag_id }): Parameters<ReadTagParams>,
    ) -> Result<CallToolResult, McpError> {
        let (client, cache, msg_tx, subs) = {
            let inner = self.inner.lock().await;
            match inner.as_ref() {
                None => return Ok(not_connected(Some(&tag_id))),
                Some(c) => (
                    c.client.clone(),
                    c.cache.clone(),
                    c.msg_tx.clone(),
                    c.subscriptions.clone(),
                ),
            }
        };

        // Subscribe to broadcast BEFORE the MQTT subscribe so we receive
        // the retained message that the broker pushes immediately after SUBSCRIBE.
        let mut rx = msg_tx.subscribe();

        let _subscription = match subs.open(&client, &tag_id).await {
            Ok(s) => s,
            Err(e) => {
                return Ok(fw_error(AdapterError {
                    code: ErrorCode::ConnectionError,
                    message: format!("Failed to subscribe to '{tag_id}': {e}"),
                    tag_id: Some(tag_id),
                }))
            }
        };

        match await_reading(&mut rx, &tag_id, READ_TIMEOUT, LIVE_WAIT).await {
            Some(msg) => Ok(CallToolResult::structured(
                serde_json::to_value(msg.to_vqt()).unwrap(),
            )),
            None => {
                // Timeout: check the cache as a last resort (may have a value from a prior scan).
                if let Some(cached) = cache.read().unwrap().get(&tag_id) {
                    return Ok(CallToolResult::structured(
                        serde_json::to_value(from_cache(cached.clone())).unwrap(),
                    ));
                }
                Ok(fw_error(AdapterError {
                    code: ErrorCode::Timeout,
                    message: format!(
                        "No message received for tag '{tag_id}' within 10 seconds. \
                        The topic may not exist or no publisher is active."
                    ),
                    tag_id: Some(tag_id),
                }))
            }
        }
    }

    // ── read_tag_history ──────────────────────────────────────────────────────

    #[tool(
        description = "Read a time-series for a tag over a defined window. \
        MQTT v3.1.1 does not provide native history. This adapter returns \
        HISTORY_UNAVAILABLE. Integrate a MQTT-backed historian (e.g. InfluxDB bridge) \
        and extend this method to support historical queries.",
        annotations(read_only_hint = true, open_world_hint = true)
    )]
    async fn read_tag_history(
        &self,
        Parameters(ReadTagHistoryParams { tag_id, .. }): Parameters<ReadTagHistoryParams>,
    ) -> Result<CallToolResult, McpError> {
        Ok(fw_error(AdapterError {
            code: ErrorCode::HistoryUnavailable,
            message: "MQTT v3.1.1 does not support native historical data. \
                      Bridge to a time-series store to enable read_tag_history."
                .into(),
            tag_id: Some(tag_id),
        }))
    }

    // ── write_tag ─────────────────────────────────────────────────────────────

    #[tool(
        description = "Write a value to an MQTT topic. Gated by topology write_permissions — \
        any tag not explicitly listed in write_permissions returns TAG_NOT_WRITABLE. \
        Requires operator_id and reason; both are logged to write_audit.jsonl. \
        Success means the broker acknowledged the message, not that the equipment \
        acted on it. If the error says the tag may or may not have been written, \
        read the tag before writing again.",
        annotations(
            read_only_hint = false,
            destructive_hint = true,
            open_world_hint = true
        )
    )]
    async fn write_tag(
        &self,
        Parameters(WriteTagParams {
            tag_id,
            value,
            units,
            operator_id,
            reason,
        }): Parameters<WriteTagParams>,
    ) -> Result<CallToolResult, McpError> {
        let (client, writes, topology_perm) = {
            let inner = self.inner.lock().await;
            match inner.as_ref() {
                None => return Ok(not_connected(Some(&tag_id))),
                Some(c) => {
                    let perm = c.topology.write_permissions.get(&tag_id).cloned();
                    (c.client.clone(), c.writes.clone(), perm)
                }
            }
        };

        let perm = match topology_perm {
            None => {
                return Ok(fw_error(AdapterError {
                    code: ErrorCode::TagNotWritable,
                    message: format!(
                        "Tag '{tag_id}' is not in topology write_permissions. \
                         Add it to topology.yaml to allow writes."
                    ),
                    tag_id: Some(tag_id),
                }));
            }
            Some(p) => p,
        };

        let write_value = match validate_write(&perm, &value, &units, &tag_id) {
            Ok(v) => v,
            Err(e) => return Ok(fw_error(e)),
        };

        let timestamp = now_iso();

        // Publish to the MQTT topic. Payload is a JSON object so downstream
        // subscribers (and this adapter's own parse_mqtt_payload) can decode it.
        let payload = json!({
            "value": value,
            "quality": "good",
            "timestamp": timestamp,
            "units": units,
        })
        .to_string();

        // The audit log entry is mandatory per conformance requirements.
        let audit = {
            let (tag_id, units) = (tag_id.clone(), units.clone());
            let operator_id = operator_id.clone();
            move |outcome| log_write_audit(&tag_id, &value, &units, &operator_id, &reason, outcome)
        };
        if let Err(e) =
            write_and_confirm(&writes, &client, &tag_id, &payload, WRITE_TIMEOUT, audit).await
        {
            return Ok(fw_error(e));
        }

        Ok(CallToolResult::structured(json!({
            "tag_id": tag_id,
            "value_written": write_value,
            "quality": Quality::Good,
            "timestamp": timestamp,
            "units": units,
            "operator_id": operator_id,
        })))
    }

    // ── get_server_info ───────────────────────────────────────────────────────

    #[tool(
        description = "Return metadata about this adapter and its current connection state. \
        Called by Cascade on initialization to discover available protocol surfaces and health.",
        annotations(read_only_hint = true, open_world_hint = true)
    )]
    async fn get_server_info(&self) -> Result<CallToolResult, McpError> {
        let inner = self.inner.lock().await;
        match inner.as_ref() {
            None => Ok(CallToolResult::structured(json!({
                "server_name": "mqtt-mcp",
                "protocol": "MQTT",
                "protocol_version": "unknown",
                "connected": false,
                "connection_state": "disconnected",
                "capabilities": CAPABILITIES,
                "uptime_seconds": 0,
                "last_error": null,
            }))),
            Some(conn) => {
                let status = conn.status_rx.borrow().clone();
                let last_error = conn.last_error.lock().unwrap().clone();
                let uptime = conn.connected_at.elapsed().as_secs();

                let (connected, conn_state) = match &status {
                    ConnStatus::Connected => (true, "connected".to_string()),
                    ConnStatus::Connecting => (false, "connecting".to_string()),
                    ConnStatus::Error(e) => (false, format!("error: {e}")),
                };

                Ok(CallToolResult::structured(json!({
                    "server_name": format!("mqtt-mcp@{}:{}", conn.host, conn.port),
                    "protocol": "MQTT",
                    "protocol_version": conn.protocol_version,
                    "connected": connected,
                    "connection_state": conn_state,
                    "capabilities": CAPABILITIES,
                    "uptime_seconds": uptime,
                    "last_error": last_error,
                })))
            }
        }
    }
}

// ── ServerHandler ─────────────────────────────────────────────────────────────

#[tool_handler]
impl ServerHandler for MqttMcpServer {
    fn get_info(&self) -> ServerConfig {
        ServerConfig::new(ServerCapabilities::builder().enable_tools().build())
            .with_server_info(Implementation::from_build_env())
            .with_protocol_version(ProtocolVersion::V_2026_07_28)
            .with_instructions(
                "FieldWorks MQTT adapter. Exposes MQTT process data through the standard \
                 nine-tool FieldWorks interface. Call connect before any data operations."
                    .to_string(),
            )
    }
}

// ── Option helpers ────────────────────────────────────────────────────────────

/// The caller's `client_id`, or a default.
fn client_id(options: &Option<serde_json::Value>, clean_session: bool) -> &str {
    opt_str(options, "client_id").unwrap_or(if clean_session {
        connection::default_client_id()
    } else {
        connection::FIXED_CLIENT_ID
    })
}

fn opt_str<'a>(options: &'a Option<serde_json::Value>, key: &str) -> Option<&'a str> {
    options.as_ref()?.get(key)?.as_str()
}

#[cfg(test)]
mod tests;
