use async_opcua::{
    client::{ClientBuilder, HistoryReadAction, IdentityToken, Session, SessionPollResult},
    types::{
        AttributeId, BrowseDescription, BrowseDirection, BrowseResult, ByteString, DataValue,
        DateTime, EndpointDescription, HistoryData, HistoryReadValueId, MessageSecurityMode,
        NodeClass, NodeId, QualifiedName, ReadRawModifiedDetails, ReadValueId,
        ReferenceDescription, StatusCode, TimestampsToReturn, UserTokenPolicy, Variant,
        WriteValue as OpcWriteValue,
    },
};
use chrono::{SecondsFormat, Utc};
use fieldworks_adapter_core::*;
use futures_util::{Stream, TryStreamExt};
use serde::Deserialize;
use std::{
    collections::{HashMap, HashSet},
    future::Future,
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::{sync::watch, task::JoinHandle};

// ── Topology config ───────────────────────────────────────────────────────────
// Same schema as mqtt-mcp; tag_id values are OPC-UA NodeId strings (ns=N;s=...).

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

impl TopologyConfig {
    pub fn units_by_tag(&self) -> HashMap<String, String> {
        self.tags
            .iter()
            .map(|t| (t.tag_id.clone(), t.units.clone()))
            .collect()
    }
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
    tracing::warn!("no topology.yaml found — discover_tags returns empty list; all writes denied");
    TopologyConfig::default()
}

// ── Active connection ─────────────────────────────────────────────────────────

/// How long to wait for a server to confirm that a session is closed.
const CLOSE_TIMEOUT: Duration = Duration::from_secs(2);

#[allow(dead_code)]
pub struct OpcUaConnection {
    pub session: Arc<Session>,
    pub event_loop: JoinHandle<()>,
    pub status: watch::Receiver<Status>,
    pub endpoint_url: String,
    pub server_name: String,
    pub protocol_version: String,
    pub connected_at: Instant,
    pub topology: TopologyConfig,
}

impl OpcUaConnection {
    pub async fn close(self) {
        close(self.session.disconnect(), self.event_loop, CLOSE_TIMEOUT).await;
    }
}

// ── Connection state ──────────────────────────────────────────────────────────

#[derive(Debug, Clone, PartialEq)]
pub enum ConnState {
    /// Connecting, or trying once more after losing the connection.
    Connecting,
    Connected,
    /// The event loop has ended, so only a new `connect` can help.
    Lost(StatusCode),
}

/// The connection as async-opcua's event loop last described it.
#[derive(Debug, Clone, PartialEq)]
pub struct Status {
    pub state: ConnState,
    /// Kept after a reconnect, so a short drop leaves a trace.
    pub last_error: Option<String>,
}

impl Status {
    pub fn new() -> Self {
        Self {
            state: ConnState::Connecting,
            last_error: None,
        }
    }

    /// `connection_state` as get_server_info reports it.
    pub fn describe(&self) -> String {
        match self.state {
            ConnState::Connecting => "connecting".into(),
            ConnState::Connected => "connected".into(),
            ConnState::Lost(code) => format!("error: {code}"),
        }
    }

    /// An error if the connection is lost for good.
    pub fn check(&self, tag_id: Option<&str>) -> Result<(), AdapterError> {
        match self.state {
            ConnState::Lost(code) => Err(AdapterError {
                code: ErrorCode::ConnectionError,
                message: format!("connection lost ({code}): call connect again"),
                tag_id: tag_id.map(String::from),
            }),
            _ => Ok(()),
        }
    }

    /// An error unless a write can be sent now. Nothing has been sent if so.
    pub fn check_write(&self, tag_id: &str) -> Result<(), AdapterError> {
        let why = match self.state {
            ConnState::Connected => return Ok(()),
            ConnState::Connecting => "the connection dropped and is being retried".into(),
            ConnState::Lost(code) => format!("connection lost ({code}), call connect again"),
        };
        Err(AdapterError {
            code: ErrorCode::ConnectionError,
            message: format!("write to '{tag_id}' refused, nothing was sent: {why}"),
            tag_id: Some(tag_id.to_string()),
        })
    }

    fn update(&mut self, event: &SessionPollResult) {
        match event {
            SessionPollResult::BeginConnect => self.state = ConnState::Connecting,
            SessionPollResult::Reconnected(_) => self.state = ConnState::Connected,
            SessionPollResult::ConnectionLost(code) => {
                self.state = ConnState::Connecting;
                self.last_error = Some(format!("connection lost: {code}"));
            }
            SessionPollResult::ReconnectFailed(code) => self.connect_failed(*code),
            _ => {}
        }
    }

    fn connect_failed(&mut self, code: StatusCode) {
        self.last_error = Some(format!("failed to connect: {code}"));
    }
}

/// Runs the event loop to its end, keeping `status` current.
pub async fn follow(
    events: impl Stream<Item = Result<SessionPollResult, StatusCode>>,
    status: watch::Sender<Status>,
) {
    tokio::pin!(events);
    let code = loop {
        match events.try_next().await {
            Ok(Some(event)) => status.send_modify(|s| s.update(&event)),
            // Closed on purpose.
            Ok(None) => break StatusCode::BadConnectionClosed,
            Err(code) => {
                status.send_modify(|s| s.connect_failed(code));
                break code;
            }
        }
    };
    status.send_modify(|s| s.state = ConnState::Lost(code));
}

/// Waits until the first connection is made. An `Err` if it can't be.
pub async fn wait_until_connected(
    status: &mut watch::Receiver<Status>,
) -> Result<(), AdapterError> {
    let failed = |code| AdapterError {
        code: ErrorCode::ConnectionError,
        message: format!("failed to connect to OPC-UA server: {code}"),
        tag_id: None,
    };
    let state = status
        .wait_for(|s| s.state != ConnState::Connecting)
        .await
        .map(|s| s.state.clone());
    match state {
        Ok(ConnState::Lost(code)) => Err(failed(code)),
        Ok(_) => Ok(()),
        // The event loop's task is gone.
        Err(_) => Err(failed(StatusCode::BadConnectionClosed)),
    }
}

/// Closes a session: `disconnect` asks the server to, for up to `limit`, then
/// the event loop's task is stopped. async-opcua's disconnect never returns
/// once the event loop has ended, so it isn't tried then.
pub async fn close(disconnect: impl Future, event_loop: JoinHandle<()>, limit: Duration) {
    if !event_loop.is_finished() {
        let _ = tokio::time::timeout(limit, disconnect).await;
    }
    event_loop.abort();
}

// ── Session establishment ─────────────────────────────────────────────────────

pub struct Established {
    pub session: Arc<Session>,
    pub event_loop: JoinHandle<()>,
    pub status: watch::Receiver<Status>,
}

/// Opens a session and waits for it to connect, for up to `timeout_ms`.
pub async fn establish_session(
    endpoint_url: &str,
    security_mode: MessageSecurityMode,
    security_policy: &str,
    identity: IdentityToken,
    timeout_ms: u32,
) -> Result<Established, AdapterError> {
    let deadline = tokio::time::Instant::now() + Duration::from_millis(timeout_ms.into());
    let timed_out = |_| AdapterError {
        code: ErrorCode::Timeout,
        message: format!("no OPC-UA session with {endpoint_url} after {timeout_ms} ms"),
        tag_id: None,
    };
    let trust_server_certs = security_mode == MessageSecurityMode::None;

    let mut client = ClientBuilder::new()
        .application_name("fieldworks-opcua-mcp")
        .application_uri("urn:fieldworks:opcua-mcp")
        .trust_server_certs(trust_server_certs)
        .create_sample_keypair(security_mode != MessageSecurityMode::None)
        .session_retry_limit(0)
        .session_timeout(timeout_ms)
        .client()
        .map_err(|e| AdapterError {
            code: ErrorCode::ConnectionError,
            message: format!("failed to build OPC-UA client: {e:?}"),
            tag_id: None,
        })?;

    let endpoint: EndpointDescription = (
        endpoint_url,
        security_policy,
        security_mode,
        UserTokenPolicy::anonymous(),
    )
        .into();

    let connecting = client.connect_to_matching_endpoint(endpoint, identity);
    let (session, events) = tokio::time::timeout_at(deadline, connecting)
        .await
        .map_err(timed_out)?
        .map_err(|e| AdapterError {
            code: ErrorCode::ConnectionError,
            message: format!("failed to connect to OPC-UA server: {e}"),
            tag_id: None,
        })?;

    let (tx, mut status) = watch::channel(Status::new());
    let event_loop = tokio::spawn(follow(events.enter(), tx));
    let connected = tokio::time::timeout_at(deadline, wait_until_connected(&mut status))
        .await
        .map_err(timed_out)
        .and_then(|result| result);
    if let Err(e) = connected {
        event_loop.abort();
        return Err(e);
    }
    Ok(Established {
        session,
        event_loop,
        status,
    })
}

// ── Type conversions ──────────────────────────────────────────────────────────

pub fn data_value_to_vqt(node_id_str: &str, dv: &DataValue, units: &str) -> Vqt {
    let quality = status_code_to_quality(dv.status);
    let timestamp = dv
        .source_timestamp
        .as_ref()
        .or(dv.server_timestamp.as_ref())
        .map(|dt| dt.to_rfc3339())
        .unwrap_or_else(now_iso);
    let value = dv
        .value
        .as_ref()
        .map(variant_to_tag_value)
        .unwrap_or(TagValue::Text("null".into()));
    Vqt::new(node_id_str, value, quality, timestamp, units)
}

/// A current-value read as a VQT, saying whether the value is old if the
/// server's status does. Not for history, whose values are all past ones.
pub fn read_to_vqt(node_id_str: &str, dv: &DataValue, units: &str) -> Vqt {
    let vqt = data_value_to_vqt(node_id_str, dv, units);
    match dv.status.and_then(stale_from_status) {
        Some(true) => vqt.mark_stale(),
        Some(false) => vqt.mark_live(),
        None => vqt,
    }
}

/// Whether a status says the value is old. Most don't: even for good, the
/// server only has to try for a fresh value.
fn stale_from_status(code: StatusCode) -> Option<bool> {
    // The low 16 bits are flags, such as limit and overflow, not the code.
    let same = |other: StatusCode| (code.bits() ^ other.bits()) & 0xFFFF_0000 == 0;
    if same(StatusCode::UncertainLastUsableValue)
        || same(StatusCode::UncertainNoCommunicationLastUsableValue)
    {
        Some(true)
    } else if same(StatusCode::UncertainSensorNotAccurate)
        || same(StatusCode::UncertainEngineeringUnitsExceeded)
    {
        Some(false)
    } else {
        None
    }
}

pub fn status_code_to_quality(code: Option<StatusCode>) -> Quality {
    match code {
        None => Quality::Good,
        Some(c) if c.is_good() => Quality::Good,
        Some(c) if c.is_uncertain() => Quality::Uncertain,
        _ => Quality::Bad,
    }
}

// Verified against async-opcua-types 0.18.0's status_code.rs — do not
// change these without re-checking the source. Two similar-looking values
// (0x80350000 = BadAttributeIdInvalid, 0x806F0000 = BadNoMatch) previously
// sat in write_tag's mapping under these names and never matched anything.
const BAD_NODE_ID_UNKNOWN: u32 = 0x8034_0000;
const BAD_NOT_WRITABLE: u32 = 0x803B_0000;

/// True when a read's per-item status means the NodeId doesn't refer to
/// anything in the server's address space — TAG_NOT_FOUND territory, not a
/// VQT with quality=bad (which is what every other Bad status represents:
/// a real reading the server says not to trust).
pub fn is_node_id_unknown(status: Option<StatusCode>) -> bool {
    status.is_some_and(|sc| sc.bits() == BAD_NODE_ID_UNKNOWN)
}

/// Maps a write rejection's status code to the framework ErrorCode.
pub fn map_write_status_code(sc: StatusCode) -> ErrorCode {
    if sc.bits() == BAD_NOT_WRITABLE {
        ErrorCode::TagNotWritable
    } else if sc.bits() == BAD_NODE_ID_UNKNOWN {
        ErrorCode::TagNotFound
    } else {
        ErrorCode::ConnectionError
    }
}

pub fn variant_to_tag_value(v: &Variant) -> TagValue {
    match v {
        Variant::Boolean(b) => TagValue::Bool(*b),
        Variant::SByte(b) => TagValue::Float(*b as f64),
        Variant::Byte(b) => TagValue::Float(*b as f64),
        Variant::Int16(i) => TagValue::Float(*i as f64),
        Variant::UInt16(i) => TagValue::Float(*i as f64),
        Variant::Int32(i) => TagValue::Float(*i as f64),
        Variant::UInt32(i) => TagValue::Float(*i as f64),
        Variant::Int64(i) => TagValue::Float(*i as f64),
        Variant::UInt64(i) => TagValue::Float(*i as f64),
        Variant::Float(f) => TagValue::Float(*f as f64),
        Variant::Double(f) => TagValue::Float(*f),
        Variant::String(s) => TagValue::Text(s.to_string()),
        other => TagValue::Text(format!("{other:?}")),
    }
}

pub fn parse_node_id(s: &str) -> Result<NodeId, AdapterError> {
    s.parse::<NodeId>().map_err(|_| AdapterError {
        code: ErrorCode::TagNotFound,
        message: format!(
            "'{s}' is not a valid OPC-UA NodeId. Expected format: ns=<ns>;s=<id> or ns=<ns>;i=<id>"
        ),
        tag_id: Some(s.to_string()),
    })
}

pub fn make_opc_write_value(node_id: NodeId, variant: Variant) -> OpcWriteValue {
    OpcWriteValue {
        node_id,
        attribute_id: AttributeId::Value as u32,
        value: DataValue::new_now(variant),
        ..Default::default()
    }
}

pub fn make_read_value_id(node_id: NodeId) -> ReadValueId {
    ReadValueId {
        node_id,
        attribute_id: AttributeId::Value as u32,
        ..Default::default()
    }
}

// ── Browse helpers ────────────────────────────────────────────────────────────

/// The most nodes one browse or tree returns.
const MAX_NODES: usize = 1000;

/// The most children to ask for in one request. The server may send fewer.
const PAGE_SIZE: u32 = 500;

#[derive(Debug)]
pub struct BrowseEntry {
    pub node_id: String,
    pub browse_name: String,
    pub display_name: String,
    pub node_class: String,
    /// Why some or all of its children couldn't be read.
    pub children_error: Option<AdapterError>,
}

impl From<ReferenceDescription> for BrowseEntry {
    fn from(rr: ReferenceDescription) -> Self {
        Self {
            node_id: rr.node_id.node_id.to_string(),
            browse_name: rr.browse_name.name.to_string(),
            display_name: rr.display_name.text.to_string(),
            node_class: format!("{:?}", rr.node_class),
            children_error: None,
        }
    }
}

/// One node's references.
#[derive(Debug)]
pub struct Children {
    pub references: Vec<ReferenceDescription>,
    /// The limit left some out.
    pub cut: bool,
    /// Why some or all couldn't be read.
    pub error: Option<AdapterError>,
}

fn browse_failed(node_id: &str, reason: impl std::fmt::Display) -> AdapterError {
    AdapterError {
        code: ErrorCode::ConnectionError,
        message: format!("browse failed: {reason}"),
        tag_id: Some(node_id.to_string()),
    }
}

/// Why the server refused to browse a node, if it did.
pub fn browse_status_error(node_id: &str, status: StatusCode) -> Option<AdapterError> {
    if is_node_id_unknown(Some(status)) {
        Some(AdapterError {
            code: ErrorCode::TagNotFound,
            message: format!("NodeId '{node_id}' does not exist on the server (BadNodeIdUnknown)"),
            tag_id: Some(node_id.to_string()),
        })
    } else if status.is_bad() {
        Some(browse_failed(node_id, status))
    } else {
        None
    }
}

/// A node's children, up to `limit`. An `Err` means a request failed, so the
/// connection can't be relied on; a node the server won't browse is
/// `Children::error`.
async fn browse_children(
    session: &Session,
    node: NodeId,
    limit: usize,
) -> Result<Children, AdapterError> {
    let node_id = node.to_string();
    let first = session
        .browse(
            &[BrowseDescription {
                node_id: node,
                browse_direction: BrowseDirection::Forward,
                reference_type_id: NodeId::new(0, 33u32), // HierarchicalReferences
                include_subtypes: true,
                node_class_mask: 0,
                result_mask: 0x3f,
            }],
            PAGE_SIZE,
            None,
        )
        .await
        .map_err(|sc| browse_failed(&node_id, sc))?
        .pop()
        .ok_or_else(|| browse_failed(&node_id, "the server returned no result"))?;

    collect_pages(&node_id, first, limit, |point, release| async move {
        session.browse_next(release, &[point]).await
    })
    .await
}

/// Follows continuation points from the `first` page until there are none or
/// `limit` is reached. `next` sends one, to get its page or to release it: a
/// server allows only a few open ones per session.
pub async fn collect_pages<F, Fut>(
    node_id: &str,
    first: BrowseResult,
    limit: usize,
    mut next: F,
) -> Result<Children, AdapterError>
where
    F: FnMut(ByteString, bool) -> Fut,
    Fut: Future<Output = Result<Vec<BrowseResult>, StatusCode>>,
{
    let mut references = Vec::new();
    let mut page = first;
    let (more, error) = loop {
        if let Some(e) = browse_status_error(node_id, page.status_code) {
            break (false, Some(e));
        }
        let new = page.references.unwrap_or_default();
        let point = page.continuation_point;
        let stuck = new.is_empty();
        references.extend(new);

        if point.is_null_or_empty() {
            break (false, None);
        }
        if stuck || references.len() >= limit {
            // Best effort: the nodes already read are good either way.
            let _ = next(point, true).await;
            let error = stuck.then(|| browse_failed(node_id, "the server sent an empty page"));
            break (true, error);
        }
        page = next(point, false)
            .await
            .map_err(|sc| browse_failed(node_id, sc))?
            .pop()
            .ok_or_else(|| browse_failed(node_id, "the server returned no result"))?;
    };

    let cut = error.is_none() && (more || references.len() > limit);
    references.truncate(limit);
    Ok(Children {
        references,
        cut,
        error,
    })
}

/// Up to MAX_NODES of a node's children, after the first `offset`. Also returns
/// the offset of the next page, if there is one.
pub async fn browse_page(
    session: &Session,
    node: NodeId,
    offset: usize,
) -> Result<(Vec<BrowseEntry>, Option<usize>), AdapterError> {
    let limit = offset.saturating_add(MAX_NODES);
    page_of(browse_children(session, node, limit).await?, offset)
}

/// The part of `children` from `offset` on. The server can't be asked to start
/// there, so they were all read again.
pub fn page_of(
    children: Children,
    offset: usize,
) -> Result<(Vec<BrowseEntry>, Option<usize>), AdapterError> {
    if let Some(e) = children.error {
        return Err(e);
    }
    let next = children.cut.then_some(children.references.len());
    let entries = children.references.into_iter().skip(offset);
    Ok((entries.map(BrowseEntry::from).collect(), next))
}

/// Iterative breadth-first browse, up to MAX_NODES. Also returns whether it
/// may have left nodes out.
pub async fn browse_flat(
    session: &Session,
    start: NodeId,
    max_depth: u32,
) -> Result<(Vec<BrowseEntry>, bool), AdapterError> {
    let mut results: Vec<BrowseEntry> = Vec::new();
    let mut truncated = false;
    // Each node to browse, its depth, and its place in `results`.
    let mut queue: Vec<(NodeId, u32, Option<usize>)> = vec![(start, 0, None)];
    let mut idx = 0;

    while idx < queue.len() && results.len() < MAX_NODES {
        let (node, depth, entry) = queue[idx].clone();
        idx += 1;

        let children = browse_children(session, node, MAX_NODES - results.len()).await?;
        truncated |= children.cut;
        if let Some(e) = children.error {
            match entry {
                Some(i) => results[i].children_error = Some(e),
                None => return Err(e),
            }
        }
        for rr in children.references {
            if depth + 1 < max_depth {
                queue.push((rr.node_id.node_id.clone(), depth + 1, Some(results.len())));
            }
            results.push(rr.into());
        }
    }

    truncated |= results.len() >= MAX_NODES;
    Ok((results, truncated))
}

/// The current value of one node, as a VQT.
pub async fn read_current(
    session: &Session,
    tag_id: &str,
    node_id: NodeId,
    units: &str,
) -> Result<Vqt, AdapterError> {
    let result = session
        .read(
            &[make_read_value_id(node_id)],
            TimestampsToReturn::Both,
            0.0,
        )
        .await;
    reading_from_result(tag_id, result, units)
}

/// What a read of one node returned, as a VQT or a framework error.
pub fn reading_from_result(
    tag_id: &str,
    result: Result<Vec<DataValue>, StatusCode>,
    units: &str,
) -> Result<Vqt, AdapterError> {
    let error = |code, message| AdapterError {
        code,
        message,
        tag_id: Some(tag_id.to_string()),
    };
    let mut dvs =
        result.map_err(|sc| error(ErrorCode::ConnectionError, format!("read_tag: {sc}")))?;
    match dvs.pop() {
        // BadNodeIdUnknown means the NodeId doesn't refer to anything in
        // the server's address space — that's TAG_NOT_FOUND, not a VQT
        // with quality=bad. Every other Bad status (device failure,
        // sensor fault, comm loss downstream of the OPC-UA server, etc.)
        // is a real reading the server is telling us not to trust, which
        // is exactly what VQT's Bad quality exists to represent — those
        // still return a VQT, not an error.
        Some(dv) if is_node_id_unknown(dv.status) => Err(error(
            ErrorCode::TagNotFound,
            format!("NodeId '{tag_id}' does not exist on the server (BadNodeIdUnknown)"),
        )),
        Some(dv) => Ok(read_to_vqt(tag_id, &dv, units)),
        None => Err(error(
            ErrorCode::TagNotFound,
            format!("no result returned for {tag_id}"),
        )),
    }
}

/// Put a reading's fields on a tree node, or `error` if there is no reading.
pub fn add_reading(node: &mut serde_json::Value, reading: Result<Vqt, AdapterError>) {
    match reading {
        Ok(vqt) => {
            if let serde_json::Value::Object(fields) = serde_json::to_value(vqt).unwrap() {
                node.as_object_mut().unwrap().extend(fields);
            }
        }
        Err(e) => node["error"] = serde_json::to_value(e).unwrap(),
    }
}

/// One reference per node. A parent may link to the same node more than once,
/// through different reference types.
pub fn without_repeats(mut references: Vec<ReferenceDescription>) -> Vec<ReferenceDescription> {
    let mut seen = HashSet::new();
    references.retain(|r| seen.insert(r.node_id.clone()));
    references
}

/// Add a node to its level of the tree under its display name. OPC-UA lets
/// siblings share one, so if the name is taken the key also gets the NodeId.
pub fn insert_child(
    children: &mut serde_json::Map<String, serde_json::Value>,
    display_name: &str,
    node_id: &str,
    node: serde_json::Value,
) {
    let mut key = display_name.to_string();
    while children.contains_key(&key) {
        key = format!("{key} ({node_id})");
    }
    children.insert(key, node);
}

/// A nested view of the address space, up to MAX_NODES.
pub struct NodeTree {
    pub tree: serde_json::Value,
    pub node_count: usize,
    /// Nodes may have been left out.
    pub truncated: bool,
}

/// Browse everything under `root`. With `units` (by tag ID), each Variable
/// node also gets its current reading.
pub async fn browse_tree(
    session: &Session,
    root: NodeId,
    max_depth: u32,
    units: Option<&HashMap<String, String>>,
) -> Result<NodeTree, AdapterError> {
    let mut found = NodeTree {
        tree: serde_json::Value::Null,
        node_count: 0,
        truncated: false,
    };
    let (children, error) = browse_level(session, root, max_depth, units, &mut found).await?;
    if let Some(e) = error {
        return Err(e);
    }
    found.tree = serde_json::Value::Object(children);
    found.truncated |= found.node_count >= MAX_NODES;
    Ok(found)
}

type Level = (
    serde_json::Map<String, serde_json::Value>,
    Option<AdapterError>,
);

/// One node's children, each with its own under `children`, and why some or
/// all couldn't be read. Adds to the totals in `found`.
async fn browse_level(
    session: &Session,
    node: NodeId,
    max_depth: u32,
    units: Option<&HashMap<String, String>>,
    found: &mut NodeTree,
) -> Result<Level, AdapterError> {
    let mut level = serde_json::Map::new();
    if found.node_count >= MAX_NODES || max_depth == 0 {
        return Ok((level, None));
    }

    let children = browse_children(session, node, MAX_NODES - found.node_count).await?;
    found.truncated |= children.cut;

    for rr in without_repeats(children.references) {
        if found.node_count >= MAX_NODES {
            break;
        }
        found.node_count += 1;

        let node_id_str = rr.node_id.node_id.to_string();
        let display = rr.display_name.text.to_string();
        let is_variable = rr.node_class == NodeClass::Variable;

        let mut entry = serde_json::json!({
            "node_id": node_id_str,
            "node_class": format!("{:?}", rr.node_class),
        });

        if let (Some(units), true) = (units, is_variable) {
            let units = units.get(&node_id_str).map_or("", String::as_str);
            let reading =
                read_current(session, &node_id_str, rr.node_id.node_id.clone(), units).await;
            add_reading(&mut entry, reading);
        }

        let (below, error) = Box::pin(browse_level(
            session,
            rr.node_id.node_id.clone(),
            max_depth - 1,
            units,
            found,
        ))
        .await?;
        if !below.is_empty() {
            entry["children"] = serde_json::Value::Object(below);
        }
        if let Some(e) = error {
            entry["children_error"] = serde_json::to_value(e).unwrap();
        }

        insert_child(&mut level, &display, &node_id_str, entry);
    }

    Ok((level, children.error))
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

// ── History helpers ───────────────────────────────────────────────────────────

pub fn make_history_read_details(
    start_time: DateTime,
    end_time: DateTime,
    max_points: u32,
) -> HistoryReadAction {
    HistoryReadAction::ReadRawModifiedDetails(ReadRawModifiedDetails {
        is_read_modified: false,
        start_time,
        end_time,
        num_values_per_node: max_points,
        return_bounds: false,
    })
}

pub fn make_history_value_id(node_id: NodeId) -> HistoryReadValueId {
    HistoryReadValueId {
        node_id,
        index_range: Default::default(),
        data_encoding: QualifiedName::null(),
        continuation_point: Default::default(),
    }
}

pub fn extract_history_data(obj: async_opcua::types::ExtensionObject) -> Vec<DataValue> {
    obj.into_inner_as::<HistoryData>()
        .and_then(|hd| hd.data_values)
        .unwrap_or_default()
}

// ── Writes ────────────────────────────────────────────────────────────────────

/// How a write ended, for the audit log. A refused write has no entry.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WriteOutcome {
    /// The server confirmed it.
    Acknowledged,
    /// It was sent, and nothing says whether it took effect.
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

#[derive(Debug)]
pub enum WriteError {
    /// The server said no, so nothing changed.
    Refused(AdapterError),
    /// The write may have taken effect.
    Unknown { code: ErrorCode, cause: String },
}

/// Runs a write to its end. `audit` runs once for every write that may have
/// taken effect, even if the caller is cancelled meanwhile.
pub async fn record_write<T: Send + 'static>(
    tag_id: &str,
    write: impl Future<Output = Result<T, WriteError>> + Send + 'static,
    audit: impl FnOnce(WriteOutcome) + Send + 'static,
) -> Result<T, AdapterError> {
    // Its own task: a cancelled call drops this future, but the write is out.
    let recorded = tokio::spawn(async move {
        let result = write.await;
        match &result {
            Ok(_) => audit(WriteOutcome::Acknowledged),
            Err(WriteError::Unknown { .. }) => audit(WriteOutcome::Unknown),
            Err(WriteError::Refused(_)) => {}
        }
        result
    });
    let (code, cause) = match recorded.await {
        Ok(Ok(confirmed)) => return Ok(confirmed),
        Ok(Err(WriteError::Refused(e))) => return Err(e),
        Ok(Err(WriteError::Unknown { code, cause })) => (code, cause),
        Err(e) => (ErrorCode::ConnectionError, e.to_string()),
    };
    Err(AdapterError {
        code,
        message: format!(
            "'{tag_id}' may or may not have been written: {cause}. \
             Read the tag before writing again."
        ),
        tag_id: Some(tag_id.to_string()),
    })
}

/// Waits up to `limit` for the server's answer to a write. `Ok` is its status
/// for a write it confirmed.
pub async fn send_write(
    write: impl Future<Output = Result<Vec<StatusCode>, StatusCode>>,
    tag_id: &str,
    limit: Duration,
) -> Result<StatusCode, WriteError> {
    let unknown = |code, cause| Err(WriteError::Unknown { code, cause });
    let statuses = match tokio::time::timeout(limit, write).await {
        Ok(Ok(statuses)) => statuses,
        // async-opcua gives the same errors for a request it had sent and one
        // it hadn't.
        Ok(Err(sc)) => return unknown(no_answer_code(sc), format!("the request failed ({sc})")),
        Err(_) => {
            return unknown(
                ErrorCode::Timeout,
                format!("the server did not answer within {limit:?}"),
            )
        }
    };
    match statuses.first() {
        None => unknown(
            ErrorCode::ConnectionError,
            "the server's answer had no result".into(),
        ),
        Some(sc) if !sc.is_bad() => Ok(*sc),
        Some(sc) if is_device_silent(*sc) => unknown(
            no_answer_code(*sc),
            format!("the server got no answer from the device ({sc})"),
        ),
        Some(sc) => Err(WriteError::Refused(AdapterError {
            code: map_write_status_code(*sc),
            message: format!("write rejected by server: {sc}"),
            tag_id: Some(tag_id.to_string()),
        })),
    }
}

fn no_answer_code(sc: StatusCode) -> ErrorCode {
    if sc == StatusCode::BadTimeout {
        ErrorCode::Timeout
    } else {
        ErrorCode::ConnectionError
    }
}

/// A write's status that means the server passed it on and heard nothing back.
fn is_device_silent(sc: StatusCode) -> bool {
    [
        StatusCode::BadTimeout,
        StatusCode::BadCommunicationError,
        StatusCode::BadNoCommunication,
        StatusCode::BadConnectionClosed,
    ]
    .contains(&sc)
}

// ── Audit log ─────────────────────────────────────────────────────────────────

/// Pure validation for write_tag. Extracted so it can be unit-tested without a live connection.
pub fn validate_write(
    perm: &WritePermission,
    value: &serde_json::Value,
    units: &str,
    tag_id: &str,
) -> Result<(Variant, WriteValue), AdapterError> {
    let (variant, write_value) = match value {
        serde_json::Value::Number(n) => {
            let f = n.as_f64().ok_or_else(|| AdapterError {
                code: ErrorCode::InvalidValue,
                message: "value is not a valid number".into(),
                tag_id: Some(tag_id.to_string()),
            })?;
            if let Some(min) = perm.min {
                if f < min {
                    return Err(AdapterError {
                        code: ErrorCode::InvalidValue,
                        message: format!("value {f} is below minimum {min}"),
                        tag_id: Some(tag_id.to_string()),
                    });
                }
            }
            if let Some(max) = perm.max {
                if f > max {
                    return Err(AdapterError {
                        code: ErrorCode::InvalidValue,
                        message: format!("value {f} exceeds maximum {max}"),
                        tag_id: Some(tag_id.to_string()),
                    });
                }
            }
            (Variant::Double(f), WriteValue::Float(f))
        }
        serde_json::Value::Bool(b) => (Variant::Boolean(*b), WriteValue::Bool(*b)),
        _ => {
            return Err(AdapterError {
                code: ErrorCode::InvalidValue,
                message: "value must be a number or boolean — strings are not writable".into(),
                tag_id: Some(tag_id.to_string()),
            })
        }
    };

    if let Some(ref expected_units) = perm.units {
        if !expected_units.is_empty() && units != expected_units.as_str() {
            return Err(AdapterError {
                code: ErrorCode::InvalidValue,
                message: format!("units mismatch: expected '{expected_units}', got '{units}'"),
                tag_id: Some(tag_id.to_string()),
            });
        }
    }

    Ok((variant, write_value))
}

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

// ── Misc ──────────────────────────────────────────────────────────────────────

pub fn now_iso() -> String {
    Utc::now().to_rfc3339_opts(SecondsFormat::Millis, true)
}

// ── Tests ─────────────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests;
