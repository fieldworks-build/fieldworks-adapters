use super::*;
use async_opcua::{client::SessionConnectMode, types::UAString};
use futures_util::{stream, StreamExt};

fn perm(min: Option<f64>, max: Option<f64>, units: Option<&str>) -> WritePermission {
    WritePermission {
        min,
        max,
        units: units.map(String::from),
    }
}

// ── parse_node_id ─────────────────────────────────────────────────────────

#[test]
fn parse_node_id_string_form() {
    assert!(parse_node_id("ns=2;s=Pump01.FlowRate").is_ok());
}

#[test]
fn parse_node_id_numeric_form() {
    assert!(parse_node_id("ns=0;i=85").is_ok());
}

#[test]
fn parse_node_id_invalid_returns_tag_not_found() {
    let err = parse_node_id("not-a-valid-nodeid").unwrap_err();
    assert_eq!(err.code, ErrorCode::TagNotFound);
    assert_eq!(err.tag_id.as_deref(), Some("not-a-valid-nodeid"));
}

// ── variant_to_tag_value ──────────────────────────────────────────────────

#[test]
fn variant_double_to_float() {
    assert!(matches!(
        variant_to_tag_value(&Variant::Double(42.5)),
        TagValue::Float(f) if (f - 42.5).abs() < 1e-9
    ));
}

#[test]
fn variant_float_to_float() {
    assert!(matches!(
        variant_to_tag_value(&Variant::Float(3.14)),
        TagValue::Float(f) if (f - 3.14_f32 as f64).abs() < 1e-5
    ));
}

#[test]
fn variant_int32_to_float() {
    assert!(matches!(
        variant_to_tag_value(&Variant::Int32(100)),
        TagValue::Float(f) if (f - 100.0).abs() < 1e-9
    ));
}

#[test]
fn variant_uint32_to_float() {
    assert!(matches!(
        variant_to_tag_value(&Variant::UInt32(7)),
        TagValue::Float(f) if (f - 7.0).abs() < 1e-9
    ));
}

#[test]
fn variant_int64_to_float() {
    assert!(matches!(
        variant_to_tag_value(&Variant::Int64(999)),
        TagValue::Float(f) if (f - 999.0).abs() < 1e-9
    ));
}

#[test]
fn variant_bool_to_bool() {
    assert!(matches!(
        variant_to_tag_value(&Variant::Boolean(true)),
        TagValue::Bool(true)
    ));
    assert!(matches!(
        variant_to_tag_value(&Variant::Boolean(false)),
        TagValue::Bool(false)
    ));
}

#[test]
fn variant_string_to_text() {
    let v = Variant::String(UAString::from("hello"));
    assert!(matches!(variant_to_tag_value(&v), TagValue::Text(s) if s == "hello"));
}

// ── status_code_to_quality ────────────────────────────────────────────────

#[test]
fn quality_none_is_good() {
    assert_eq!(status_code_to_quality(None), Quality::Good);
}

#[test]
fn quality_good_status() {
    assert_eq!(
        status_code_to_quality(Some(StatusCode::Good)),
        Quality::Good
    );
}

#[test]
fn quality_uncertain_status() {
    assert_eq!(
        status_code_to_quality(Some(StatusCode::UncertainSubNormal)),
        Quality::Uncertain
    );
}

#[test]
fn quality_bad_status() {
    assert_eq!(
        status_code_to_quality(Some(StatusCode::BadNodeIdInvalid)),
        Quality::Bad
    );
}

// ── is_node_id_unknown / map_write_status_code ───────────────────────────
//
// Regression tests for a real bug: the two hex constants that used to
// live inline in server.rs (0x80350000, 0x806F0000) were verified against
// async-opcua-types 0.18.0's status_code.rs to actually be
// BadAttributeIdInvalid and BadNoMatch — neither is BadNodeIdUnknown or
// BadNotWritable, so the mapping they were meant to implement had never
// actually matched a real server response.

#[test]
fn node_id_unknown_matches_the_real_status_code() {
    assert!(is_node_id_unknown(Some(StatusCode::BadNodeIdUnknown)));
}

#[test]
fn node_id_unknown_rejects_similar_looking_codes() {
    // These are the two previously-wrong constants, kept as an explicit
    // regression check against reintroducing the mix-up.
    assert!(!is_node_id_unknown(Some(StatusCode::BadAttributeIdInvalid)));
    assert!(!is_node_id_unknown(Some(StatusCode::BadNoMatch)));
}

#[test]
fn node_id_unknown_rejects_other_bad_status_and_none() {
    assert!(!is_node_id_unknown(Some(StatusCode::BadNodeIdInvalid)));
    assert!(!is_node_id_unknown(None));
    assert!(!is_node_id_unknown(Some(StatusCode::Good)));
}

#[test]
fn write_status_not_writable_maps_correctly() {
    assert_eq!(
        map_write_status_code(StatusCode::BadNotWritable),
        ErrorCode::TagNotWritable
    );
}

#[test]
fn write_status_node_id_unknown_maps_correctly() {
    assert_eq!(
        map_write_status_code(StatusCode::BadNodeIdUnknown),
        ErrorCode::TagNotFound
    );
}

#[test]
fn write_status_other_bad_codes_map_to_connection_error() {
    assert_eq!(
        map_write_status_code(StatusCode::BadAttributeIdInvalid),
        ErrorCode::ConnectionError
    );
    assert_eq!(
        map_write_status_code(StatusCode::BadNoMatch),
        ErrorCode::ConnectionError
    );
}

// ── data_value_to_vqt ────────────────────────────────────────────────────

#[test]
fn dv_to_vqt_basic_shape() {
    let dv = DataValue::new_now(Variant::Double(312.7));
    let vqt = data_value_to_vqt("ns=2;s=Pump01.Flow", &dv, "m3/h");
    assert_eq!(vqt.tag_id, "ns=2;s=Pump01.Flow");
    assert_eq!(vqt.units, "m3/h");
    assert_eq!(vqt.quality, Quality::Good);
    assert!(matches!(vqt.value, TagValue::Float(f) if (f - 312.7).abs() < 1e-9));
}

#[test]
fn dv_to_vqt_null_value_falls_back() {
    let dv = DataValue {
        value: None,
        status: None,
        source_timestamp: None,
        source_picoseconds: None,
        server_timestamp: None,
        server_picoseconds: None,
    };
    let vqt = data_value_to_vqt("ns=2;s=X", &dv, "");
    assert!(matches!(&vqt.value, TagValue::Text(s) if s == "null"));
}

#[test]
fn dv_to_vqt_bad_status_propagates() {
    let dv = DataValue::new_now_status(Variant::Double(0.0), StatusCode::BadNodeIdInvalid);
    let vqt = data_value_to_vqt("ns=2;s=X", &dv, "");
    assert_eq!(vqt.quality, Quality::Bad);
}

// ── Old readings (fieldworks-adapters#35) ─────────────────────────────────

#[test]
fn a_read_says_stale_only_when_the_status_does() {
    for (status, stale) in [
        (StatusCode::UncertainLastUsableValue, Some(true)),
        (
            StatusCode::UncertainNoCommunicationLastUsableValue,
            Some(true),
        ),
        (StatusCode::UncertainSensorNotAccurate, Some(false)),
        (StatusCode::UncertainEngineeringUnitsExceeded, Some(false)),
        (StatusCode::UncertainInitialValue, None),
        (StatusCode::Uncertain, None),
        (StatusCode::Good, None),
        (StatusCode::BadNoCommunication, None),
    ] {
        let dv = DataValue::new_now_status(Variant::Double(1.0), status);
        let vqt = read_to_vqt("ns=2;s=X", &dv, "");
        assert_eq!(vqt.stale, stale, "{status}");
        assert_eq!(vqt.quality, status_code_to_quality(Some(status)));
    }
}

#[test]
fn a_status_with_flag_bits_still_says_stale() {
    let flagged = StatusCode::from(StatusCode::UncertainLastUsableValue.bits() | 0x0480);
    let dv = DataValue::new_now_status(Variant::Double(1.0), flagged);
    assert_eq!(read_to_vqt("ns=2;s=X", &dv, "").stale, Some(true));
}

#[test]
fn a_history_value_never_says_stale() {
    let dv = DataValue::new_now_status(Variant::Double(1.0), StatusCode::UncertainLastUsableValue);
    assert_eq!(data_value_to_vqt("ns=2;s=X", &dv, "").stale, None);
}

// ── Readings in the node tree (fieldworks-adapters#38) ────────────────────

/// A tree node for `ns=2;s=X` after a read that returned `result`.
fn node_after(result: Result<Vec<DataValue>, StatusCode>) -> serde_json::Value {
    let mut node = serde_json::json!({ "node_id": "ns=2;s=X", "node_class": "Variable" });
    add_reading(&mut node, reading_from_result("ns=2;s=X", result, "bar"));
    node
}

fn read_as(status: StatusCode) -> Result<Vec<DataValue>, StatusCode> {
    Ok(vec![DataValue::new_now_status(
        Variant::Double(4.5),
        status,
    )])
}

#[test]
fn a_tree_node_carries_the_whole_reading() {
    for (status, quality, stale) in [
        (StatusCode::Good, "good", None),
        (StatusCode::BadSensorFailure, "bad", None),
        (
            StatusCode::UncertainLastUsableValue,
            "uncertain",
            Some(true),
        ),
    ] {
        let node = node_after(read_as(status));
        assert_eq!(node["node_id"], "ns=2;s=X", "{status}");
        assert_eq!(node["node_class"], "Variable", "{status}");
        assert_eq!(node["tag_id"], "ns=2;s=X", "{status}");
        assert_eq!(node["value"], 4.5, "{status}");
        assert_eq!(node["quality"], quality, "{status}");
        assert_eq!(node["units"], "bar", "{status}");
        assert!(node["timestamp"].is_string(), "{status}");
        assert_eq!(node.get("stale").and_then(|s| s.as_bool()), stale);
        assert!(node.get("error").is_none(), "{status}");
    }
}

#[test]
fn a_tree_node_and_read_tag_agree() {
    let result = read_as(StatusCode::UncertainLastUsableValue);
    let vqt = reading_from_result("ns=2;s=X", result.clone(), "bar").unwrap();
    let node = node_after(result);
    for (field, value) in serde_json::to_value(vqt).unwrap().as_object().unwrap() {
        assert_eq!(node.get(field), Some(value), "{field}");
    }
}

#[test]
fn a_tree_node_that_cannot_be_read_says_why() {
    for (result, code) in [
        (Err(StatusCode::BadTimeout), "CONNECTION_ERROR"),
        (read_as(StatusCode::BadNodeIdUnknown), "TAG_NOT_FOUND"),
        (Ok(vec![]), "TAG_NOT_FOUND"),
    ] {
        let node = node_after(result);
        assert_eq!(node["error"]["code"], code, "{node}");
        assert_eq!(node["error"]["tag_id"], "ns=2;s=X", "{node}");
        assert!(!node["error"]["message"].as_str().unwrap().is_empty());
        assert!(node.get("value").is_none(), "{node}");
        assert!(node.get("quality").is_none(), "{node}");
    }
}

// ── Siblings that share a display name (fieldworks-adapters#43) ───────────

/// The keys and NodeIds of a level holding `(display name, NodeId)` siblings.
fn level(siblings: &[(&str, &str)]) -> Vec<(String, String)> {
    let mut children = serde_json::Map::new();
    for (name, id) in siblings {
        let node = serde_json::json!({ "node_id": id });
        insert_child(&mut children, name, id, node);
    }
    let mut keys: Vec<_> = children
        .into_iter()
        .map(|(key, node)| (key, node["node_id"].as_str().unwrap().to_string()))
        .collect();
    keys.sort();
    keys
}

fn owned(pairs: &[(&str, &str)]) -> Vec<(String, String)> {
    pairs
        .iter()
        .map(|(a, b)| (a.to_string(), b.to_string()))
        .collect()
}

#[test]
fn siblings_with_one_name_are_all_kept() {
    assert_eq!(
        level(&[
            ("Pump", "ns=2;s=A"),
            ("Pump", "ns=2;s=B"),
            ("Pump", "ns=2;s=C"),
            ("Valve", "ns=2;s=V"),
        ]),
        owned(&[
            ("Pump", "ns=2;s=A"),
            ("Pump (ns=2;s=B)", "ns=2;s=B"),
            ("Pump (ns=2;s=C)", "ns=2;s=C"),
            ("Valve", "ns=2;s=V"),
        ])
    );
}

#[test]
fn a_real_name_that_equals_a_generated_key_is_kept() {
    let siblings = [
        ("Pump (ns=2;s=B)", "ns=2;s=X"),
        ("Pump", "ns=2;s=A"),
        ("Pump", "ns=2;s=B"),
    ];
    let ids: Vec<_> = level(&siblings).into_iter().map(|(_, id)| id).collect();
    assert_eq!(ids.len(), 3, "{ids:?}");
}

#[test]
fn a_second_link_to_a_node_is_dropped() {
    let link = |id: &str| ReferenceDescription {
        node_id: parse_node_id(id).unwrap().into(),
        display_name: "Pump".into(),
        ..Default::default()
    };
    let kept: Vec<_> = without_repeats(vec![link("ns=2;s=A"), link("ns=2;s=B"), link("ns=2;s=A")])
        .iter()
        .map(|r| r.node_id.node_id.to_string())
        .collect();
    assert_eq!(kept, ["ns=2;s=A", "ns=2;s=B"]);
}

// ── Browsing in pages (fieldworks-adapters#44) ────────────────────────────

/// A page of nodes `L<from>` up to `L<to>`, with a continuation point if `more`.
fn page(from: usize, to: usize, more: bool) -> BrowseResult {
    BrowseResult {
        status_code: StatusCode::Good,
        continuation_point: if more {
            ByteString::from(vec![to as u8])
        } else {
            ByteString::null()
        },
        references: Some(
            (from..to)
                .map(|i| ReferenceDescription {
                    node_id: parse_node_id(&format!("ns=2;s=L{i}")).unwrap().into(),
                    ..Default::default()
                })
                .collect(),
        ),
    }
}

fn bad_page(status_code: StatusCode) -> BrowseResult {
    BrowseResult {
        status_code,
        continuation_point: ByteString::null(),
        references: None,
    }
}

/// Collects `first` and then `rest`. Also returns the calls made for more
/// pages: the continuation point sent, and whether it was to release it.
async fn collect(
    first: BrowseResult,
    rest: Vec<Result<BrowseResult, StatusCode>>,
    limit: usize,
) -> (Result<Children, AdapterError>, Vec<(ByteString, bool)>) {
    let mut rest = rest.into_iter();
    let mut calls = Vec::new();
    let children = collect_pages("ns=2;s=Lots", first, limit, |point, release| {
        calls.push((point, release));
        let answer = if release {
            Ok(vec![])
        } else {
            rest.next()
                .expect("asked for a page too many")
                .map(|p| vec![p])
        };
        async move { answer }
    })
    .await;
    (children, calls)
}

fn names(children: &Children) -> Vec<String> {
    children
        .references
        .iter()
        .map(|r| r.node_id.node_id.to_string())
        .collect()
}

fn expected(count: usize) -> Vec<String> {
    (0..count).map(|i| format!("ns=2;s=L{i}")).collect()
}

fn point(n: u8) -> ByteString {
    ByteString::from(vec![n])
}

#[tokio::test]
async fn pages_are_joined_in_order() {
    let rest = vec![Ok(page(3, 6, true)), Ok(page(6, 7, false))];
    let (children, calls) = collect(page(0, 3, true), rest, 100).await;
    let children = children.unwrap();
    assert_eq!(names(&children), expected(7));
    assert!(!children.cut);
    assert!(children.error.is_none());
    assert_eq!(calls, [(point(3), false), (point(6), false)]);
}

#[tokio::test]
async fn the_limit_cuts_exactly_and_releases_the_continuation_point() {
    let rest = vec![Ok(page(3, 6, true))];
    let (children, calls) = collect(page(0, 3, true), rest, 5).await;
    let children = children.unwrap();
    assert_eq!(names(&children), expected(5));
    assert!(children.cut);
    assert!(children.error.is_none());
    assert_eq!(calls, [(point(3), false), (point(6), true)]);
}

#[tokio::test]
async fn a_single_page_over_the_limit_is_cut() {
    let (children, calls) = collect(page(0, 3, false), vec![], 2).await;
    let children = children.unwrap();
    assert_eq!(names(&children), expected(2));
    assert!(children.cut);
    assert!(calls.is_empty());
}

#[tokio::test]
async fn a_later_page_that_fails_keeps_the_earlier_nodes() {
    let rest = vec![Ok(bad_page(StatusCode::BadContinuationPointInvalid))];
    let (children, _) = collect(page(0, 3, true), rest, 100).await;
    let children = children.unwrap();
    assert_eq!(names(&children), expected(3));
    assert_eq!(children.error.unwrap().code, ErrorCode::ConnectionError);
}

#[tokio::test]
async fn an_empty_page_that_promises_more_ends_the_browse() {
    let rest = vec![Ok(page(3, 3, true))];
    let (children, calls) = collect(page(0, 3, true), rest, 100).await;
    let children = children.unwrap();
    assert_eq!(names(&children), expected(3));
    assert!(children.error.is_some());
    assert_eq!(calls, [(point(3), false), (point(3), true)]);
}

#[tokio::test]
async fn a_request_that_fails_fails_the_browse() {
    let rest = vec![Err(StatusCode::BadConnectionClosed)];
    let (children, _) = collect(page(0, 3, true), rest, 100).await;
    assert_eq!(children.unwrap_err().code, ErrorCode::ConnectionError);
}

#[test]
fn a_browse_status_maps_to_a_framework_error() {
    let code = |status| browse_status_error("ns=2;s=X", status).map(|e| e.code);
    assert_eq!(code(StatusCode::Good), None);
    assert_eq!(
        code(StatusCode::BadNodeIdUnknown),
        Some(ErrorCode::TagNotFound)
    );
    assert_eq!(
        code(StatusCode::BadNoContinuationPoints),
        Some(ErrorCode::ConnectionError)
    );
}

// ── validate_write ────────────────────────────────────────────────────────

#[test]
fn validate_write_float_ok() {
    let p = perm(Some(0.0), Some(100.0), Some("Hz"));
    let (variant, wv) = validate_write(&p, &serde_json::json!(50.0), "Hz", "tag").unwrap();
    assert!(matches!(variant, Variant::Double(f) if (f - 50.0).abs() < 1e-9));
    assert!(matches!(wv, WriteValue::Float(f) if (f - 50.0).abs() < 1e-9));
}

#[test]
fn validate_write_bool_ok() {
    let p = perm(None, None, None);
    let (variant, wv) = validate_write(&p, &serde_json::json!(true), "", "tag").unwrap();
    assert!(matches!(variant, Variant::Boolean(true)));
    assert!(matches!(wv, WriteValue::Bool(true)));
}

#[test]
fn validate_write_below_min() {
    let p = perm(Some(10.0), Some(100.0), None);
    let err = validate_write(&p, &serde_json::json!(5.0), "", "tag").unwrap_err();
    assert_eq!(err.code, ErrorCode::InvalidValue);
    assert!(err.message.contains("minimum"));
}

#[test]
fn validate_write_above_max() {
    let p = perm(Some(0.0), Some(60.0), None);
    let err = validate_write(&p, &serde_json::json!(61.0), "", "tag").unwrap_err();
    assert_eq!(err.code, ErrorCode::InvalidValue);
    assert!(err.message.contains("maximum"));
}

#[test]
fn validate_write_at_boundary_passes() {
    let p = perm(Some(0.0), Some(100.0), Some("Hz"));
    assert!(validate_write(&p, &serde_json::json!(0.0), "Hz", "tag").is_ok());
    assert!(validate_write(&p, &serde_json::json!(100.0), "Hz", "tag").is_ok());
}

#[test]
fn validate_write_units_mismatch() {
    let p = perm(None, None, Some("Hz"));
    let err = validate_write(&p, &serde_json::json!(50.0), "rpm", "tag").unwrap_err();
    assert_eq!(err.code, ErrorCode::InvalidValue);
    assert!(err.message.contains("units") || err.message.contains("Units"));
}

#[test]
fn validate_write_empty_units_skips_check() {
    let p = perm(None, None, Some(""));
    assert!(validate_write(&p, &serde_json::json!(1.0), "anything", "tag").is_ok());
}

#[test]
fn validate_write_string_rejected() {
    let p = perm(None, None, None);
    let err = validate_write(&p, &serde_json::json!("bad"), "", "tag").unwrap_err();
    assert_eq!(err.code, ErrorCode::InvalidValue);
}

#[test]
fn validate_write_tag_id_in_error() {
    let p = perm(Some(0.0), Some(10.0), None);
    let err = validate_write(&p, &serde_json::json!(99.0), "", "ns=2;s=MyTag").unwrap_err();
    assert_eq!(err.tag_id.as_deref(), Some("ns=2;s=MyTag"));
}

// ── Connection state (#49) ────────────────────────────────────────────────

type Event = Result<SessionPollResult, StatusCode>;

fn connected() -> Vec<Event> {
    vec![
        Ok(SessionPollResult::BeginConnect),
        Ok(SessionPollResult::Reconnected(
            SessionConnectMode::NewSession(NodeId::null()),
        )),
    ]
}

fn dropped() -> Vec<Event> {
    vec![
        Ok(SessionPollResult::ConnectionLost(
            StatusCode::BadConnectionClosed,
        )),
        Ok(SessionPollResult::BeginConnect),
    ]
}

/// The status after `events`, with the event loop still running.
async fn status_after(events: Vec<Event>) -> Status {
    let (tx, rx) = watch::channel(Status::new());
    let running = follow(stream::iter(events).chain(stream::pending()), tx);
    let _ = tokio::time::timeout(Duration::from_millis(20), running).await;
    let status = rx.borrow().clone();
    status
}

/// The status after `events`, with the event loop ended by the last one.
async fn status_at_end(events: Vec<Event>) -> Status {
    let (tx, rx) = watch::channel(Status::new());
    follow(stream::iter(events), tx).await;
    let status = rx.borrow().clone();
    status
}

fn failed_retry() -> Vec<Event> {
    let mut events = connected();
    events.extend(dropped());
    events.push(Err(StatusCode::BadCommunicationError));
    events
}

#[tokio::test]
async fn status_is_connecting_until_the_first_connection() {
    let status = status_after(vec![Ok(SessionPollResult::BeginConnect)]).await;
    assert_eq!(status.state, ConnState::Connecting);
    assert_eq!(status.describe(), "connecting");

    let status = status_after(connected()).await;
    assert_eq!(status.state, ConnState::Connected);
    assert_eq!(status.describe(), "connected");
    assert_eq!(status.last_error, None);
}

#[tokio::test]
async fn status_is_connecting_while_a_drop_is_retried() {
    let mut events = connected();
    events.extend(dropped());
    let status = status_after(events).await;
    assert_eq!(status.state, ConnState::Connecting);
    assert!(status.last_error.unwrap().contains("BadConnectionClosed"));
}

#[tokio::test]
async fn a_healed_drop_is_connected_and_keeps_its_error() {
    let mut events = connected();
    events.extend(dropped());
    events.extend(connected());
    let status = status_after(events).await;
    assert_eq!(status.state, ConnState::Connected);
    assert!(status.check(None).is_ok());
    assert!(status.last_error.unwrap().contains("BadConnectionClosed"));
}

#[tokio::test]
async fn a_failed_retry_is_lost_and_says_to_connect_again() {
    let status = status_at_end(failed_retry()).await;
    assert_eq!(
        status.state,
        ConnState::Lost(StatusCode::BadCommunicationError)
    );
    assert_eq!(status.describe(), "error: BadCommunicationError");
    assert!(status
        .last_error
        .as_ref()
        .unwrap()
        .contains("BadCommunicationError"));

    let err = status.check(Some("ns=2;s=A")).unwrap_err();
    assert_eq!(err.code, ErrorCode::ConnectionError);
    assert_eq!(err.tag_id.as_deref(), Some("ns=2;s=A"));
    assert!(
        err.message.contains("call connect again"),
        "{}",
        err.message
    );
}

#[tokio::test]
async fn tools_may_still_try_while_a_drop_is_retried() {
    let mut events = connected();
    events.extend(dropped());
    assert!(status_after(events).await.check(None).is_ok());
}

#[tokio::test]
async fn waiting_for_a_connection_that_fails_returns_the_error() {
    let (tx, mut rx) = watch::channel(Status::new());
    follow(
        stream::iter(vec![
            Ok(SessionPollResult::BeginConnect),
            Err(StatusCode::BadUserAccessDenied),
        ]),
        tx,
    )
    .await;
    let waited = tokio::time::timeout(Duration::from_secs(1), wait_until_connected(&mut rx)).await;
    let err = waited.expect("never returned").unwrap_err();
    assert_eq!(err.code, ErrorCode::ConnectionError);
    assert!(
        err.message.contains("BadUserAccessDenied"),
        "{}",
        err.message
    );
}

// async-opcua's disconnect() never returns once its event loop has ended.
#[tokio::test]
async fn closing_a_lost_connection_does_not_wait() {
    let ended = tokio::spawn(async {});
    while !ended.is_finished() {
        tokio::task::yield_now().await;
    }
    let closing = close(std::future::pending::<()>(), ended, Duration::from_secs(60));
    tokio::time::timeout(Duration::from_secs(1), closing)
        .await
        .expect("never returned");
}

#[tokio::test]
async fn closing_gives_up_on_a_silent_server_and_stops_the_task() {
    let (held, dropped) = tokio::sync::oneshot::channel::<()>();
    let running = tokio::spawn(async move {
        let _held = held;
        std::future::pending::<()>().await;
    });
    let closing = close(
        std::future::pending::<()>(),
        running,
        Duration::from_millis(20),
    );
    tokio::time::timeout(Duration::from_secs(1), closing)
        .await
        .expect("never returned");
    // The sender is dropped with the task.
    let stopped = tokio::time::timeout(Duration::from_secs(1), dropped).await;
    assert!(stopped.expect("task still running").is_err());
}

#[tokio::test]
async fn closing_waits_for_a_server_that_answers() {
    let running = tokio::spawn(std::future::pending::<()>());
    let (tx, mut rx) = tokio::sync::oneshot::channel();
    let disconnect = async {
        tokio::time::sleep(Duration::from_millis(20)).await;
        tx.send(()).unwrap();
    };
    close(disconnect, running, Duration::from_secs(5)).await;
    assert!(rx.try_recv().is_ok());
}

// ── Writes whose answer is lost (#34) ─────────────────────────────────────

use std::sync::{Arc, Mutex};

/// Runs `write` through record_write. Returns its result and audit entries.
async fn recorded<T: Send + 'static>(
    write: impl Future<Output = Result<T, WriteError>> + Send + 'static,
) -> (Result<T, AdapterError>, Vec<WriteOutcome>) {
    let audited = Arc::new(Mutex::new(Vec::new()));
    let log = audited.clone();
    let result = record_write("t", write, move |o| log.lock().unwrap().push(o)).await;
    let entries = audited.lock().unwrap().clone();
    (result, entries)
}

fn lost() -> WriteError {
    WriteError::Unknown {
        code: ErrorCode::Timeout,
        cause: "no answer".into(),
    }
}

#[tokio::test]
async fn a_confirmed_write_is_logged_as_acknowledged() {
    let (result, entries) = recorded(async { Ok(7) }).await;
    assert_eq!(result.unwrap(), 7);
    assert_eq!(entries, [WriteOutcome::Acknowledged]);
}

#[tokio::test]
async fn a_refused_write_is_not_logged() {
    let refusal = AdapterError {
        code: ErrorCode::TagNotWritable,
        message: "no".into(),
        tag_id: None,
    };
    let (result, entries) = recorded(async { Err::<(), _>(WriteError::Refused(refusal)) }).await;
    let err = result.unwrap_err();
    assert_eq!(err.code, ErrorCode::TagNotWritable);
    assert_eq!(err.message, "no");
    assert!(entries.is_empty());
}

#[tokio::test]
async fn a_write_without_an_answer_is_logged_as_unknown() {
    let (result, entries) = recorded(async { Err::<(), _>(lost()) }).await;
    let err = result.unwrap_err();
    assert_eq!(err.code, ErrorCode::Timeout);
    assert_eq!(err.tag_id.as_deref(), Some("t"));
    for part in [
        "may or may not have been written",
        "no answer",
        "Read the tag",
    ] {
        assert!(err.message.contains(part), "{}", err.message);
    }
    assert_eq!(entries, [WriteOutcome::Unknown]);
}

#[tokio::test]
async fn a_cancelled_write_is_still_logged() {
    let audited = Arc::new(Mutex::new(Vec::new()));
    let log = audited.clone();
    let write = async {
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        Err::<(), _>(lost())
    };
    let call = record_write("t", write, move |o| log.lock().unwrap().push(o));
    let cancelled = tokio::time::timeout(std::time::Duration::from_millis(10), call).await;
    assert!(cancelled.is_err());
    tokio::time::sleep(std::time::Duration::from_millis(150)).await;
    assert_eq!(*audited.lock().unwrap(), [WriteOutcome::Unknown]);
}

#[test]
fn an_audit_entry_records_the_outcome() {
    for (outcome, name) in [
        (WriteOutcome::Acknowledged, "acknowledged"),
        (WriteOutcome::Unknown, "unknown"),
    ] {
        let entry = audit_entry("t", &serde_json::json!(4.5), "Hz", "op", "why", outcome);
        assert_eq!(entry["outcome"], name);
        assert_eq!(entry["tag_id"], "t");
        assert_eq!(entry["value"], 4.5);
        assert_eq!(entry["units"], "Hz");
        assert_eq!(entry["operator_id"], "op");
        assert_eq!(entry["reason"], "why");
        assert!(entry["timestamp"].is_string());
    }
}

async fn answer(answer: Result<Vec<StatusCode>, StatusCode>) -> Result<StatusCode, WriteError> {
    send_write(async { answer }, "t", Duration::from_secs(5)).await
}

#[tokio::test]
async fn a_good_or_uncertain_status_confirms_a_write() {
    for sc in [StatusCode::Good, StatusCode::Uncertain] {
        assert_eq!(answer(Ok(vec![sc])).await.unwrap(), sc);
    }
}

#[tokio::test]
async fn a_failed_request_leaves_a_write_unknown() {
    for (sc, expected) in [
        (StatusCode::BadConnectionClosed, ErrorCode::ConnectionError),
        (
            StatusCode::BadCommunicationError,
            ErrorCode::ConnectionError,
        ),
        (StatusCode::BadTimeout, ErrorCode::Timeout),
    ] {
        match answer(Err(sc)).await {
            Err(WriteError::Unknown { code, .. }) => assert_eq!(code, expected, "{sc}"),
            other => panic!("{sc}: {other:?}"),
        }
    }
}

#[tokio::test]
async fn an_answer_without_a_status_confirms_nothing() {
    assert!(matches!(
        answer(Ok(vec![])).await,
        Err(WriteError::Unknown { .. })
    ));
}

#[tokio::test]
async fn a_rejected_write_is_refused() {
    for (sc, expected) in [
        (StatusCode::BadNotWritable, ErrorCode::TagNotWritable),
        (StatusCode::BadNodeIdUnknown, ErrorCode::TagNotFound),
        (StatusCode::BadUserAccessDenied, ErrorCode::ConnectionError),
    ] {
        match answer(Ok(vec![sc])).await {
            Err(WriteError::Refused(e)) => assert_eq!(e.code, expected, "{sc}"),
            other => panic!("{sc}: {other:?}"),
        }
    }
}

// The server passed the write on and got no reply from the device.
#[tokio::test]
async fn a_status_about_a_silent_device_leaves_a_write_unknown() {
    for sc in [
        StatusCode::BadTimeout,
        StatusCode::BadCommunicationError,
        StatusCode::BadNoCommunication,
        StatusCode::BadConnectionClosed,
    ] {
        let result = answer(Ok(vec![sc])).await;
        assert!(matches!(result, Err(WriteError::Unknown { .. })), "{sc}");
    }
}

#[tokio::test]
async fn a_silent_server_leaves_a_write_unknown() {
    let write = send_write(std::future::pending(), "t", Duration::from_millis(20));
    match tokio::time::timeout(Duration::from_secs(1), write).await {
        Ok(Err(WriteError::Unknown { code, .. })) => assert_eq!(code, ErrorCode::Timeout),
        other => panic!("{other:?}"),
    }
}

#[tokio::test]
async fn a_write_is_only_sent_while_connected() {
    assert!(status_after(connected())
        .await
        .check_write("ns=2;s=A")
        .is_ok());

    let mut retrying = connected();
    retrying.extend(dropped());
    for status in [
        status_after(retrying).await,
        status_at_end(failed_retry()).await,
    ] {
        let err = status.check_write("ns=2;s=A").unwrap_err();
        assert_eq!(err.code, ErrorCode::ConnectionError);
        assert_eq!(err.tag_id.as_deref(), Some("ns=2;s=A"));
        assert!(err.message.contains("nothing was sent"), "{}", err.message);
    }
}

// ── Pages of a large folder (#48) ─────────────────────────────────────────

/// The entries and next offset for a folder of `total`, `size` nodes a page.
async fn browse_folder(total: usize, offset: usize, size: usize) -> (Vec<String>, Option<usize>) {
    let mut from = 0;
    let mut pages = Vec::new();
    while from < total || pages.is_empty() {
        let to = (from + 3).min(total);
        pages.push(page(from, to, to < total));
        from = to.max(1);
    }
    let first = pages.remove(0);
    let (children, _) = collect(first, pages.into_iter().map(Ok).collect(), offset + size).await;
    let (entries, next) = page_of(children.unwrap(), offset).unwrap();
    (entries.into_iter().map(|e| e.node_id).collect(), next)
}

#[tokio::test]
async fn pages_of_a_folder_cover_it_once() {
    for (total, sizes) in [
        (12, vec![5, 5, 2]),
        (10, vec![5, 5]),
        (5, vec![5]),
        (0, vec![0]),
    ] {
        let (mut found, mut got, mut offset) = (Vec::new(), Vec::new(), 0);
        loop {
            let (entries, next) = browse_folder(total, offset, 5).await;
            got.push(entries.len());
            found.extend(entries);
            match next {
                Some(n) => offset = n,
                None => break,
            }
        }
        assert_eq!(found, expected(total));
        assert_eq!(got, sizes, "{total} nodes");
    }
}

#[tokio::test]
async fn an_offset_past_the_end_is_empty() {
    assert_eq!(browse_folder(7, 7, 5).await, (vec![], None));
    assert_eq!(browse_folder(7, 100, 5).await, (vec![], None));
}

// A folder may link to a node twice. Both links keep their place, so an offset
// means the same thing on every call.
#[test]
fn a_repeated_link_keeps_its_place() {
    let children = |limit: usize| {
        let mut references = page(0, 2, false).references.unwrap();
        references.extend(page(0, 2, false).references.unwrap());
        let cut = references.len() > limit;
        references.truncate(limit);
        Children {
            references,
            cut,
            error: None,
        }
    };
    let ids = |entries: Vec<BrowseEntry>| -> Vec<String> {
        entries.into_iter().map(|e| e.node_id).collect()
    };
    let (first, next) = page_of(children(3), 0).unwrap();
    assert_eq!(ids(first), ["ns=2;s=L0", "ns=2;s=L1", "ns=2;s=L0"]);
    assert_eq!(next, Some(3));
    let (second, next) = page_of(children(6), 3).unwrap();
    assert_eq!(ids(second), ["ns=2;s=L1"]);
    assert_eq!(next, None);
}

#[tokio::test]
async fn a_folder_that_cannot_be_read_is_an_error() {
    let (children, _) = collect(bad_page(StatusCode::BadNodeIdUnknown), vec![], 5).await;
    let err = page_of(children.unwrap(), 0).unwrap_err();
    assert_eq!(err.code, ErrorCode::TagNotFound);
}
