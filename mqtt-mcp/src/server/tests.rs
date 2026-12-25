use super::*;

// Clients gate on these hints (fieldworks-adapters#15): an unannotated
// tool counts as a possible plant write under MCP's defaults.
#[test]
fn tool_annotations_declare_read_only_and_destructive() {
    let tools = MqttMcpServer::new().tool_router.list_all();
    assert_eq!(tools.len(), 9);
    for tool in tools {
        let a = tool
            .annotations
            .as_ref()
            .unwrap_or_else(|| panic!("{} has no annotations", tool.name));
        assert_eq!(a.open_world_hint, Some(true), "{}", tool.name);
        match tool.name.as_ref() {
            "connect" | "disconnect" => {
                assert_eq!(a.read_only_hint, Some(false), "{}", tool.name);
                assert_eq!(a.destructive_hint, Some(false), "{}", tool.name);
            }
            "write_tag" => {
                assert_eq!(a.read_only_hint, Some(false));
                assert_eq!(a.destructive_hint, Some(true));
                // A repeated write isn't always a no-op (MQTT publishes
                // an event at QoS 1), so don't invite client retries.
                assert_eq!(a.idempotent_hint, None);
            }
            _ => assert_eq!(a.read_only_hint, Some(true), "{}", tool.name),
        }
    }
}

// ── Retained messages (fieldworks-adapters#27) ────────────────────────────

fn message(payload: &str, retain: bool) -> ReceivedMessage {
    ReceivedMessage {
        topic: "t".into(),
        payload: payload.into(),
        timestamp: "2026-06-10T00:00:00.000Z".into(),
        retain,
    }
}

#[test]
fn a_scan_entry_reports_quality_like_a_read() {
    let live = scan_entry(&message("42.5", false));
    assert_eq!(
        live,
        json!({"topic": "t", "last_value": 42.5, "quality": "good",
               "timestamp": "2026-06-10T00:00:00.000Z", "stale": false, "retain": false})
    );
    let stored = scan_entry(&message("42.5", true));
    assert_eq!(stored["quality"], "uncertain");
    assert_eq!(stored["stale"], true);
    assert_eq!(stored["retain"], true);
}

#[test]
fn a_scan_entry_uses_the_payloads_own_quality_and_timestamp() {
    let payload = r#"{"value": 7, "quality": "bad", "timestamp": "2020-01-01T00:00:00.000Z"}"#;
    let entry = scan_entry(&message(payload, false));
    assert_eq!(entry["quality"], "bad");
    assert_eq!(entry["timestamp"], "2020-01-01T00:00:00.000Z");
}

#[test]
fn a_cached_value_is_uncertain_at_best() {
    for (payload, expected) in [
        ("1.5", Quality::Uncertain),
        (r#"{"value": 1, "quality": "bad"}"#, Quality::Bad),
    ] {
        let cached = from_cache(message(payload, false).to_vqt());
        assert_eq!((cached.quality, cached.stale), (expected, Some(true)));
    }
}

// ── Client ID (fieldworks-adapters#29) ────────────────────────────────────

#[test]
fn the_callers_client_id_is_used_exactly() {
    let options = Some(json!({"client_id": "Line-3/adapter"}));
    assert_eq!(client_id(&options, true), "Line-3/adapter");
    assert_eq!(client_id(&options, false), "Line-3/adapter");
}

#[test]
fn a_saved_session_keeps_a_fixed_default_id() {
    // A new ID on every start would never find its session, and would leave
    // one behind on the broker each time.
    assert_eq!(client_id(&None, false), connection::FIXED_CLIENT_ID);
    assert_eq!(client_id(&None, true), connection::default_client_id());
    assert_ne!(client_id(&None, true), connection::FIXED_CLIENT_ID);
}

#[tokio::test]
async fn connect_reports_a_closed_port_without_retrying() {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    drop(listener);
    let started = Instant::now();
    let result = MqttMcpServer::new()
        .connect(Parameters(ConnectParams {
            host: "127.0.0.1".into(),
            port,
            timeout_ms: None,
            options: None,
        }))
        .await
        .unwrap();
    assert_eq!(result.is_error, Some(true));
    assert!(started.elapsed() < Duration::from_secs(2));
}
