use super::*;

// Clients gate on these hints (fieldworks-adapters#15): an unannotated
// tool counts as a possible plant write under MCP's defaults.
#[test]
fn tool_annotations_declare_read_only_and_destructive() {
    let tools = ModbusMcpServer::new().tool_router.list_all();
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

// ── Old readings (fieldworks-adapters#35) ─────────────────────────────────

#[test]
fn a_scan_entry_is_current() {
    assert_eq!(
        scan_entry("holding", 100, 1234u16, "2026-06-10T00:00:00.000Z"),
        json!({"tag_id": "holding:100", "value": 1234, "quality": "good",
               "timestamp": "2026-06-10T00:00:00.000Z", "stale": false})
    );
}
