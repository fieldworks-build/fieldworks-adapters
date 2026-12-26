use super::*;

// Clients gate on these hints (fieldworks-adapters#15): an unannotated
// tool counts as a possible plant write under MCP's defaults.
#[test]
fn tool_annotations_declare_read_only_and_destructive() {
    let tools = OpcUaMcpServer::new().tool_router.list_all();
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

#[tokio::test]
async fn an_offset_needs_depth_one() {
    let params = BrowseParams {
        node_id: None,
        depth: Some(2),
        offset: Some(1000),
    };
    let result = OpcUaMcpServer::new().browse(Parameters(params)).await;
    let error = &result.unwrap().structured_content.unwrap()["error"];
    assert_eq!(error["code"], "INVALID_VALUE");
}
