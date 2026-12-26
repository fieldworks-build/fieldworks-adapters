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

// ── Writes whose answer is lost (#34) ─────────────────────────────────────

use std::sync::Arc;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
    sync::Mutex,
};

/// What a fake device does with a write it has received.
#[derive(Clone, Copy)]
enum Device {
    Confirms,
    Raises(u8),
    HangsUp,
    StaysSilent,
}

/// Writes 20 to holding:210 on a fake device. Returns the result and whether
/// the connection was kept.
async fn write_to(device: Device) -> (Result<(), WriteError>, bool) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.unwrap();
        let mut request = [0u8; 12];
        socket.read_exact(&mut request).await.unwrap();
        assert_eq!(request[7..], [6, 0, 210, 0, 20]);
        match device {
            Device::Confirms => socket.write_all(&request).await.unwrap(),
            Device::Raises(code) => {
                let mut answer = request[..9].to_vec();
                (answer[5], answer[7], answer[8]) = (3, 0x86, code);
                socket.write_all(&answer).await.unwrap();
            }
            Device::HangsUp => return,
            Device::StaysSilent => {}
        }
        std::future::pending::<()>().await;
    });
    let inner = Arc::new(Mutex::new(Some(ModbusConnection {
        ctx: tcp::connect_slave(addr, Slave(1)).await.unwrap(),
        host: addr.ip().to_string(),
        port: addr.port(),
        slave: Slave(1),
        connected_at: Instant::now(),
        last_error: None,
        topology: Default::default(),
    })));
    let guard = inner.clone().lock_owned().await;
    let request = WriteRequest::Registers(vec![20]);
    let result = send_write(guard, 210, request, 100, "holding:210").await;
    let kept = inner.lock().await.is_some();
    (result, kept)
}

#[tokio::test]
async fn a_confirmed_write_keeps_the_connection() {
    let (result, kept) = write_to(Device::Confirms).await;
    assert!(result.is_ok());
    assert!(kept);
}

#[tokio::test]
async fn a_hang_up_leaves_a_write_unknown() {
    let (result, kept) = write_to(Device::HangsUp).await;
    match result {
        Err(WriteError::Unknown { code, .. }) => assert_eq!(code, ErrorCode::ConnectionError),
        other => panic!("{other:?}"),
    }
    assert!(!kept);
}

// Its late answer would be taken for the next call's.
#[tokio::test]
async fn silence_leaves_a_write_unknown_and_drops_the_connection() {
    let (result, kept) = write_to(Device::StaysSilent).await;
    match result {
        Err(WriteError::Unknown { code, .. }) => assert_eq!(code, ErrorCode::Timeout),
        other => panic!("{other:?}"),
    }
    assert!(!kept);
}

#[tokio::test]
async fn an_exception_that_rejects_a_write_is_a_refusal() {
    for (exception, expected) in [
        (0x01, ErrorCode::TagNotWritable),
        (0x02, ErrorCode::TagNotFound),
        (0x03, ErrorCode::InvalidValue),
        (0x06, ErrorCode::ConnectionError),
        (0x0A, ErrorCode::ConnectionError),
    ] {
        match write_to(Device::Raises(exception)).await.0 {
            Err(WriteError::Refused(e)) => assert_eq!(e.code, expected, "{exception:#x}"),
            other => panic!("{exception:#x}: {other:?}"),
        }
    }
}

// Failed while doing it, still working on it, no reply from the target.
#[tokio::test]
async fn an_exception_after_the_write_was_accepted_leaves_it_unknown() {
    for exception in [0x04, 0x05, 0x0B] {
        let (result, _) = write_to(Device::Raises(exception)).await;
        assert!(
            matches!(result, Err(WriteError::Unknown { .. })),
            "{exception:#x}: {result:?}"
        );
    }
}
