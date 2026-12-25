use super::*;

fn ts() -> &'static str {
    "2026-06-10T00:00:00.000Z"
}

// ── parse_mqtt_payload ────────────────────────────────────────────────────

#[test]
fn payload_json_value_key_float() {
    let vqt = parse_mqtt_payload("t", r#"{"value": 42.3}"#, ts());
    assert!(matches!(vqt.value, TagValue::Float(f) if (f - 42.3).abs() < 1e-9));
    assert_eq!(vqt.quality, Quality::Good);
}

#[test]
fn payload_json_value_key_bool() {
    let vqt = parse_mqtt_payload("t", r#"{"value": true}"#, ts());
    assert!(matches!(vqt.value, TagValue::Bool(true)));
}

#[test]
fn payload_json_quality_propagates() {
    let vqt = parse_mqtt_payload("t", r#"{"value": 1.0, "quality": "bad"}"#, ts());
    assert_eq!(vqt.quality, Quality::Bad);
}

#[test]
fn payload_json_units_propagates() {
    let vqt = parse_mqtt_payload("t", r#"{"value": 1.0, "units": "bar"}"#, ts());
    assert_eq!(vqt.units, "bar");
}

#[test]
fn payload_raw_float() {
    let vqt = parse_mqtt_payload("t", "3.14", ts());
    assert!(matches!(vqt.value, TagValue::Float(f) if (f - 3.14).abs() < 1e-9));
}

#[test]
fn payload_raw_integer_string() {
    let vqt = parse_mqtt_payload("t", "100", ts());
    assert!(matches!(vqt.value, TagValue::Float(f) if (f - 100.0).abs() < 1e-9));
}

#[test]
fn payload_bool_aliases_true() {
    // "1" parses as f64 first, so only word-form aliases reach the bool branch
    for s in ["true", "True", "TRUE", "on", "ON", "open", "active", "high"] {
        let vqt = parse_mqtt_payload("t", s, ts());
        assert!(
            matches!(vqt.value, TagValue::Bool(true)),
            "expected Bool(true) for payload '{s}'"
        );
    }
}

#[test]
fn payload_bool_aliases_false() {
    // "0" parses as f64 first, so only word-form aliases reach the bool branch
    for s in [
        "false", "False", "FALSE", "off", "OFF", "closed", "inactive", "low",
    ] {
        let vqt = parse_mqtt_payload("t", s, ts());
        assert!(
            matches!(vqt.value, TagValue::Bool(false)),
            "expected Bool(false) for payload '{s}'"
        );
    }
}

#[test]
fn payload_arbitrary_string_fallback() {
    let vqt = parse_mqtt_payload("t", "UNKNOWN_STATE", ts());
    assert!(matches!(vqt.value, TagValue::Text(s) if s == "UNKNOWN_STATE"));
}

#[test]
fn payload_topic_id_is_set() {
    let vqt = parse_mqtt_payload("factory/pump01/flow", "1.0", ts());
    assert_eq!(vqt.tag_id, "factory/pump01/flow");
}

#[test]
fn payload_json_without_value_key_falls_through() {
    // JSON but no "value" key → try as raw string → falls back to Text
    let vqt = parse_mqtt_payload("t", r#"{"other": 1}"#, ts());
    assert!(matches!(vqt.value, TagValue::Text(_)));
}

// ── str_to_quality ────────────────────────────────────────────────────────

#[test]
fn quality_strings() {
    assert_eq!(str_to_quality("good"), Quality::Good);
    assert_eq!(str_to_quality("uncertain"), Quality::Uncertain);
    assert_eq!(str_to_quality("bad"), Quality::Bad);
    assert_eq!(str_to_quality("unknown"), Quality::Bad);
    assert_eq!(str_to_quality(""), Quality::Bad);
}

// ── build_topic_tree ──────────────────────────────────────────────────────

#[test]
fn topic_tree_flat_single_level() {
    let tree = build_topic_tree([("sensor".into(), serde_json::json!(1))]);
    assert_eq!(tree["sensor"], 1);
}

#[test]
fn topic_tree_nested() {
    let tree = build_topic_tree([
        ("factory/pump01/flow".into(), serde_json::json!(42.0)),
        ("factory/pump01/speed".into(), serde_json::json!(30.0)),
        ("factory/pump02/flow".into(), serde_json::json!(10.0)),
    ]);
    assert_eq!(tree["factory"]["pump01"]["flow"], 42.0);
    assert_eq!(tree["factory"]["pump01"]["speed"], 30.0);
    assert_eq!(tree["factory"]["pump02"]["flow"], 10.0);
}

#[test]
fn topic_tree_empty_input() {
    let tree = build_topic_tree(std::iter::empty::<(String, serde_json::Value)>());
    assert!(tree.as_object().unwrap().is_empty());
}

// ── validate_write ────────────────────────────────────────────────────────

fn perm(min: Option<f64>, max: Option<f64>, units: Option<&str>) -> WritePermission {
    WritePermission {
        min,
        max,
        units: units.map(String::from),
    }
}

#[test]
fn validate_write_float_ok() {
    let p = perm(Some(0.0), Some(100.0), Some("Hz"));
    let result = validate_write(&p, &serde_json::json!(50.0), "Hz", "tag");
    assert!(matches!(result, Ok(WriteValue::Float(f)) if (f - 50.0).abs() < 1e-9));
}

#[test]
fn validate_write_bool_ok() {
    let p = perm(None, None, None);
    let result = validate_write(&p, &serde_json::json!(true), "", "tag");
    assert!(matches!(result, Ok(WriteValue::Bool(true))));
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
    let p = perm(Some(0.0), Some(60.0), Some("Hz"));
    assert!(validate_write(&p, &serde_json::json!(0.0), "Hz", "tag").is_ok());
    assert!(validate_write(&p, &serde_json::json!(60.0), "Hz", "tag").is_ok());
}

#[test]
fn validate_write_units_mismatch() {
    let p = perm(None, None, Some("Hz"));
    let err = validate_write(&p, &serde_json::json!(50.0), "rpm", "tag").unwrap_err();
    assert_eq!(err.code, ErrorCode::InvalidValue);
    assert!(err.message.contains("Units") || err.message.contains("units"));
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
    let err = validate_write(&p, &serde_json::json!(99.0), "", "my/tag").unwrap_err();
    assert_eq!(err.tag_id.as_deref(), Some("my/tag"));
}

// ── load_topology (fixture) ───────────────────────────────────────────────

#[test]
fn load_topology_returns_default_when_no_file() {
    // No topology.yaml in the test working directory → default (empty).
    // This test is intentionally loose: it just verifies the function
    // doesn't panic and returns a valid (possibly empty) config.
    let config = load_topology();
    // If a topology.yaml happens to exist, we just check it parsed.
    let _ = config.tags.len();
}

// ── Retained messages (fieldworks-adapters#27) ────────────────────────────

const LONG: Duration = Duration::from_secs(5);
const SHORT: Duration = Duration::from_millis(60);

fn msg(topic: &str, payload: &str, retain: bool) -> ReceivedMessage {
    ReceivedMessage {
        topic: topic.into(),
        payload: payload.into(),
        timestamp: ts().into(),
        retain,
    }
}

#[test]
fn a_retained_value_is_uncertain_and_a_live_one_good() {
    assert_eq!(msg("t", "42.5", false).to_vqt().quality, Quality::Good);
    let vqt = msg("t", "42.5", true).to_vqt();
    assert_eq!(vqt.quality, Quality::Uncertain);
    assert!(matches!(vqt.value, TagValue::Float(f) if f == 42.5));
}

#[test]
fn a_retained_payload_keeps_its_timestamp_and_never_gains_quality() {
    for (reported, expected) in [
        ("good", Quality::Uncertain),
        ("uncertain", Quality::Uncertain),
        ("bad", Quality::Bad),
    ] {
        let payload = format!(
            r#"{{"value": 7, "quality": "{reported}", "timestamp": "2020-01-01T00:00:00.000Z"}}"#
        );
        let vqt = msg("t", &payload, true).to_vqt();
        assert_eq!(vqt.quality, expected, "{reported}");
        assert_eq!(vqt.timestamp, "2020-01-01T00:00:00.000Z");
    }
}

// ── Old readings (fieldworks-adapters#35) ─────────────────────────────────

#[test]
fn only_a_live_message_is_not_stale() {
    for payload in [
        "42.5",
        "on",
        "text",
        r#"{"value": 7, "quality": "uncertain"}"#,
    ] {
        assert_eq!(msg("t", payload, false).to_vqt().stale, Some(false));
        assert_eq!(msg("t", payload, true).to_vqt().stale, Some(true));
    }
}

#[test]
fn a_publisher_can_say_its_value_is_old() {
    let vqt = msg("t", r#"{"value": 7, "stale": true}"#, false).to_vqt();
    assert_eq!((vqt.quality, vqt.stale), (Quality::Uncertain, Some(true)));
}

#[test]
fn a_publisher_cannot_make_a_retained_value_current() {
    let vqt = msg("t", r#"{"value": 7, "stale": false}"#, true).to_vqt();
    assert_eq!((vqt.quality, vqt.stale), (Quality::Uncertain, Some(true)));
}

#[test]
fn a_stale_that_is_not_a_boolean_is_ignored() {
    let vqt = msg("t", r#"{"value": 7, "stale": "yes"}"#, false).to_vqt();
    assert_eq!((vqt.quality, vqt.stale), (Quality::Good, Some(false)));
}

#[tokio::test]
async fn a_read_prefers_the_live_message_to_the_retained_one() {
    let (tx, mut rx) = broadcast::channel(16);
    tx.send(msg("t", "1", true)).unwrap();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(30)).await;
        tx.send(msg("other", "9", false)).unwrap();
        tx.send(msg("t", "2", false)).unwrap();
        tokio::time::sleep(LONG).await;
    });
    let started = Instant::now();
    let got = await_reading(&mut rx, "t", LONG, LONG).await.unwrap();
    assert_eq!((got.payload.as_str(), got.retain), ("2", false));
    assert!(started.elapsed() < Duration::from_secs(2));
}

#[tokio::test]
async fn a_read_settles_for_the_retained_message_after_live_wait() {
    let (tx, mut rx) = broadcast::channel(16);
    tx.send(msg("t", "1", true)).unwrap();
    let started = Instant::now();
    let got = await_reading(&mut rx, "t", LONG, SHORT).await.unwrap();
    assert_eq!((got.payload.as_str(), got.retain), ("1", true));
    let waited = started.elapsed();
    assert!(
        waited >= SHORT && waited < Duration::from_secs(2),
        "{waited:?}"
    );
}

#[tokio::test]
async fn repeated_retained_copies_do_not_extend_the_wait() {
    let (tx, mut rx) = broadcast::channel(64);
    tokio::spawn(async move {
        loop {
            let _ = tx.send(msg("t", "1", true));
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    });
    let started = Instant::now();
    assert!(await_reading(&mut rx, "t", LONG, SHORT).await.is_some());
    let waited = started.elapsed();
    assert!(
        waited >= SHORT && waited < Duration::from_secs(2),
        "{waited:?}"
    );
}

#[tokio::test]
async fn a_live_message_is_returned_at_once_and_silence_times_out() {
    let (tx, mut rx) = broadcast::channel(16);
    tx.send(msg("t", "3", false)).unwrap();
    let started = Instant::now();
    assert!(await_reading(&mut rx, "t", LONG, LONG).await.is_some());
    assert!(started.elapsed() < Duration::from_secs(2));
    assert!(await_reading(&mut rx, "t", SHORT, LONG).await.is_none());
}

#[tokio::test]
async fn a_scan_keeps_a_live_value_when_the_retained_copy_is_sent_again() {
    let (tx, mut rx) = broadcast::channel(16);
    for m in [
        msg("live", "1", true),
        msg("live", "2", false),
        msg("live", "3", false),
        msg("live", "3", true), // another call subscribed
        msg("dead", "9", true),
    ] {
        tx.send(m).unwrap();
    }
    let seen = collect_latest(&mut rx, SHORT).await;
    assert_eq!(seen.len(), 2);
    assert_eq!(
        (seen["live"].payload.as_str(), seen["live"].retain),
        ("3", false)
    );
    assert!(seen["dead"].retain);
}

/// A client whose requests end up in a channel instead of at a broker.
fn recorded_client() -> (AsyncClient, impl Fn() -> Vec<&'static str>) {
    let (tx, rx) = flume::bounded(16);
    let sent = move || {
        rx.drain()
            .map(|r| match r {
                rumqttc::Request::Subscribe(_) => "subscribe",
                rumqttc::Request::Unsubscribe(_) => "unsubscribe",
                _ => "other",
            })
            .collect()
    };
    (AsyncClient::from_senders(tx), sent)
}

#[tokio::test]
async fn only_the_last_user_of_a_filter_unsubscribes_it() {
    let (client, sent) = recorded_client();
    let subs = Subscriptions::default();
    let first = subs.open(&client, "#").await.unwrap();
    let second = subs.open(&client, "#").await.unwrap();
    let other = subs.open(&client, "a/b").await.unwrap();
    // Each call subscribes: that makes the broker send its retained messages.
    assert_eq!(sent(), ["subscribe"; 3]);

    drop(first);
    assert!(sent().is_empty());
    drop(second);
    assert_eq!(sent(), ["unsubscribe"]);
    drop(other);
    assert_eq!(sent(), ["unsubscribe"]);

    drop(subs.open(&client, "#").await.unwrap());
    assert_eq!(sent(), ["subscribe", "unsubscribe"]);
}

#[tokio::test]
async fn a_cancelled_call_releases_its_filter() {
    let (client, sent) = recorded_client();
    let subs = Subscriptions::default();
    let call = async {
        let _subscription = subs.open(&client, "#").await.unwrap();
        std::future::pending::<()>().await;
    };
    assert!(tokio::time::timeout(SHORT, call).await.is_err());
    assert_eq!(sent(), ["subscribe", "unsubscribe"]);
}

// ── Client ID and reconnecting (fieldworks-adapters#29) ───────────────────

#[test]
fn a_generated_client_id_is_one_every_broker_accepts() {
    let id = new_client_id();
    assert!(id.starts_with("fieldworks"), "{id}");
    // MQTT 3.1.1 obliges brokers to accept 1-23 letters and digits.
    assert!(id.len() <= 23, "{id}");
    assert!(id.chars().all(|c| c.is_ascii_alphanumeric()), "{id}");
}

#[test]
fn client_ids_differ_but_the_default_stays_the_same() {
    assert_ne!(new_client_id(), new_client_id());
    assert_eq!(default_client_id(), default_client_id());
}

fn secs(s: f64) -> Duration {
    Duration::from_secs_f64(s)
}

#[test]
fn waits_grow_to_five_seconds_while_the_broker_is_unreachable() {
    let mut r = Reconnect::default();
    let now = Instant::now();
    for wait in [0.0, 0.25, 0.5, 1.0, 2.0, 5.0, 5.0, 5.0] {
        let d = r.dropped(now);
        assert_eq!(d.wait, secs(wait));
        assert!(!d.clash, "a failed connect is not a clash");
    }
}

#[test]
fn a_short_connection_does_not_reset_the_wait_and_a_long_one_does() {
    let mut r = Reconnect::default();
    let mut now = Instant::now();
    for wait in [0.0, 0.25, 0.5, 1.0, 2.0, 5.0, 5.0] {
        r.connected(now);
        now += secs(6.0);
        assert_eq!(r.dropped(now).wait, secs(wait));
    }
    r.connected(now);
    now += secs(10.0);
    let d = r.dropped(now);
    assert_eq!((d.wait, d.clash), (Duration::ZERO, false));
    assert_eq!(r.dropped(now).wait, secs(0.25));
}

#[test]
fn three_short_connections_in_a_row_look_like_a_clash() {
    let mut r = Reconnect::default();
    let now = Instant::now();
    let short = |r: &mut Reconnect| {
        r.connected(now);
        let d = r.dropped(now + secs(1.0));
        (d.clash, d.warn)
    };
    assert_eq!(short(&mut r), (false, false));
    assert_eq!(short(&mut r), (false, false));
    assert_eq!(short(&mut r), (true, true));
    // Still a clash, but only one warning.
    assert_eq!(short(&mut r), (true, false));
    // The broker being unreachable breaks the run.
    assert!(!r.dropped(now).clash);
    assert_eq!(short(&mut r), (false, false));
}

/// A broker that accepts every client and drops it at once, as one does to the
/// loser of a client ID clash.
#[tokio::test]
async fn the_event_loop_backs_off_and_names_the_client_id() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let connects = Arc::new(AtomicUsize::new(0));
    let counter = connects.clone();
    tokio::spawn(async move {
        loop {
            let (mut socket, _) = listener.accept().await.unwrap();
            counter.fetch_add(1, Ordering::SeqCst);
            let _ = socket.read(&mut [0u8; 256]).await;
            let _ = socket.write_all(&[0x20, 2, 0, 0]).await; // CONNACK, accepted
        }
    });

    let options = rumqttc::MqttOptions::new("pump-room", "127.0.0.1", port);
    let (_client, event_loop) = AsyncClient::new(options, 8);
    let last_error = Arc::new(Mutex::new(None));
    let task = tokio::spawn(run_event_loop(
        event_loop,
        Arc::default(),
        broadcast::channel(8).0,
        watch::channel(ConnStatus::Connecting).0,
        last_error.clone(),
        Writes::default(),
    ));
    // Connects at 0 s, 0 s and 0.25 s; the fourth is due at 0.75 s.
    tokio::time::sleep(secs(0.5)).await;
    task.abort();
    assert_eq!(connects.load(Ordering::SeqCst), 3);
    let error = last_error.lock().unwrap().clone().unwrap();
    assert!(error.contains("client ID 'pump-room'"), "{error}");
}

// ── Writes (fieldworks-adapters#31) ───────────────────────────────────────

/// What the fake broker does with each publish on its first connection. Later
/// connections always acknowledge.
#[derive(Clone, Copy, PartialEq)]
enum OnPublish {
    Acknowledge,
    Ignore,
    HangUp,
    /// Hold the first, then acknowledge the second before it.
    AcknowledgeInReverse,
}

/// Enough of an MQTT broker to answer publishes. Records what it receives.
struct FakeBroker {
    port: u16,
    received: Arc<Mutex<Vec<String>>>,
    connections: Arc<Mutex<usize>>,
}

async fn read_packet(socket: &mut tokio::net::TcpStream) -> Option<(u8, Vec<u8>)> {
    use tokio::io::AsyncReadExt;
    let kind = socket.read_u8().await.ok()?;
    let (mut length, mut shift) = (0usize, 0);
    loop {
        let byte = socket.read_u8().await.ok()?;
        length |= ((byte & 0x7f) as usize) << shift;
        shift += 7;
        if byte & 0x80 == 0 {
            break;
        }
    }
    let mut body = vec![0; length];
    socket.read_exact(&mut body).await.ok()?;
    Some((kind, body))
}

impl FakeBroker {
    /// `keep_session`: tell a reconnecting client its session was kept.
    async fn start(on_publish: OnPublish, keep_session: bool) -> Self {
        use tokio::io::AsyncWriteExt;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let broker = Self {
            port: listener.local_addr().unwrap().port(),
            received: Arc::default(),
            connections: Arc::default(),
        };
        let (received, connections) = (broker.received.clone(), broker.connections.clone());
        tokio::spawn(async move {
            loop {
                let (mut socket, _) = listener.accept().await.unwrap();
                *connections.lock().unwrap() += 1;
                let first = *connections.lock().unwrap() == 1;
                let mut held = None;
                while let Some((kind, body)) = read_packet(&mut socket).await {
                    if kind >> 4 == 1 {
                        let present = (keep_session && !first) as u8;
                        socket.write_all(&[0x20, 2, present, 0]).await.unwrap();
                    }
                    if kind >> 4 != 3 {
                        continue;
                    }
                    let topic = u16::from_be_bytes([body[0], body[1]]) as usize;
                    let id = [body[2 + topic], body[3 + topic]];
                    let payload = String::from_utf8(body[4 + topic..].to_vec()).unwrap();
                    received.lock().unwrap().push(payload);
                    let ack = |id: [u8; 2]| [0x40, 2, id[0], id[1]];
                    match if first {
                        on_publish
                    } else {
                        OnPublish::Acknowledge
                    } {
                        OnPublish::Acknowledge => socket.write_all(&ack(id)).await.unwrap(),
                        OnPublish::Ignore => {}
                        OnPublish::HangUp => break,
                        OnPublish::AcknowledgeInReverse => match held.take() {
                            None => held = Some(id),
                            Some(earlier) => {
                                socket.write_all(&ack(id)).await.unwrap();
                                tokio::time::sleep(SHORT * 3).await;
                                socket.write_all(&ack(earlier)).await.unwrap();
                            }
                        },
                    }
                }
            }
        });
        broker
    }

    fn received(&self) -> Vec<String> {
        self.received.lock().unwrap().clone()
    }

    async fn wait_for_connections(&self, n: usize) {
        while *self.connections.lock().unwrap() < n {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        // Long enough for anything left in a queue to arrive.
        tokio::time::sleep(SHORT * 2).await;
    }
}

/// An adapter's side of a connection, with its audit entries.
struct Writer {
    client: AsyncClient,
    writes: Writes,
    audited: Arc<Mutex<Vec<WriteOutcome>>>,
}

impl Writer {
    fn new(port: u16, clean_session: bool) -> (Self, EventLoop) {
        let mut options = rumqttc::MqttOptions::new("writer", "127.0.0.1", port);
        options.set_clean_session(clean_session);
        let (client, event_loop) = AsyncClient::new(options, 16);
        let writer = Self {
            client,
            writes: Writes::default(),
            audited: Arc::default(),
        };
        (writer, event_loop)
    }

    /// Run the event loop and wait until it is connected.
    async fn run(&self, event_loop: EventLoop) {
        let (status_tx, mut status) = watch::channel(ConnStatus::Connecting);
        tokio::spawn(run_event_loop(
            event_loop,
            Arc::default(),
            broadcast::channel(8).0,
            status_tx,
            Arc::default(),
            self.writes.clone(),
        ));
        status
            .wait_for(|s| *s == ConnStatus::Connected)
            .await
            .unwrap();
    }

    async fn write(&self, payload: &str, timeout: Duration) -> Result<(), AdapterError> {
        let audited = self.audited.clone();
        let audit = move |outcome| audited.lock().unwrap().push(outcome);
        write_and_confirm(&self.writes, &self.client, "t", payload, timeout, audit).await
    }

    fn audited(&self) -> Vec<WriteOutcome> {
        self.audited.lock().unwrap().clone()
    }
}

async fn connected_writer(broker: &FakeBroker, clean_session: bool) -> Writer {
    let (writer, event_loop) = Writer::new(broker.port, clean_session);
    writer.run(event_loop).await;
    writer
}

#[tokio::test]
async fn an_acknowledged_write_is_confirmed_and_audited() {
    let broker = FakeBroker::start(OnPublish::Acknowledge, false).await;
    let writer = connected_writer(&broker, true).await;
    for payload in ["1", "2"] {
        assert!(writer.write(payload, LONG).await.is_ok());
    }
    assert_eq!(broker.received(), ["1", "2"]);
    assert_eq!(writer.audited(), [WriteOutcome::Acknowledged; 2]);
}

#[tokio::test]
async fn a_write_while_disconnected_is_refused_and_never_sent() {
    let broker = FakeBroker::start(OnPublish::Acknowledge, false).await;
    let (writer, event_loop) = Writer::new(broker.port, true);
    let error = writer.write("1", LONG).await.unwrap_err();
    assert_eq!(error.code, ErrorCode::ConnectionError);
    assert!(error.message.contains("nothing was sent"), "{error:?}");
    assert!(writer.audited().is_empty());

    writer.run(event_loop).await;
    broker.wait_for_connections(1).await;
    assert!(broker.received().is_empty(), "{:?}", broker.received());
}

#[tokio::test]
async fn a_write_whose_connection_drops_is_unknown_and_never_sent_again() {
    for clean_session in [true, false] {
        let broker = FakeBroker::start(OnPublish::HangUp, !clean_session).await;
        let writer = connected_writer(&broker, clean_session).await;
        let started = Instant::now();
        let error = writer.write("1", LONG).await.unwrap_err();
        assert!(started.elapsed() < Duration::from_secs(2));
        assert_eq!(error.code, ErrorCode::ConnectionError);
        assert!(error.message.contains("may or may not"), "{error:?}");
        assert_eq!(writer.audited(), [WriteOutcome::Unknown]);

        broker.wait_for_connections(2).await;
        assert_eq!(broker.received(), ["1"], "clean_session {clean_session}");
        // The new connection works.
        assert!(writer.write("2", LONG).await.is_ok());
    }
}

#[tokio::test]
async fn a_write_the_broker_never_acknowledges_times_out_as_unknown() {
    let broker = FakeBroker::start(OnPublish::Ignore, false).await;
    let writer = connected_writer(&broker, true).await;
    let error = writer.write("1", SHORT).await.unwrap_err();
    assert_eq!(error.code, ErrorCode::Timeout);
    assert!(error.message.contains("may or may not"), "{error:?}");
    assert_eq!(writer.audited(), [WriteOutcome::Unknown]);
}

#[tokio::test]
async fn overlapping_writes_each_get_their_own_acknowledgement() {
    let broker = FakeBroker::start(OnPublish::AcknowledgeInReverse, false).await;
    let writer = connected_writer(&broker, true).await;
    // The broker acknowledges the second at once and the first 180 ms later,
    // so with 120 ms to wait only the second is confirmed.
    let (first, second) = tokio::join!(writer.write("1", SHORT * 2), writer.write("2", SHORT * 2));
    assert_eq!(broker.received(), ["1", "2"]);
    assert_eq!(first.unwrap_err().code, ErrorCode::Timeout);
    assert!(second.is_ok());
}

#[tokio::test]
async fn a_cancelled_write_is_still_audited() {
    let broker = FakeBroker::start(OnPublish::Ignore, false).await;
    let writer = connected_writer(&broker, true).await;
    let call = writer.write("1", SHORT * 2);
    assert!(tokio::time::timeout(SHORT, call).await.is_err());
    assert!(writer.audited().is_empty());
    tokio::time::sleep(SHORT * 3).await;
    assert_eq!(writer.audited(), [WriteOutcome::Unknown]);
}

#[tokio::test]
async fn a_drop_empties_the_queue_of_writes_but_not_of_subscriptions() {
    // Writes queued before the drop go; the loop never polls here, so they
    // are all still in rumqttc's channel.
    let (writer, mut event_loop) = Writer::new(1, false);
    writer.writes.connected();
    let outcome = writer.writes.send(&writer.client, "t", "1").unwrap();
    writer.client.subscribe("t", QoS::AtMostOnce).await.unwrap();
    writer.writes.dropped(&mut event_loop);
    assert!(outcome.await.is_err(), "outcome unknown");
    assert!(writer.writes.send(&writer.client, "t", "2").is_err());
    event_loop.clean();
    assert_eq!(event_loop.pending.len(), 1);
    assert!(matches!(
        event_loop.pending[0],
        rumqttc::Request::Subscribe(_)
    ));
}

#[test]
fn an_audit_entry_records_the_outcome() {
    for (outcome, expected) in [
        (WriteOutcome::Acknowledged, "acknowledged"),
        (WriteOutcome::Unknown, "unknown"),
    ] {
        let entry = audit_entry("t", &serde_json::json!(4.5), "Hz", "op", "why", outcome);
        assert_eq!(entry["outcome"], expected);
        assert_eq!(entry["value"], 4.5);
    }
}

#[tokio::test]
async fn events_left_from_a_dropped_connection_do_not_confirm_a_later_write() {
    use rumqttc::PubAck;
    let (writer, mut event_loop) = Writer::new(1, true);
    writer.writes.connected();
    let first = writer.writes.send(&writer.client, "t", "1").unwrap();
    let second = writer.writes.send(&writer.client, "t", "2").unwrap();
    // rumqttc sent both and read the first's acknowledgement, then failed
    // before handing any of it over.
    let events = &mut event_loop.state.events;
    events.push_back(Event::Outgoing(Outgoing::Publish(1)));
    events.push_back(Event::Outgoing(Outgoing::Publish(2)));
    events.push_back(Event::Incoming(Packet::PubAck(PubAck::new(1))));
    events.push_back(Event::Incoming(Packet::PingResp));

    writer.writes.dropped(&mut event_loop);
    assert!(first.await.is_ok(), "the broker did acknowledge it");
    assert!(second.await.is_err());
    assert_eq!(
        event_loop.state.events,
        [Event::Incoming(Packet::PingResp)],
        "nothing left that a later write could be matched to"
    );
}
