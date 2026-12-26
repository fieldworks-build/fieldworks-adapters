use super::*;

// ── parse_tag_id ──────────────────────────────────────────────────────────

#[test]
fn parse_holding_default_uint16() {
    let t = parse_tag_id("holding:100").unwrap();
    assert_eq!(
        t,
        ParsedTag::Holding {
            address: 100,
            data_type: DataType::Uint16
        }
    );
}

#[test]
fn parse_holding_float32() {
    let t = parse_tag_id("holding:100:float32").unwrap();
    assert_eq!(
        t,
        ParsedTag::Holding {
            address: 100,
            data_type: DataType::Float32
        }
    );
}

#[test]
fn parse_input_int16() {
    let t = parse_tag_id("input:5:int16").unwrap();
    assert_eq!(
        t,
        ParsedTag::Input {
            address: 5,
            data_type: DataType::Int16
        }
    );
}

#[test]
fn parse_input_int32() {
    let t = parse_tag_id("input:5:int32").unwrap();
    assert_eq!(
        t,
        ParsedTag::Input {
            address: 5,
            data_type: DataType::Int32
        }
    );
}

#[test]
fn parse_coil() {
    assert_eq!(
        parse_tag_id("coil:5").unwrap(),
        ParsedTag::Coil { address: 5 }
    );
}

#[test]
fn parse_discrete() {
    assert_eq!(
        parse_tag_id("discrete:3").unwrap(),
        ParsedTag::Discrete { address: 3 }
    );
}

#[test]
fn parse_coil_rejects_data_type_suffix() {
    let err = parse_tag_id("coil:5:uint16").unwrap_err();
    assert_eq!(err.code, ErrorCode::TagNotFound);
    assert!(err.message.contains("boolean"));
}

#[test]
fn parse_discrete_rejects_data_type_suffix() {
    let err = parse_tag_id("discrete:5:uint16").unwrap_err();
    assert_eq!(err.code, ErrorCode::TagNotFound);
}

#[test]
fn parse_unknown_register_type() {
    let err = parse_tag_id("bogus:5").unwrap_err();
    assert_eq!(err.code, ErrorCode::TagNotFound);
    assert!(err.message.contains("register type"));
}

#[test]
fn parse_unknown_data_type() {
    let err = parse_tag_id("holding:100:bogus").unwrap_err();
    assert_eq!(err.code, ErrorCode::TagNotFound);
    assert!(err.message.contains("data_type"));
}

#[test]
fn parse_non_numeric_address() {
    let err = parse_tag_id("holding:abc").unwrap_err();
    assert_eq!(err.code, ErrorCode::TagNotFound);
}

#[test]
fn parse_address_out_of_u16_range() {
    assert!(parse_tag_id("holding:99999").is_err());
}

#[test]
fn parse_missing_address() {
    assert!(parse_tag_id("holding").is_err());
}

#[test]
fn parse_too_many_parts() {
    assert!(parse_tag_id("holding:100:float32:extra").is_err());
}

#[test]
fn parse_empty_string() {
    assert!(parse_tag_id("").is_err());
}

#[test]
fn parsed_tag_is_writable_type() {
    assert!(ParsedTag::Holding {
        address: 0,
        data_type: DataType::Uint16
    }
    .is_writable_type());
    assert!(ParsedTag::Coil { address: 0 }.is_writable_type());
    assert!(!ParsedTag::Input {
        address: 0,
        data_type: DataType::Uint16
    }
    .is_writable_type());
    assert!(!ParsedTag::Discrete { address: 0 }.is_writable_type());
}

// ── registers_to_value / value_to_registers round trips ──────────────────

#[test]
fn uint16_round_trip() {
    let regs = value_to_registers(&json!(1234.0), DataType::Uint16, "t").unwrap();
    let v = registers_to_value(&regs, DataType::Uint16).unwrap();
    assert!(matches!(v, TagValue::Float(f) if (f - 1234.0).abs() < 1e-9));
}

#[test]
fn int16_round_trip_negative() {
    let regs = value_to_registers(&json!(-42.0), DataType::Int16, "t").unwrap();
    let v = registers_to_value(&regs, DataType::Int16).unwrap();
    assert!(matches!(v, TagValue::Float(f) if (f - (-42.0)).abs() < 1e-9));
}

#[test]
fn float32_round_trip() {
    let regs = value_to_registers(&json!(312.7_f32 as f64), DataType::Float32, "t").unwrap();
    assert_eq!(regs.len(), 2);
    let v = registers_to_value(&regs, DataType::Float32).unwrap();
    assert!(matches!(v, TagValue::Float(f) if (f - 312.7).abs() < 1e-3));
}

#[test]
fn int32_round_trip_negative() {
    let regs = value_to_registers(&json!(-100000.0), DataType::Int32, "t").unwrap();
    assert_eq!(regs.len(), 2);
    let v = registers_to_value(&regs, DataType::Int32).unwrap();
    assert!(matches!(v, TagValue::Float(f) if (f - (-100000.0)).abs() < 1e-9));
}

#[test]
fn float32_word_order_is_high_word_first() {
    // 1.0f32 = 0x3F800000 → hi word 0x3F80, lo word 0x0000
    let regs = value_to_registers(&json!(1.0), DataType::Float32, "t").unwrap();
    assert_eq!(regs, vec![0x3F80, 0x0000]);
}

#[test]
fn uint16_out_of_range_rejected() {
    let err = value_to_registers(&json!(70000.0), DataType::Uint16, "t").unwrap_err();
    assert_eq!(err.code, ErrorCode::InvalidValue);
}

#[test]
fn uint16_negative_rejected() {
    let err = value_to_registers(&json!(-1.0), DataType::Uint16, "t").unwrap_err();
    assert_eq!(err.code, ErrorCode::InvalidValue);
}

#[test]
fn int16_out_of_range_rejected() {
    let err = value_to_registers(&json!(40000.0), DataType::Int16, "t").unwrap_err();
    assert_eq!(err.code, ErrorCode::InvalidValue);
}

#[test]
fn non_numeric_value_rejected() {
    let err = value_to_registers(&json!("bad"), DataType::Uint16, "t").unwrap_err();
    assert_eq!(err.code, ErrorCode::InvalidValue);
}

#[test]
fn fractional_uint16_rejected() {
    let err = value_to_registers(&json!(1.5), DataType::Uint16, "t").unwrap_err();
    assert_eq!(err.code, ErrorCode::InvalidValue);
}

#[test]
fn registers_to_value_short_response_errors() {
    let err = registers_to_value(&[], DataType::Uint16).unwrap_err();
    assert_eq!(err.code, ErrorCode::ConnectionError);
    let err = registers_to_value(&[1], DataType::Float32).unwrap_err();
    assert_eq!(err.code, ErrorCode::ConnectionError);
}

// ── error mapping ─────────────────────────────────────────────────────────

#[test]
fn exception_illegal_data_address_is_tag_not_found() {
    let err = map_exception_code(tokio_modbus::ExceptionCode::IllegalDataAddress, "t", false);
    assert_eq!(err.code, ErrorCode::TagNotFound);
}

#[test]
fn exception_illegal_function_on_write_is_tag_not_writable() {
    let err = map_exception_code(tokio_modbus::ExceptionCode::IllegalFunction, "t", true);
    assert_eq!(err.code, ErrorCode::TagNotWritable);
}

#[test]
fn exception_illegal_function_on_read_is_connection_error() {
    let err = map_exception_code(tokio_modbus::ExceptionCode::IllegalFunction, "t", false);
    assert_eq!(err.code, ErrorCode::ConnectionError);
}

#[test]
fn exception_illegal_data_value_is_invalid_value() {
    let err = map_exception_code(tokio_modbus::ExceptionCode::IllegalDataValue, "t", true);
    assert_eq!(err.code, ErrorCode::InvalidValue);
}

#[test]
fn exception_device_busy_is_connection_error() {
    let err = map_exception_code(tokio_modbus::ExceptionCode::ServerDeviceBusy, "t", false);
    assert_eq!(err.code, ErrorCode::ConnectionError);
}

#[test]
fn exception_error_includes_tag_id() {
    let err = map_exception_code(
        tokio_modbus::ExceptionCode::IllegalDataAddress,
        "holding:5",
        false,
    );
    assert_eq!(err.tag_id.as_deref(), Some("holding:5"));
}

// ── build_tag_tree ────────────────────────────────────────────────────────

fn tag(tag_id: &str) -> TopologyTag {
    TopologyTag {
        tag_id: tag_id.to_string(),
        name: tag_id.to_string(),
        description: String::new(),
        units: String::new(),
        data_type: "uint16".to_string(),
        writable: false,
        process_area: String::new(),
        equipment_id: String::new(),
        normal_range: None,
    }
}

#[test]
fn tag_tree_groups_by_register_type() {
    let tags = vec![
        tag("holding:100"),
        tag("input:5"),
        tag("coil:1"),
        tag("discrete:2"),
    ];
    let tree = build_tag_tree(&tags);
    assert_eq!(tree["holding"].as_array().unwrap().len(), 1);
    assert_eq!(tree["input"].as_array().unwrap().len(), 1);
    assert_eq!(tree["coil"].as_array().unwrap().len(), 1);
    assert_eq!(tree["discrete"].as_array().unwrap().len(), 1);
}

#[test]
fn tag_tree_skips_malformed_tag_id() {
    let tags = vec![tag("holding:100"), tag("not-a-valid-tag")];
    let tree = build_tag_tree(&tags);
    assert_eq!(tree["holding"].as_array().unwrap().len(), 1);
}

#[test]
fn tag_tree_empty_input() {
    let tree = build_tag_tree(&[]);
    assert!(tree["holding"].as_array().unwrap().is_empty());
    assert!(tree["coil"].as_array().unwrap().is_empty());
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
    let result = validate_write(&p, &json!(50.0), "Hz", "tag");
    assert!(matches!(result, Ok(WriteValue::Float(f)) if (f - 50.0).abs() < 1e-9));
}

#[test]
fn validate_write_bool_ok() {
    let p = perm(None, None, None);
    let result = validate_write(&p, &json!(true), "", "tag");
    assert!(matches!(result, Ok(WriteValue::Bool(true))));
}

#[test]
fn validate_write_below_min() {
    let p = perm(Some(10.0), Some(100.0), None);
    let err = validate_write(&p, &json!(5.0), "", "tag").unwrap_err();
    assert_eq!(err.code, ErrorCode::InvalidValue);
    assert!(err.message.contains("minimum"));
}

#[test]
fn validate_write_above_max() {
    let p = perm(Some(0.0), Some(60.0), None);
    let err = validate_write(&p, &json!(61.0), "", "tag").unwrap_err();
    assert_eq!(err.code, ErrorCode::InvalidValue);
    assert!(err.message.contains("maximum"));
}

#[test]
fn validate_write_units_mismatch() {
    let p = perm(None, None, Some("Hz"));
    let err = validate_write(&p, &json!(50.0), "rpm", "tag").unwrap_err();
    assert_eq!(err.code, ErrorCode::InvalidValue);
}

#[test]
fn validate_write_string_rejected() {
    let p = perm(None, None, None);
    let err = validate_write(&p, &json!("bad"), "", "tag").unwrap_err();
    assert_eq!(err.code, ErrorCode::InvalidValue);
}

// ── register_count / tag_units ────────────────────────────────────────────

#[test]
fn register_count_matches_data_type_width() {
    assert_eq!(register_count(DataType::Uint16), 1);
    assert_eq!(register_count(DataType::Int16), 1);
    assert_eq!(register_count(DataType::Float32), 2);
    assert_eq!(register_count(DataType::Int32), 2);
}

#[test]
fn tag_units_finds_matching_tag() {
    let config = TopologyConfig {
        tags: vec![TopologyTag {
            tag_id: "holding:100".to_string(),
            name: "Flow".to_string(),
            description: String::new(),
            units: "m3/h".to_string(),
            data_type: "uint16".to_string(),
            writable: false,
            process_area: String::new(),
            equipment_id: String::new(),
            normal_range: None,
        }],
        write_permissions: HashMap::new(),
    };
    assert_eq!(tag_units(&config, "holding:100"), "m3/h");
    assert_eq!(tag_units(&config, "holding:999"), "");
}

// ── load_topology (fixture) ───────────────────────────────────────────────

#[test]
fn load_topology_returns_default_when_no_file() {
    let config = load_topology();
    let _ = config.tags.len();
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
