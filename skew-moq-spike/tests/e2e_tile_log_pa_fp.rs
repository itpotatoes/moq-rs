//! e2e-log-4 additions: `optional_policy_binding` and `socket_receipt`.
//! Synthetic JSON only; no socket, no file.
use serde_json::{json, Value};
use skew_moq::e2e_tile::log::*;

const T_US: u64 = 1_000_101;
fn line(endpoint: &str, row: &Value) -> String {
    json!({"schema": LOG_SCHEMA, "session": "synthetic-session", "endpoint": endpoint, "seq": 1,
        "processing_ordinal": 1, "t_us": T_US, "row": row}).to_string()
}
fn binding(c: u64, a: u64, gate_explicit: bool, expiry_explicit: bool) -> Value {
    json!({"kind": "optional_policy_binding", "binding_version": "pa-fp-1", "optional_gate_bytes": c,
        "optional_expiry_age_us": a, "gate_explicit": gate_explicit, "expiry_explicit": expiry_explicit})
}
fn receipt(role: &str, rcv: Value, snd: Value, error: Value) -> Value {
    json!({"kind": "socket_receipt", "role": role, "so_rcvbuf_bytes": rcv, "so_sndbuf_bytes": snd,
        "read_start_us": 1_000_100, "read_end_us": T_US, "local_addr": "127.0.0.1:4443", "error": error})
}
fn accepted(endpoint: &str, row: &Value) -> bool {
    let encoded = line(endpoint, row);
    match LogRecord::from_json_line(&encoded) {
        Ok(record) => {
            let again = record.to_json_line().unwrap();
            let emitted: Value = serde_json::from_str(&again).unwrap();
            assert_eq!(&emitted["row"], row, "round trip must preserve the row exactly");
            assert_eq!(LogRecord::from_json_line(&again).unwrap(), record);
            true
        }
        Err(_) => false,
    }
}

#[test]
fn schema_and_binding_version() {
    assert_eq!(LOG_SCHEMA, "e2e-log-4");
    assert_eq!(OPTIONAL_BINDING_VERSION, "pa-fp-1");
    let old = json!({"schema": "e2e-log-3", "session": "s", "endpoint": "publisher", "seq": 1, "processing_ordinal": 1,
        "t_us": T_US, "row": binding(2_000_000, 60_000, false, false)});
    assert!(LogRecord::from_json_line(&old.to_string()).is_err(), "an e2e-log-3 line is refused by this reader");
    let mut future = old.clone(); future["schema"] = "e2e-log-5".into();
    assert!(LogRecord::from_json_line(&future.to_string()).is_err(), "an unknown future schema is refused");
}

/// Of the 48 value/flag combinations exactly the 20 a command line can
/// produce are valid: an omitted option carries its default (2000000 B,
/// 60000 us); an explicit default stays valid. Publisher-only throughout.
#[test]
fn exactly_the_twenty_reachable_bindings_round_trip_on_the_publisher_only() {
    let (mut valid, mut invalid) = (0, 0);
    for c in [500_000, 1_000_000, 2_000_000] {
        for a in [15_000, 30_000, 45_000, 60_000] {
            for (g, e) in [(false, false), (true, true), (true, false), (false, true)] {
                let row = binding(c, a, g, e);
                let reachable = (g || c == 2_000_000) && (e || a == 60_000);
                assert_eq!(accepted("publisher", &row), reachable, "{row}");
                assert!(!accepted("receiver", &row), "publisher-only: {row}");
                if reachable { valid += 1 } else { invalid += 1 }
            }
        }
    }
    assert_eq!((valid, invalid), (20, 28));
}

#[test]
fn binding_rejects_wrong_values_unknown_and_missing_fields() {
    for c in [0, 1, 499_999, 500_001, 1_500_000, 1_999_999, 2_000_001] {
        assert!(!accepted("publisher", &binding(c, 60_000, true, false)), "gate {c}");
    }
    for a in [0, 14_999, 15_001, 59_999, 60_001, 75_000] {
        assert!(!accepted("publisher", &binding(2_000_000, a, false, true)), "age {a}");
    }
    let good = binding(500_000, 15_000, true, true);
    for (field, bad) in [("binding_version", json!("pa-fp-0")), ("binding_version", json!("")), ("optional_gate_bytes", json!("500000")),
        ("optional_gate_bytes", json!(-500_000)), ("optional_expiry_age_us", json!(15_000.5)), ("gate_explicit", json!("true")),
        ("expiry_explicit", Value::Null)] {
        let mut row = good.clone(); row[field] = bad.clone();
        assert!(!accepted("publisher", &row), "{field} = {bad}");
    }
    let mut row = good.clone(); row["unexpected"] = true.into();
    assert!(!accepted("publisher", &row), "unknown field");
    for field in ["binding_version", "optional_gate_bytes", "optional_expiry_age_us", "gate_explicit", "expiry_explicit"] {
        let mut row = good.clone(); row.as_object_mut().unwrap().remove(field);
        assert!(!accepted("publisher", &row), "missing {field}");
    }
}

#[test]
fn receipt_round_trips_on_both_endpoints_with_null_exactly_when_error() {
    for role in ["publisher", "receiver"] {
        for (rcv, snd, error) in [(json!(212_992), json!(425_984), Value::Null),
            (Value::Null, json!(425_984), json!("SO_RCVBUF: Bad file descriptor (os error 9)")),
            (json!(212_992), Value::Null, json!("SO_SNDBUF: Protocol not available (os error 92)")),
            (Value::Null, Value::Null, json!("dup: Too many open files (os error 24)")),
            (json!(0), json!(u64::MAX), Value::Null)] {
            let row = receipt(role, rcv, snd, error);
            assert!(accepted(role, &row), "{row}");
        }
        let mut row = receipt(role, json!(1), json!(1), Value::Null);
        row["local_addr"] = "[::]:40000".into();
        assert!(accepted(role, &row), "IPv6 local address");
    }
}

#[test]
fn receipt_rejects_role_mismatch_null_error_mismatch_bad_bracket_and_unknown_fields() {
    let good = || receipt("receiver", json!(212_992), json!(212_992), Value::Null);
    assert!(accepted("receiver", &good()));
    assert!(!accepted("publisher", &good()), "role must equal the log's endpoint");
    assert!(!accepted("receiver", &receipt("publisher", json!(1), json!(1), Value::Null)), "role must equal the log's endpoint");
    assert!(!accepted("receiver", &receipt("relay", json!(1), json!(1), Value::Null)), "unknown role");
    for (rcv, snd, error, what) in [
        (Value::Null, json!(1), Value::Null, "null value without error"),
        (json!(1), Value::Null, Value::Null, "null value without error"),
        (Value::Null, Value::Null, Value::Null, "null values without error"),
        (json!(1), json!(1), json!("SO_RCVBUF: x"), "error with both values"),
        (Value::Null, json!(1), json!(""), "empty error"),
        (json!(-1), json!(1), Value::Null, "negative value"),
        (json!("212992"), json!(1), Value::Null, "string value"),
        (json!(1.5), json!(1), Value::Null, "fractional value"),
    ] {
        assert!(!accepted("receiver", &receipt("receiver", rcv, snd, error)), "{what}");
    }
    for (field, bad) in [("read_start_us", json!(T_US + 1)), ("read_end_us", json!(T_US + 1)), ("local_addr", json!("")),
        ("local_addr", json!("localhost:4443")), ("local_addr", json!("127.0.0.1")), ("read_start_us", json!(-1))] {
        let mut row = good(); row[field] = bad.clone();
        assert!(!accepted("receiver", &row), "{field} = {bad}");
    }
    let mut row = good(); row["unexpected"] = true.into();
    assert!(!accepted("receiver", &row), "unknown field");
    for field in ["role", "so_rcvbuf_bytes", "so_sndbuf_bytes", "read_start_us", "read_end_us", "local_addr", "error"] {
        let mut row = good(); row.as_object_mut().unwrap().remove(field);
        assert!(!accepted("receiver", &row), "missing {field} (nullable fields are required keys)");
    }
}
