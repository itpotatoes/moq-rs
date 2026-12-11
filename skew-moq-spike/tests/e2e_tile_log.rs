use serde_json::{json, Value};
use skew_moq::e2e_tile::{contract::*, log::*};

pub(crate) fn cases() -> Vec<(Endpoint, Value)> {
    let sub = json!({"track":"t0-v8","incarnation":2,"request":16});
    let obj = json!({"subscription":sub,"phase":"run","frame":10});
    let ctl = json!({"version":CONTROL_VERSION,"session":"synthetic-session","request":16,"incarnation":2,"track":"t0-v8","first_frame":10,"phase":"run"});
    let member = json!({"subscription":sub,"first_retirement_deadline_us":300,"ready_object":obj});
    let cut = json!({"subscription":sub,"effective_us":200,"retirement_deadline_us":300,"outcome":"retained"});
    use Endpoint::{Publisher as P, Receiver as R};
    vec![
        (R,json!({"kind":"opening","source_commit":"82395cec06eb37ee59467dcca0ea142956011554","catalogue_sha256":"a".repeat(64),"pose_sha256":"b".repeat(64),"t0_us":0,"arm":"T","host_clock_id":"synthetic-host-boot","clock":"CLOCK_MONOTONIC","max_request_id":16384,"policies":EnginePolicies::clarification4()})),
        (R,json!({"kind":"epoch_decision","epoch":3,"effective_us":300,"rung":"(v8,4)","instance":2,"target":["base","ctl","haptic","t0-v8"],"pose_slot":9,"hold_us":500000,"applied":true,"reason":"synthetic"})),
        (R,json!({"kind":"receiver_snapshot","phase":"run","frame":10,"reference_us":333333,"instance":2,"target":["t0-v8"],"requests":[{"subscription":sub,"issued_us":300000,"closed_us":null}],"target_demand":[{"track":"t0-v8","bytes_including_header":32}],"retiring_surplus":[],"complete":true})),
        (R,json!({"kind":"transaction_open","transaction":4,"instance":2,"decision_us":100,"deadline_us":300,"target":["t0-v8"],"entering":[member],"leaving":[]})),
        (R,json!({"kind":"transaction_supersede","transaction":4,"replacement":5,"instance":2,"effective_us":200,"entering":[member],"leaving":[],"cuts":[cut]})),
        (R,json!({"kind":"transaction_close","transaction":4,"instance":2,"effective_us":200,"outcome":"superseded","entering":[member],"leaving":[],"cuts":[cut]})),
        (R,json!({"kind":"request_issued","subscription":sub,"transaction":4,"instance":2,"activation_deadline_us":300100})),
        (R,json!({"kind":"request_result","subscription":sub,"transaction":4,"instance":2,"outcome":"accepted","code":null,"detail":""})),
        (R,json!({"kind":"activation_received","control":ctl,"disposition":"established"})),
        (R,json!({"kind":"obligation_created","object":obj,"instance":2,"reference_us":333333,"deadline_us":433333,"bytes_including_header":32,"target_member":true})),
        (R,json!({"kind":"object_completion","object":obj,"bytes_including_header":32,"first_byte_us":400,"last_byte_us":500,"completed_us":500,"valid":true,"activation_known":true})),
        (R,json!({"kind":"pre_activation_buffer","object":obj,"disposition":"applied","reason":"activation_received","original_completed_us":500,"arrival_ordinal":3,"occupancy_before":1,"occupancy_after":0,"cumulative_overflow":0,"control_accounted":true})),
        (R,json!({"kind":"mature_frame_evaluation","phase":"run","frame":10,"instance":2,"reference_us":333333,"evaluated_us":500000,"outcome":"success","unresolved_at_maturity":[],"obligation_bytes":32,"timely_bytes":32,"window":{"instance":2,"before":[],"after":[{"phase":"run","frame":10}],"included":true}})),
        (R,json!({"kind":"unsubscribe_issued","subscription":sub,"transaction":4,"instance":2,"reason":"retired"})),
        (R,json!({"kind":"timeout","subscription":sub,"transaction":4,"instance":2,"deadline_us":300100,"reason":"activation"})),
        (P,json!({"kind":"subscription_observed","subscription":sub})),
        (P,json!({"kind":"activation_registered","control":ctl,"registered_us":300100,"production_lock_order":3})),
        (P,json!({"kind":"unsubscribe_observed","subscription":sub,"removed_us":800000,"production_lock_order":9})),
        (P,json!({"kind":"publisher_snapshot","phase":"run","frame":10,"reference_us":333333,"eligible":[{"control":ctl,"registered_us":300100,"removed_us":null}],"complete":true,"production_lock_order":4})),
        (P,json!({"kind":"production","object":obj,"reference_us":333333,"expiry_us":393333,"production":{"status":"produced","bytes_including_header":32},"production_lock_order":5})),
        (P,json!({"kind":"admission_wait_start","object":obj,"bytes_including_header":32,"charge_bytes":0})),
        (P,json!({"kind":"admission_wait_end","object":obj,"outcome":"admitted","charge_bytes":32})),
        (P,json!({"kind":"expiry","object":obj,"stage":"waiting","expiry_us":393333,"released_charge_bytes":0})),
        (P,json!({"kind":"cancellation","object":obj,"stage":"ack_waiting","released_charge_bytes":32,"retained_quic_bytes":null,"waiter_unregistered":false})),
        (P,json!({"kind":"reset","object":obj,"stage":"writing","released_charge_bytes":32,"retained_quic_bytes":16,"outcome":"reset"})),
        (P,json!({"kind":"handoff_completed","object":obj,"bytes_including_header":32})),
        (P,json!({"kind":"stream_close","object":obj,"released_charge_bytes":0,"outcome":"closed"})),
        (P,json!({"kind":"charge_balance","admitted_bytes":32,"released_bytes":32,"outstanding_bytes":0,"waiters":0,"streams":0})),
        (P,json!({"kind":"frame_clock_lateness","phase":"run","frame":10,"reference_us":333333,"production_start_us":338334,"late_us":5001,"over_5ms":true,"haptic_tick":false})),
        (R,json!({"kind":"request_allocation","direction":"receiver_to_publisher","request":16,"uses_including_setup":9,"exhausted":false,"purpose":"retry"})),
        (P,json!({"kind":"lifecycle","point":"transport_released","effective_us":40500000,"identities":[sub]})),
        (P,json!({"kind":"task_join","task":"synthetic-forwarder","forced":true,"outcome":"cancelled_and_joined"})),
        (R,json!({"kind":"log_gap","start_us":1,"end_us":2,"dropped_rows":1,"errors":0,"reason":"queue full"})),
        (R,json!({"kind":"closing","rows_before_closing":31,"dropped_rows":0,"io_errors":0,"after_close":0,"measurement_errors":0,"complete_through_us":40500000,"producers_joined":true,"clean":true})),
        (P,json!({"kind":"optional_policy_binding","binding_version":"pa-fp-1","optional_gate_bytes":500000,"optional_expiry_age_us":15000,"gate_explicit":true,"expiry_explicit":true})),
        (R,json!({"kind":"socket_receipt","role":"receiver","so_rcvbuf_bytes":212992,"so_sndbuf_bytes":212992,"read_start_us":49999999,"read_end_us":50000000,"local_addr":"127.0.0.1:4443","error":null})),
    ]
}

fn record(endpoint: Endpoint, value: Value) -> LogRecord {
    LogRecord { schema: LOG_SCHEMA.into(), session:"synthetic-session".into(), endpoint,
        seq:0, processing_ordinal:10, t_us:50_000_000, row:serde_json::from_value(value).unwrap() }
}

#[test]
fn every_row_type_roundtrips_without_loss() {
    let examples = cases();
    assert_eq!(examples.len(),36);
    let mut kinds = std::collections::BTreeSet::new();
    for (endpoint, value) in examples {
        kinds.insert(value["kind"].as_str().unwrap().to_owned());
        let original = value.clone();
        let row = record(endpoint,value);
        let encoded = row.to_json_line().unwrap();
        assert!(encoded.ends_with('\n'));
        assert_eq!(encoded.bytes().filter(|b| *b == b'\n').count(),1);
        assert_eq!(LogRecord::from_json_line(&encoded).unwrap(),row);
        assert_eq!(LogRecord::from_json_line(encoded.trim_end()).unwrap(),row);
        let emitted: Value = serde_json::from_str(&encoded).unwrap();
        assert_eq!(emitted["row"], original, "round trip must preserve original evidence");
    }
    assert_eq!(kinds.len(),36);
}

#[test]
fn absent_production_null_times_local_error_and_warmup_roundtrip() {
    let mut examples = cases();
    for (_, value) in &mut examples {
        if value["kind"] == "production" { value["production"] = json!({"status":"absent","reason":"production failure"}); }
        if value["kind"] == "object_completion" {
            value["first_byte_us"] = Value::Null; value["last_byte_us"] = Value::Null;
            value["activation_known"] = false.into(); value["valid"] = false.into();
            value["object"]["phase"] = "warmup".into();
        }
        if value["kind"] == "request_result" { value["outcome"] = "local_error".into(); value["subscription"]["request"] = Value::Null; }
    }
    for (endpoint,value) in examples {
        let row = record(endpoint,value);
        assert_eq!(LogRecord::from_json_line(&row.to_json_line().unwrap()).unwrap(),row);
    }
}

#[test]
fn malformed_versions_roles_times_and_false_clean_claims_rejected() {
    let examples = cases();
    let mut row = record(examples[0].0, examples[0].1.clone());
    row.schema = "e2e-log-3".into(); // the previous generation is a foreign schema to this reader
    assert!(row.to_json_line().is_err());
    assert!(LogRecord::from_json_line(&serde_json::to_string(&row).unwrap()).is_err());
    row.schema = "e2e-log-5".into(); // an unknown future generation is refused too
    assert!(row.to_json_line().is_err());
    assert!(LogRecord::from_json_line(&serde_json::to_string(&row).unwrap()).is_err());
    let row = record(examples[1].0, examples[1].1.clone());
    let mut raw = serde_json::to_value(&row).unwrap(); raw["row"]["unexpected"] = true.into();
    assert!(LogRecord::from_json_line(&raw.to_string()).is_err());
    let mut raw = serde_json::to_value(&row).unwrap(); raw["t_us"] = json!(0.5);
    assert!(LogRecord::from_json_line(&raw.to_string()).is_err());
    raw["t_us"] = json!(-1); assert!(LogRecord::from_json_line(&raw.to_string()).is_err());
    assert!(LogRecord::from_json_line(&(row.to_json_line().unwrap().repeat(2))).is_err());
    for (endpoint, mut value) in examples {
        let changed = match value["kind"].as_str().unwrap() {
            "opening" => { value["max_request_id"] = 4096.into(); true },
            "epoch_decision" => { value["pose_slot"] = 1401.into(); true },
            "activation_received" => { value["control"]["session"] = "wrong".into(); true },
            "object_completion" => { value["first_byte_us"] = 501.into(); true },
            "charge_balance" => { value["outstanding_bytes"] = 1.into(); true },
            "frame_clock_lateness" => { value["over_5ms"] = false.into(); true },
            "closing" => { value["dropped_rows"] = 1.into(); true },
            "optional_policy_binding" => { value["gate_explicit"] = false.into(); true },
            "socket_receipt" => { value["so_rcvbuf_bytes"] = Value::Null; true },
            _ => false,
        };
        if changed { assert!(record(endpoint,value).to_json_line().is_err()); }
    }
    let mut wrong_endpoint = row; wrong_endpoint.endpoint = Endpoint::Publisher;
    assert!(wrong_endpoint.to_json_line().is_err());
}

#[test]
fn every_terminal_stage_and_outcome_serializes() {
    for stage in [Stage::Waiting,Stage::Admitted,Stage::Opening,Stage::Writing,Stage::AckWaiting,Stage::Closed] {
        assert_eq!(serde_json::from_str::<Stage>(&serde_json::to_string(&stage).unwrap()).unwrap(),stage);
    }
    for outcome in [RequestOutcome::Accepted,RequestOutcome::Refused,RequestOutcome::Error,RequestOutcome::LocalError] {
        assert_eq!(serde_json::from_str::<RequestOutcome>(&serde_json::to_string(&outcome).unwrap()).unwrap(),outcome);
    }
    for outcome in [JoinOutcome::Completed,JoinOutcome::CancelledAndJoined,JoinOutcome::Panicked,JoinOutcome::TimedOut,JoinOutcome::NotStarted] {
        assert_eq!(serde_json::from_str::<JoinOutcome>(&serde_json::to_string(&outcome).unwrap()).unwrap(),outcome);
    }
}

fn object_paths(value: &Value, path: String, paths: &mut Vec<String>) {
    match value {
        Value::Object(fields) => {
            paths.push(path.clone());
            for (key, child) in fields { object_paths(child, format!("{path}/{key}"), paths); }
        }
        Value::Array(children) => {
            for (i, child) in children.iter().enumerate() { object_paths(child, format!("{path}/{i}"), paths); }
        }
        _ => {}
    }
}

#[test]
fn unknown_fields_in_every_nested_evidence_object_are_rejected() {
    for (endpoint, original) in cases() {
        let row = record(endpoint, original);
        let original = serde_json::to_value(row).unwrap();
        let mut paths = Vec::new(); object_paths(&original, String::new(), &mut paths);
        for path in paths {
            let mut changed = original.clone();
            changed.pointer_mut(&path).unwrap().as_object_mut().unwrap()
                .insert("unregistered_evidence".into(), true.into());
            assert!(LogRecord::from_json_line(&changed.to_string()).is_err(), "discarded field at {path}");
        }
    }
}

#[test]
fn deleting_any_required_identity_is_rejected() {
    let required = ["session", "processing_ordinal", "seq", "t_us", "track", "incarnation", "request",
        "subscription", "object", "phase", "frame", "first_frame", "instance", "replacement"];
    for (endpoint, original) in cases() {
        let row = record(endpoint, original);
        let original = serde_json::to_value(row).unwrap();
        let mut paths = Vec::new(); object_paths(&original, String::new(), &mut paths);
        for path in paths {
            let fields = original.pointer(&path).unwrap().as_object().unwrap();
            for key in fields.keys().filter(|key| required.contains(&key.as_str()) ||
                (key.as_str() == "transaction" && fields["transaction"].is_number())) {
                let mut changed = original.clone();
                changed.pointer_mut(&path).unwrap().as_object_mut().unwrap().remove(key);
                assert!(LogRecord::from_json_line(&changed.to_string()).is_err(), "lost identity {path}/{key}");
            }
        }
    }
}
