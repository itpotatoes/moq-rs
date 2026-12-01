use serde_json::{json, Value};
use skew_moq::e2e_tile::{contract::*, log::*};

fn cases() -> Vec<(Endpoint, Value)> {
    let sub = json!({"track":"t0-v8","incarnation":2,"request":16});
    let obj = json!({"subscription":sub,"phase":"run","frame":10});
    let ctl = json!({"version":CONTROL_VERSION,"session":"synthetic-session","request":16,"incarnation":2,"track":"t0-v8","first_frame":10,"phase":"run"});
    let member = json!({"subscription":sub,"first_retirement_deadline_us":300,"ready_object":obj});
    let cut = json!({"subscription":sub,"effective_us":200,"retirement_deadline_us":300,"outcome":"retained"});
    use Endpoint::{Publisher as P, Receiver as R};
    vec![
        (R,json!({"kind":"opening","source_commit":"82395cec06eb37ee59467dcca0ea142956011554","catalogue_sha256":"a".repeat(64),"pose_sha256":"b".repeat(64),"t0_us":0,"arm":"T","host_clock_id":"synthetic-host-boot","clock":"CLOCK_MONOTONIC","max_request_id":16384,"simultaneous_event_order":"synthetic-test-order","incarnation_tie_rule":"synthetic-test-rule","data_before_ctl_limit_bytes":32,"data_before_ctl_limit_objects":1})),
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
    ]
}

fn record(endpoint: Endpoint, value: Value) -> LogRecord {
    LogRecord { schema: LOG_SCHEMA.into(), session:"synthetic-session".into(), endpoint,
        seq:0, t_us:50_000_000, row:serde_json::from_value(value).unwrap() }
}

#[test]
fn every_row_type_roundtrips_without_loss() {
    let examples = cases();
    assert_eq!(examples.len(),32);
    let mut kinds = std::collections::BTreeSet::new();
    for (endpoint, value) in examples {
        kinds.insert(value["kind"].as_str().unwrap().to_owned());
        let row = record(endpoint,value);
        let encoded = row.to_json_line().unwrap();
        assert!(encoded.ends_with('\n'));
        assert_eq!(encoded.bytes().filter(|b| *b == b'\n').count(),1);
        assert_eq!(LogRecord::from_json_line(&encoded).unwrap(),row);
        assert_eq!(LogRecord::from_json_line(encoded.trim_end()).unwrap(),row);
    }
    assert_eq!(kinds.len(),32);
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
    row.schema = "e2e-log-2".into();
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
