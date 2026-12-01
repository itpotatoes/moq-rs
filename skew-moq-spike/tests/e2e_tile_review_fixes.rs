use serde_json::{json, Value};
use skew_moq::e2e_tile::{contract::*, log::*};
#[path = "e2e_tile_catalogue_fixture.rs"] mod catalogue_fixture;

fn sub() -> Value { json!({"track":"t0-v8","incarnation":1,"request":2}) }
fn object() -> Value { json!({"subscription":sub(),"phase":"run","frame":0}) }
fn envelope(row: Value) -> Value {
    json!({"schema":LOG_SCHEMA,"session":"synthetic","endpoint":"receiver","seq":0,
           "processing_ordinal":10,"t_us":500000,"row":row})
}

fn policies() -> Value {
    json!({"id":"e2e-engine-policies-1",
        "receiver_event_order":["activation","object_completion","request_result","activation_timeout","transaction_deadline","epoch"],
        "publisher_event_order":["unsubscribe","subscribe_activation","production"],
        "within_class_order":"track_bytewise_then_incarnation_ascending",
        "epoch_order":["pose_read","maturity_evaluation","decision","requests"],
        "first_incarnation":1,"incarnation_scope":"per_track","incarnation_order":"request_issue_order",
        "eligible_incarnation_rule":"latest_activation_then_largest_incarnation",
        "buffer_scope":"per_incarnation","buffer_limit_objects":64,"buffer_apply_order":"original_arrival_order",
        "activation_timeout_us":300000,"skipped_frame_rule":"issued_request_unresolved_at_maturity",
        "window_counts":"non_skipped_frames_only"})
}

#[test]
fn clarification4_opening_binds_all_frozen_values() {
    let opening = envelope(json!({"kind":"opening","source_commit":"3dd924d575259ef1a895277fda653e43576f66d7",
        "catalogue_sha256":"a".repeat(64),"pose_sha256":"b".repeat(64),"t0_us":100,
        "arm":"T","host_clock_id":"synthetic-host","clock":"CLOCK_MONOTONIC","max_request_id":16384,
        "policies":policies()}));
    let record = LogRecord::from_json_line(&opening.to_string()).expect("frozen policy binding required");
    assert_eq!(serde_json::from_str::<Value>(&record.to_json_line().unwrap()).unwrap(), opening);
    for name in policies().as_object().unwrap().keys() {
        let mut bad = opening.clone();
        let item = &mut bad["row"]["policies"][name];
        *item = if item.is_array() { json!([]) } else if item.is_number() { json!(0) } else { json!("different") };
        assert!(LogRecord::from_json_line(&bad.to_string()).is_err(), "accepted wrong {name}");
    }
}

#[test]
fn clarification4_event_families_preserve_buffer_and_window_evidence() {
    let events = [
        json!({"kind":"pre_activation_buffer","object":object(),"disposition":"retained",
            "reason":"activation_unknown","original_completed_us":100,"arrival_ordinal":2,
            "occupancy_before":0,"occupancy_after":1,"cumulative_overflow":0,"control_accounted":false}),
        json!({"kind":"pre_activation_buffer","object":object(),"disposition":"applied",
            "reason":"activation_received","original_completed_us":100,"arrival_ordinal":2,
            "occupancy_before":1,"occupancy_after":0,"cumulative_overflow":0,"control_accounted":true}),
        json!({"kind":"pre_activation_buffer","object":object(),"disposition":"dropped",
            "reason":"activation_timeout","original_completed_us":100,"arrival_ordinal":2,
            "occupancy_before":1,"occupancy_after":0,"cumulative_overflow":0,"control_accounted":false}),
        json!({"kind":"pre_activation_buffer","object":object(),"disposition":"overflow",
            "reason":"capacity_exceeded","original_completed_us":100,"arrival_ordinal":2,
            "occupancy_before":64,"occupancy_after":64,"cumulative_overflow":1,"control_accounted":false}),
        json!({"kind":"mature_frame_evaluation","phase":"run","frame":0,"instance":1,
            "reference_us":0,"evaluated_us":500000,"outcome":"skipped",
            "unresolved_at_maturity":[sub()],"obligation_bytes":0,"timely_bytes":0,"window":{"instance":1,"before":[],"after":[],"included":false}}),
    ];
    for event in events {
        let input = envelope(event);
        let row = LogRecord::from_json_line(&input.to_string()).expect("required clarification 4 evidence must be representable");
        assert_eq!(serde_json::from_str::<Value>(&row.to_json_line().unwrap()).unwrap(), input);
    }
}

#[test]
fn nested_unknown_evidence_is_rejected() {
    // No new fields at envelope level: isolate the nested evidence boundary.
    let mut input = envelope(json!({"kind":"receiver_snapshot","phase":"run","frame":0,
        "reference_us":0,"instance":1,"target":["t0-v8"],
        "requests":[{"subscription":sub(),"issued_us":0,"closed_us":null,"activation_at_ref":true}],
        "target_demand":[],"retiring_surplus":[],"complete":true}));
    input.as_object_mut().unwrap().remove("processing_ordinal");
    let decoded = serde_json::from_value::<Row>(input["row"].clone());
    assert!(decoded.is_err(), "unknown nested evidence must not be silently discarded");
}

#[test]
fn mature_success_failure_skip_and_previous_instance_are_distinct() {
    for outcome in ["success", "failure", "skipped"] {
        let skipped = outcome == "skipped";
        let input = envelope(json!({"kind":"mature_frame_evaluation","phase":"run","frame":0,
            "instance":1,"reference_us":0,"evaluated_us":500000,"outcome":outcome,
            "unresolved_at_maturity":if skipped { json!([sub()]) } else { json!([]) },
            "obligation_bytes":32,"timely_bytes":if outcome=="success" {32}else{0},
            "window":{"instance":1,"before":[],"after":if skipped { json!([]) } else { json!([{"phase":"run","frame":0}]) },"included":!skipped}}));
        let row = LogRecord::from_json_line(&input.to_string()).unwrap();
        assert_eq!(serde_json::from_str::<Value>(&row.to_json_line().unwrap()).unwrap(),input);
        let mut wrong = input.clone(); wrong["row"]["unresolved_at_maturity"] = if skipped { json!([]) } else { json!([sub()]) };
        assert!(LogRecord::from_json_line(&wrong.to_string()).is_err());
        let mut previous = input.clone(); previous["row"]["window"] = json!({"instance":2,"before":[],"after":[],"included":false});
        assert!(LogRecord::from_json_line(&previous.to_string()).is_ok());
        previous["row"]["window"]["included"] = true.into();
        assert!(LogRecord::from_json_line(&previous.to_string()).is_err());
    }
}

#[test]
fn buffer_local_invariants_and_policy_version_are_rejected_when_wrong() {
    let input = envelope(json!({"kind":"pre_activation_buffer","object":object(),"disposition":"applied",
        "reason":"activation_received","original_completed_us":100,"arrival_ordinal":2,
        "occupancy_before":1,"occupancy_after":0,"cumulative_overflow":0,"control_accounted":true}));
    for (field, value) in [("occupancy_after",json!(65)), ("original_completed_us",json!(500001)),
        ("arrival_ordinal",json!(11)), ("control_accounted",json!(false)), ("reason",json!("activation_timeout"))] {
        let mut wrong = input.clone(); wrong["row"][field] = value;
        assert!(LogRecord::from_json_line(&wrong.to_string()).is_err(), "accepted invalid {field}");
    }
    let mut old = input.clone(); old["schema"] = "e2e-log-1".into();
    assert!(LogRecord::from_json_line(&old.to_string()).is_err());
    let mut zero = input; zero["row"]["object"]["subscription"]["incarnation"] = 0.into();
    assert!(LogRecord::from_json_line(&zero.to_string()).is_err());
}

#[test]
fn catalogue_rejects_inconsistent_sets_and_action_bytes() {
    let original: Value = serde_json::from_str(catalogue_fixture::SYNTHETIC_CATALOGUE).unwrap();
    for mutation in 0..9 {
        let mut v = original.clone();
        match mutation {
            0 => v["actions"]["subscribed_sets"][0]["per_frame_payload_bytes"][0] = json!(0),
            1 => v["actions"]["subscribed_sets"][0]["subscribed_labels"] = json!([0,1,2,3,4,7]),
            2 => v["actions"]["actions"][1]["sets"] = json!(vec!["v8_n4_start0";16]),
            3 => v["actions"]["actions"][1]["object_count"] = json!(999),
            4 => v["actions"]["actions"][0]["per_frame_payload_bytes"][0] = json!(0),
            5 => v["actions"]["actions"][1]["per_frame_uniform_mean_payload_bytes"][0] = json!(0.),
            6 => v["actions"]["subscribed_sets"][0]["mean_payload_bytes"] = json!(1.),
            7 => v["actions"]["actions"][1]["sets"] = v["actions"]["actions"][2]["sets"].clone(),
            _ => v["actions"]["subscribed_sets"][0]["id"] = json!("v7_n4_start9"),
        }
        assert!(Catalogue::decode(&serde_json::to_vec(&v).unwrap()).is_err(), "accepted catalogue mutation {mutation}");
    }
}
