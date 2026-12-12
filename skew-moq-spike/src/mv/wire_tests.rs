//! A local publisher peer drives the actual viewer SUBSCRIBE and stream decoder.
//! Each case uses its own two loopback ports and an exclusive log directory.
use super::{plan::Plan, view, Viewer};
use crate::now_us;
use clap::Parser;
use moq_native_ietf::{quic, tls};
use moq_transport::{
    coding::Encode,
    data::{StreamHeaderType, SubgroupHeader, SubgroupObject},
    serve::{ServeError, Track},
    session::Session,
};
use serde_json::{json, Value};
use std::{fs, path::Path, time::Duration};
use tokio::time::{sleep, timeout};

async fn exercise(case: &str, port: u16) -> (bool, Vec<Value>) {
    let port = if std::env::var("MV_INT_PORTS").as_deref() == Ok("46950") {
        46950 + (port - 46710)
    } else { port };
    timeout(Duration::from_secs(5), peer(case, port)).await.unwrap()
}

async fn peer(case: &str, port: u16) -> (bool, Vec<Value>) {
    let dir = std::env::temp_dir().join(format!("mv-{case}-{}-{}", std::process::id(), now_us()));
    fs::create_dir(&dir).unwrap();
    let plan_file = dir.join("plan.json");
    let config = json!({
        "run_id":case,"frames":1,"fps":30,"tick_hz":90,"seed":17,"drain_us":400000,
        "bytes":{"tick":210,"pc0":65,"pc1":127,"pc2":256},
    });
    fs::write(&plan_file, config.to_string()).unwrap();
    let plan: Plan = serde_json::from_value(config).unwrap();
    let fixtures = Path::new(env!("CARGO_MANIFEST_DIR")).join("../moq-relay-ietf/tests/fixtures");
    let tls = tls::Args {
        root: vec![fixtures.join("localhost-test-only.crt")],
        cert: vec![fixtures.join("localhost-test-only.crt")],
        key: vec![fixtures.join("localhost-test-only.key")],
        disable_verify: true,
        ..Default::default()
    }.load().unwrap();
    let addr = format!("127.0.0.1:{port}");
    let mut server = quic::Endpoint::new(quic::Config::new(addr.parse().unwrap(), None, tls).unwrap())
        .unwrap().server.unwrap();
    let t0 = now_us() + 120_000;
    let rows = plan.write_ledger(t0, fs::File::create_new(dir.join("ledger.jsonl")).unwrap()).unwrap();
    let args = [
        "mv_sub", "--relay-url", &format!("https://{addr}"), "--bind", &format!("127.0.0.1:{}",port+1),
        "--namespace", "skew-mv-unit", "--run-id", case, "--run-dir", dir.to_str().unwrap(),
        "--plan", plan_file.to_str().unwrap(), "--t0-us", &t0.to_string(), "--viewer", "1",
        "--incarnation", "2", "--setting-ms", "150", "--hold-ms", if matches!(case, "leave" | "refusal_pending") { "300" } else { "0" }, "--join-rel-us", "0",
    ].into_iter().map(str::to_owned).collect::<Vec<_>>();
    let mut argv = args;
    if case == "leave" { argv.extend(["--leave-rel-us".to_owned(), "160000".to_owned()]); }
    let args = Viewer::try_parse_from(argv).unwrap();
    let viewer = tokio::spawn(view(args));
    let (raw, _, transport) = server.accept().await.unwrap();
    let (session, publisher, _) = Session::accept(raw.clone(), None, transport).await.unwrap();
    let mut publisher = publisher.unwrap();
    let network = tokio::spawn(session.run());
    let mut handles = Vec::new();
    let mut held = Vec::new();
    for n in 0..4 {
        let mut sub = publisher.subscribed().await.unwrap();
        let name = sub.info.track_name.clone();
        assert_eq!(name.as_ref(), super::plan::TRACKS[n].name().as_bytes());
        if n == 3 && matches!(case, "refusal" | "refusal_pending" | "lag") {
            sleep(Duration::from_millis(175)).await;
            if case.starts_with("refusal") {
                sub.close(ServeError::NotFound).unwrap();
                break;
            }
        }
        let (_writer, reader) = Track::new(sub.info.track_namespace.clone(), name).produce();
        sub.accept(&reader).await.unwrap();
        let alias = sub.info.id;
        handles.push(sub);
        if n != 0 { continue; }
        let row = &rows[0];
        let mut data = row.header(row.ref_us).to_vec();
        data.extend(row.payload(plan.seed));
        if case == "generation" { data[27] ^= 0x80; }
        if case == "body" { data[32] ^= 1; }
        let header = SubgroupHeader {
            header_type: StreamHeaderType::SubgroupId, track_alias: alias,
            group_id: 0, subgroup_id: Some(0), publisher_priority: 0,
        };
        let mut wire = Vec::new();
        header.encode(&mut wire).unwrap();
        if case != "precut" {
            for _ in 0..if case == "second" { 2 } else { 1 } {
                SubgroupObject {
                    object_id_delta: if case == "nonzero" { 7 } else { 0 },
                    payload_length: data.len(), status: None,
                }.encode(&mut wire).unwrap();
                wire.extend_from_slice(&data);
            }
        }
        match case {
            "tail" => wire.push(0), // Next object delta, but no length.
            "no_alias" => wire.truncate(1),
            "no_group" => wire.truncate(2), // one-byte type and first-track alias
            "bodycut" => wire.truncate(wire.len() - data.len() + 96),
            _ => {}
        }
        for _ in 0..if case == "repeat" { 2 } else { 1 } {
            let mut stream = raw.open_uni().await.unwrap();
            let mut left = wire.as_slice();
            while !left.is_empty() {
                stream.write_buf(&mut left).await.unwrap();
            }
            if matches!(case, "precut" | "bodycut" | "postcut") {
                sleep(Duration::from_millis(25)).await;
                stream.reset(2);
            } else if case == "refusal_pending" {
                held.push(stream);
            } else {
                stream.finish().unwrap();
            }
        }
    }
    let result = viewer.await.unwrap();
    network.abort();
    let _ = network.await;
    let log = fs::read_to_string(dir.join("viewer_1_inc2.jsonl")).unwrap();
    println!("{case} result={result:?} dir={}\n{log}", dir.display());
    (result.is_ok(), log.lines().map(|line| serde_json::from_str(line).unwrap()).collect())
}

fn count(rows: &[Value], rec: &str) -> usize {
    rows.iter().filter(|r| r["rec"] == rec).count()
}

#[tokio::test]
async fn nonzero_wire_id_never_becomes_object_zero() {
    let (ok, rows) = exercise("nonzero", 46710).await;
    assert_eq!(count(&rows, "mv_rx"), 0);
    assert_eq!(count(&rows, "mv_marker"), 0);
    assert_eq!(count(&rows, "mv_rx_error"), 1);
    assert!(rows.iter().any(|r| r["rec"]=="mv_rx_error" && r["object"]==7));
    assert!(!ok);
}

#[tokio::test]
async fn repeated_group_counted_before_suppression() {
    let (ok, rows) = exercise("repeat", 46712).await;
    assert_eq!(count(&rows, "mv_rx_error"), 1);
    assert_eq!(count(&rows, "mv_rx"), 1);
    assert_eq!(count(&rows, "mv_marker"), 1);
    assert_eq!(rows.last().unwrap()["dups"], 1);
    assert!(!ok);
}

#[tokio::test]
async fn truncated_second_header_cannot_confirm_the_payload() {
    let (ok, rows) = exercise("tail", 46742).await;
    assert!(!ok);
    assert_eq!(count(&rows, "mv_rx_interrupt"), 1);
    assert_eq!(count(&rows, "mv_rx"), 1);
    assert_eq!(count(&rows, "mv_marker"), 1);
    let rx = rows.iter().find(|r| r["rec"]=="mv_rx").unwrap();
    assert_eq!(rx["terminal"], "unconfirmed");
    assert!(rx["final_us"].is_null());
}

#[tokio::test]
async fn second_object_is_an_identity_error() {
    let (ok, rows) = exercise("second", 46714).await;
    assert_eq!(count(&rows, "mv_rx"), 1);
    assert_eq!(count(&rows, "mv_marker"), 1);
    assert!(rows.iter().any(|r| r["rec"]=="mv_rx_error" && r["object"]==1));
    assert!(!ok);
}

#[tokio::test]
async fn corrupt_generation_valid_hash_is_invalid() {
    let (ok, rows) = exercise("generation", 46716).await;
    let rx = rows.iter().find(|r| r["rec"]=="mv_rx").unwrap();
    assert_eq!(rx["hash_ok"], true);
    assert_eq!(rx["hdr_ok"], false);
    assert_eq!(count(&rows, "mv_marker"), 0);
    assert_eq!(rows.last().unwrap()["invalid"], 1);
    assert!(!ok);
}

#[tokio::test]
async fn corrupt_tick_has_no_marker() {
    let (ok, rows) = exercise("body", 46718).await;
    assert_eq!(count(&rows, "mv_marker"), 0);
    assert!(rows.iter().any(|r| r["rec"]=="mv_rx" && r["hdr_ok"]==true && r["hash_ok"]==false));
    assert_eq!(rows.last().unwrap()["invalid"], 1);
    assert!(!ok);
}

#[tokio::test]
async fn marker_armed_before_slow_fourth_track() {
    let (ok, rows) = exercise("lag", 46720).await;
    let ack = rows.iter().find(|r| r["rec"]=="mv_sub_ok" && r["track"]=="pc2").unwrap();
    let marker = rows.iter().find(|r| r["rec"]=="mv_marker").unwrap();
    let wake = marker["wake_us"].as_u64().unwrap();
    assert!(wake < ack["t_us"].as_u64().unwrap());
    let armed = marker["armed_us"].as_u64().unwrap();
    assert!(marker["arrival_us"].as_u64().unwrap() <= armed && armed <= wake);
    assert!(ok);
}

#[tokio::test]
async fn owned_marker_drains_after_exclusive_leave() {
    let (ok, rows) = exercise("leave", 46726).await;
    let marker = rows.iter().find(|r| r["rec"]=="mv_marker").unwrap();
    let end = rows.last().unwrap();
    let horizon = end["read_horizon_us"].as_u64().unwrap();
    assert!(marker["arrival_us"].as_u64().unwrap() < horizon);
    assert!(marker["armed_us"].as_u64().unwrap() < horizon);
    assert!(horizon < marker["target_us"].as_u64().unwrap());
    assert!(marker["target_us"].as_u64().unwrap() <= marker["wake_us"].as_u64().unwrap());
    assert!(marker["wake_us"].as_u64().unwrap() <= end["t_us"].as_u64().unwrap());
    assert_eq!(count(&rows, "mv_marker"), 1);
    assert!(ok);
}

#[tokio::test]
async fn cut_before_object_keeps_group_identity() {
    let (ok, rows) = exercise("precut", 46722).await;
    assert_eq!(count(&rows, "mv_rx_interrupt"), 1);
    assert_eq!(count(&rows, "mv_rx_partial"), 0);
    assert!(rows.iter().any(|r| r["rec"]=="mv_rx_interrupt" && r["group"]==0 && r["track"]=="tick"));
    assert!(!ok);
}

#[tokio::test]
async fn fin_before_group_keeps_known_track() {
    let (ok, rows) = exercise("no_group", 46728).await;
    assert_eq!(count(&rows, "mv_rx_interrupt"), 1);
    assert!(rows.iter().any(|r| r["rec"]=="mv_rx_interrupt" && r["group"].is_null() && r["track"]=="tick"));
    assert!(!ok);
}

#[tokio::test]
async fn fin_before_alias_never_guesses_track() {
    let (ok, rows) = exercise("no_alias", 46730).await;
    assert_eq!(count(&rows, "mv_rx_interrupt"), 1);
    assert!(rows.iter().any(|r| r["rec"]=="mv_rx_interrupt" && r["group"].is_null() && r["track"].is_null()));
    assert!(!ok);
}

#[tokio::test]
async fn reset_during_body_is_only_partial() {
    let (ok, rows) = exercise("bodycut", 46732).await;
    assert_eq!(count(&rows, "mv_rx_interrupt"), 0);
    assert!(rows.iter().any(|r| r["rec"]=="mv_rx_partial" && r["bytes"]==96));
    assert_eq!(count(&rows, "mv_marker"), 0);
    assert!(!ok);
}

#[tokio::test]
async fn reset_after_payload_is_a_flagged_full_receipt() {
    let (ok, rows) = exercise("postcut", 46734).await;
    assert_eq!(count(&rows, "mv_rx_interrupt"), 0);
    assert_eq!(count(&rows, "mv_rx_partial"), 0);
    let rx = rows.iter().find(|r| r["rec"]=="mv_rx").unwrap();
    assert_eq!(rx["terminal"], "reset");
    assert_eq!(rx["last_byte_us"], rx["completed_us"]);
    assert_eq!(count(&rows, "mv_marker"), 1);
    assert!(ok);
}

#[tokio::test]
async fn fourth_subscribe_refused_preserves_receipt_and_marker() {
    let (ok, rows) = exercise("refusal", 46724).await;
    assert!(!ok);
    assert_eq!(count(&rows, "mv_sub_ok"), 3);
    assert_eq!(count(&rows, "mv_rx"), 1);
    assert_eq!(count(&rows, "mv_marker"), 1);
    assert_eq!(count(&rows, "mv_viewer_done"), 1);
    let footer = rows.last().unwrap();
    assert_eq!(footer["status"], "error");
    assert_eq!(footer["rx"], 1);
    assert!(footer["reason"].as_str().unwrap().contains("pc2"));
}

#[tokio::test]
async fn bad_ledger_still_closes_new_viewer_log() {
    let dir = std::env::temp_dir().join(format!("mv-bad-ledger-{}-{}", std::process::id(), now_us()));
    fs::create_dir(&dir).unwrap();
    let plan_file = dir.join("plan.json");
    fs::write(&plan_file, json!({
        "run_id":"bad","frames":1,"fps":30,"tick_hz":90,"seed":17,"drain_us":400000,
        "bytes":{"tick":210,"pc0":65,"pc1":127,"pc2":256},
    }).to_string()).unwrap();
    fs::write(dir.join("ledger.jsonl"), "").unwrap();
    let args = Viewer::try_parse_from([
        "mv_sub", "--relay-url", "https://127.0.0.1:46986", "--bind", "127.0.0.1:46987",
        "--namespace", "skew-mv-unit", "--run-id", "bad", "--run-dir", dir.to_str().unwrap(),
        "--plan", plan_file.to_str().unwrap(), "--t0-us", &now_us().to_string(), "--viewer", "0",
        "--incarnation", "1", "--setting-ms", "125", "--hold-ms", "0",
    ]).unwrap();
    assert!(view(args).await.is_err());
    let log = fs::read_to_string(dir.join("viewer_0.jsonl")).unwrap();
    let footer: Value = serde_json::from_str(&log).unwrap();
    assert_eq!(footer["rec"], "mv_viewer_done");
    assert_eq!(footer["ledger_sha256"], super::plan::hash(b""));
    assert_eq!(footer["status"], "error");
    assert!(footer["reason"].as_str().unwrap().contains("ledger"));
}

#[tokio::test]
async fn failure_drains_marker_even_with_terminal_pending() {
    let (ok, rows) = exercise("refusal_pending", 46738).await;
    assert!(!ok);
    let rx = rows.iter().find(|r| r["rec"]=="mv_rx").unwrap();
    let marker = rows.iter().find(|r| r["rec"]=="mv_marker").unwrap();
    assert_eq!(rx["terminal"], "unconfirmed");
    assert!(rx["final_us"].is_null());
    assert_eq!(marker["arrival_us"], rx["completed_us"]);
    assert!(marker["target_us"].as_u64().unwrap() <= marker["wake_us"].as_u64().unwrap());
    assert_eq!(rows.last().unwrap()["status"], "error");
    assert_eq!(rows.last().unwrap()["rx"], 1);
}
