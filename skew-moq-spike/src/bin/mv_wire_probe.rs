//! R1 two-revision probe: a capture peer standing in for the relay. It
//! accepts one flag-off `mv_pub`, acknowledges its namespace, subscribes to
//! the four tracks exactly as the default relay does (parameter-free), and
//! records the publisher's encoded messages (mlog of parsed CLIENT_SETUP,
//! PUBLISH_NAMESPACE, SUBSCRIBE_OK, subgroup and object headers) and every
//! object's bytes. Only the 32-byte header's t0-dependent generation field
//! is normalised (minus t0); nothing else is.
//! localhost, unshaped — wiring check, not a result.
use clap::Parser;
use moq_native_ietf::{quic, tls};
use moq_transport::{serve::{Track, TrackReaderMode}, session::Session};
use serde_json::json;
use sha2::{Digest, Sha256};
use std::{path::PathBuf, time::Duration};

#[derive(Parser)]
struct Args {
    #[arg(long)]
    port: u16,
    #[arg(long)]
    mlog: PathBuf,
    #[arg(long)]
    out: PathBuf,
    #[arg(long)]
    t0_us: u64,
    #[arg(long)]
    objects: usize,
    #[arg(long)]
    fixture: PathBuf,
}

#[tokio::main(worker_threads = 2)]
async fn main() {
    let a = Args::parse();
    let tls = tls::Args {
        root: vec![a.fixture.with_extension("crt")], cert: vec![a.fixture.with_extension("crt")],
        key: vec![a.fixture.with_extension("key")], disable_verify: true, ..Default::default()
    }.load().unwrap();
    let cfg = quic::Config::new(format!("127.0.0.1:{}", a.port).parse().unwrap(), None, tls).unwrap();
    let mut server = quic::Endpoint::new(cfg).unwrap().server.unwrap();
    println!("listening");
    let (raw, _, transport) = server.accept().await.unwrap();
    let (session, _, subscriber) = Session::accept(raw, Some(a.mlog.clone()), transport).await.unwrap();
    let mut subscriber = subscriber.unwrap();
    let network = tokio::spawn(session.run());
    let mut announced = subscriber.published_namespace().await.unwrap();
    let namespace = announced.info.namespace.clone();
    announced.ok().unwrap();
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    let mut handles = Vec::new();
    for name in ["tick", "pc0", "pc1", "pc2"] {
        let (writer, reader) = Track::new(namespace.clone(), name).produce();
        handles.push(subscriber.subscribe_open(writer).await.unwrap());
        let tx = tx.clone();
        tokio::spawn(async move {
            let TrackReaderMode::Subgroups(mut groups) = reader.mode().await.unwrap() else { panic!("mode") };
            while let Ok(Some(mut group)) = groups.next().await {
                let tx = tx.clone();
                tokio::spawn(async move {
                    while let Ok(Some(mut object)) = group.next().await {
                        let id = object.object_id;
                        let size = object.size;
                        let bytes = object.read_all().await.unwrap_or_default().to_vec();
                        let _ = tx.send((name, group.group_id, group.subgroup_id, group.priority, id, size, bytes));
                    }
                });
            }
        });
    }
    let mut objects = Vec::new();
    let deadline = tokio::time::sleep(Duration::from_secs(20));
    tokio::pin!(deadline);
    while objects.len() < a.objects {
        tokio::select! {
            _ = &mut deadline => break,
            Some((name, group, subgroup, priority, id, size, mut bytes)) = rx.recv() => {
                let raw_gen = (bytes.len() >= 32).then(|| u64::from_le_bytes(bytes[20..28].try_into().unwrap()));
                if let Some(gen) = raw_gen {
                    bytes[20..28].copy_from_slice(&gen.wrapping_sub(a.t0_us).to_le_bytes());
                }
                objects.push(json!({"track":name, "group":group, "subgroup":subgroup, "priority":priority,
                    "object":id, "size":size, "header_normalised":hex(&bytes[..bytes.len().min(32)]),
                    "body_sha256":format!("{:x}", Sha256::digest(bytes.get(32..).unwrap_or_default()))}));
            }
        }
    }
    objects.sort_by_key(|o| (o["track"].as_str().unwrap().to_owned(), o["group"].as_u64().unwrap()));
    let out = json!({"label":"localhost, unshaped — wiring check, not a result", "namespace":namespace.to_utf8_path(),
        "announce_params":format!("{:?}", announced.info), "objects_expected":a.objects, "objects":objects});
    // Keep the session until the publisher itself closes it (bounded).
    let closed = tokio::time::timeout(Duration::from_secs(10), network).await;
    let mut out = out;
    out["publisher_closed_session"] = json!(closed.is_ok());
    std::fs::write(&a.out, serde_json::to_vec_pretty(&out).unwrap()).unwrap();
    drop(handles);
    drop(announced);
}

fn hex(b: &[u8]) -> String {
    b.iter().map(|x| format!("{x:02x}")).collect()
}
