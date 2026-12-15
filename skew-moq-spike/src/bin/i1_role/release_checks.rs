// RECORD 6 and RECORD 9 D3. Refusal at either side of application
// leaves no acknowledgement, including when the request changes in flight.
#[test]
fn extension_superseded_during_apply() {
    let lo = T0-1_500_000;
    let hi = T0-1_150_000;
    for (request, completed, ok) in [(lo-1,lo,false), (lo,lo,true), (lo,hi,true),
        (hi,hi,true), (hi+1,hi+1,false), (hi,hi+1,false), (hi,hi-1,false)] {
        let d = dir();
        let mut p = participant(&d,"v0");
        p.native = Some(Native{budget:SETUP,media:MEDIA});
        put(&d,"v0.extend",&encode(&extend_body()).unwrap());
        set(request);
        let mut applied = vec![];
        let result = p.extension(|bytes| { applied.push(bytes); set(completed); Ok(()) });
        assert_eq!(!applied.is_empty(), (lo..=hi).contains(&request));
        assert_eq!(matches!(result,Ok(true)),ok);
        assert_eq!(d.join("v0.extended").exists(),ok);
        if ok {
            let ack = load(&d.join("v0.extended"));
            assert_eq!(ack, json!({"role":"v0","run":RUN,"at":completed,"to_B":MEDIA,"ledger":LEDGER}));
            assert_eq!(p.extended, Some((sha256(&encode(&extend_body()).unwrap()),sha256(&encode(&ack).unwrap()))));
        }
    }
    for what in ["withheld","release.staged","release.json","v0.extend","apply error","inhibit"] {
        let d = dir();
        let mut p = participant(&d,"v0");
        p.native = Some(Native{budget:SETUP,media:MEDIA});
        put(&d,"v0.extend",&encode(&extend_body()).unwrap());
        set(lo);
        if what == "inhibit" { p.decision.inhibit("guard",clock).unwrap(); }
        let mut applied = false;
        let r = p.extension(|_| {
            applied = true;
            if what == "apply error" { bail!("reservation refused"); }
            std::fs::write(d.join(what), b"{}\n")?;
            Ok(())
        });
        assert_eq!(applied,what != "inhibit");
        assert!(r.is_err());
        assert!(p.extended.is_none() && !d.join("v0.extended").exists());
    }
}

#[test]
fn setup_stop_identity() {
    let d = dir();
    let mut p = participant(&d,"v0");
    set(T0-2_000_000);
    assert_eq!(p.setup_stop().unwrap(), None);
    set(T0-1_999_999);
    assert_eq!(p.setup_stop().unwrap(), Some("setup"));
    set(T0-3_000_000);
    File::create_new(d.join("safety-stop.json")).unwrap();
    assert!(p.setup_stop().is_err());
    std::fs::remove_file(d.join("safety-stop.json")).unwrap();
    p.decision.inhibit("guard",clock).unwrap();
    assert!(p.setup_stop().is_err());
    assert!(p.ready(&BTreeMap::from([("clock".into(),1)]), &[GRANT]).is_err());
    assert!(!d.join("v0.ready").exists());
    let d = dir();
    let p = participant(&d, "v0");
    withhold(&d,clock());
    assert_eq!(p.setup_stop().unwrap(),Some("withheld"));
    let path = d.join("withheld");
    let mut doc = load(&path);
    File::create_new(d.join("release.json")).unwrap();
    assert!(p.setup_stop().is_err());
    std::fs::remove_file(d.join("release.json")).unwrap();
    std::fs::remove_file(&path).unwrap();
    doc["run"] = json!("00000000000000a3");
    std::fs::write(&path,encode(&doc).unwrap()).unwrap();
    assert!(p.setup_stop().is_err());
    doc["run"] = json!(RUN);
    doc["at"] = json!("wrong");
    std::fs::write(&path,encode(&doc).unwrap()).unwrap();
    assert!(p.setup_stop().is_err());
}

#[test]
fn start_identity_and_health() {
    for changed in ["none","replacement","inode","v0.extend","v0.extended","inhibited","grants","observation"] {
        let d = dir();
        let mut p = participant(&d,"v0");
        let g = BTreeMap::from([("clock".into(),1)]);
        set(T0-3_000_000);
        p.ready(&g,&[GRANT]).unwrap();
        participant(&d,"relay").ready(&g,&[GRANT]).unwrap();
        set(T0-1_000_000);
        publish(&d,clock(),false);
        let Poll::Released(grant) = p.poll().unwrap() else { panic!("missing grant") };
        set(T0);
        if changed == "replacement" || changed == "inode" {
            let mut v = load(&d.join("release.json"));
            if changed == "replacement" {
                v.as_object_mut().unwrap().remove("id");
                v["quota"] = json!({"other":true});
                v["id"] = json!(sha256(&encode(&v).unwrap()));
                assert!(p.verify_release(&encode(&v).unwrap()).is_ok());
                assert_ne!(v["id"], grant.release());
                std::fs::remove_file(d.join("release.staged")).unwrap();
                std::fs::remove_file(d.join("release.json")).unwrap();
                put(&d,"release.staged",&encode(&v).unwrap());
                std::fs::hard_link(d.join("release.staged"),d.join("release.json")).unwrap();
            } else {
                std::fs::remove_file(d.join("release.json")).unwrap();
                put(&d,"release.json",&encode(&v).unwrap());
            }
        } else if changed.starts_with("v0.") {
            File::create_new(d.join(changed)).unwrap();
        } else if changed == "inhibited" {
            p.decision.inhibit("guard",clock).unwrap();
        } else if changed == "observation" {
            std::fs::remove_file(d.join("v0.observed")).unwrap();
        }
        let r = p.start(&grant,||Ok((g,if changed=="grants" {vec![]} else {vec![GRANT]})));
        assert_eq!(matches!(r, Ok(Start::Go)),changed=="none");
    }
}

#[test]
fn terminal_exclusivity() {
    for (count,stamp,valid) in [(0,None,true),(0,Some(T0),false),(1,None,false),
        (1,Some(T0-1),false),(1,Some(T0),true),(1,Some(T0+2),true),(1,Some(T0+3),false)] {
        let d = dir();
        let mut p = participant(&d,"v0");
        let g = Grant { release:"01".repeat(32),t0:T0 };
        set(T0+2);
        assert!(p.end(&g,count,stamp).is_err());
        p.observed = Some(g.release.clone());
        assert_eq!(p.end(&g,count,stamp).is_ok(),valid);
        assert_eq!(d.join("v0.end").exists(),valid);
        if valid {
            let mut doc = json!({"released":true,"role":"v0","run":RUN,"at":clock(),"generated":count});
            if let Some(t) = stamp { doc["through_us"] = t.into(); }
            assert_eq!(load(&d.join("v0.end")),doc);
            assert!(p.end(&g,count,stamp).is_err());
        }
    }
    for marker in ["v0.end","release.json","v0.observed"] {
        let d = dir();
        let p = participant(&d,"v0");
        File::create_new(d.join(marker)).unwrap();
        assert!(p.close_generator("withheld").is_err());
        assert!(!d.join("v0.closed").exists());
    }
    let d = dir();
    let mut p = participant(&d,"v0");
    assert!(p.close_generator("foreign").is_err());
    p.close_generator("setup").unwrap();
    let g = Grant {release:"02".repeat(32), t0:T0};
    p.observed = Some(g.release.clone());
    assert!(p.end(&g,0,None).is_err());
    assert!(!d.join("v0.end").exists());
}

#[test]
fn descriptor_identity_and_collisions() {
    use std::os::{fd::AsRawFd,unix::net::UnixDatagram};
    let (fd,_peer) = UnixDatagram::pair().unwrap();
    let mut args = base();
    args[2] = "relay".into();
    args[4] = "lifecycle-B.v1".into();
    args[6] = "301".into();
    args[9] = "302".into();
    args.push(fd.as_raw_fd().to_string());
    let parse = |v:&[String]| Descriptor::parse(v,T0-LEAD,&["relay"]);
    assert_eq!(parse(&args).unwrap().barrier_fd,Some(fd.as_raw_fd()));
    for pos in [6,9] {
        let mut bad = args.clone();
        bad[pos] = args[12].clone();
        assert!(parse(&bad).is_err());
    }
    let mut extra = args.clone();
    extra.push("300".into());
    assert!(parse(&extra).is_err());
    args[12] = format!("0{}",fd.as_raw_fd());
    assert!(parse(&args).is_err());
}

#[test]
fn publication_bytes_and_order() {
    use std::os::unix::fs::{MetadataExt, PermissionsExt};
    let d = dir();
    let path = d.join("v0.ready");
    let staged = d.join(".v0.ready.tmp");
    let exact = json!("a".repeat(65533));
    let raw = encode(&exact).unwrap();
    assert_eq!(raw.len(),65536);
    assert!(atomic(&d,"v0.ready",&json!("a".repeat(65534))).is_err());
    assert!(!path.exists() && !staged.exists());
    let sha = atomic(&d,"v0.ready",&exact).unwrap();
    assert_eq!(sha,sha256(&raw));
    assert_eq!(std::fs::read(&path).unwrap(),raw);
    assert_eq!(path.metadata().unwrap().permissions().mode() & 0o777,0o400);
    assert_eq!(path.metadata().unwrap().nlink(),1);
    assert!(!staged.exists());
    assert!(atomic(&d,"v0.ready",&json!({})).is_err());
    assert_eq!(std::fs::read(&path).unwrap(),raw);
    assert!(!staged.exists());
    let blocked = d.join(".v0.observed.tmp");
    File::create_new(&blocked).unwrap();
    assert!(atomic(&d,"v0.observed",&json!({})).is_err());
    assert!(!d.join("v0.observed").exists());
}

#[test]
fn extension_before_application() {
    thread_local! { static MARK: Cell<Option<PathBuf>> = const { Cell::new(None) }; }
    fn stamp() -> u64 {
        if let Some(path) = MARK.take() { File::create_new(path).unwrap(); }
        T0-1_200_000
    }
    for name in ["release.staged","release.json","withheld"] {
        for phase in ["existing","during"] {
            let d = dir();
            let mut p = participant(&d,"v0");
            p.native = Some(Native{budget:SETUP,media:MEDIA});
            p.clock = stamp;
            if phase == "existing" {
                File::create_new(d.join(name)).unwrap();
                put(&d,"v0.extend",b"{}\n");
            } else {
                put(&d,"v0.extend",&encode(&extend_body()).unwrap());
                MARK.set(Some(d.join(name)));
            }
            let mut applied = false;
            let result = p.extension(|_| { applied=true; Ok(()) });
            assert!(matches!(result,Ok(false)));
            assert!(!applied && !d.join("v0.extended").exists());
        }
    }
}

#[test]
fn published_decision_required() {
    for which in ["absent","too early","too late","equal"] {
        let d = dir();
        let mut p = participant(&d,"v0");
        let g = BTreeMap::from([("clock".into(),1)]);
        set(T0-3_000_000);
        p.ready(&g,&[GRANT]).unwrap();
        participant(&d,"relay").ready(&g,&[GRANT]).unwrap();
        set(T0-1_000_000);
        let id = publish(&d,clock(),false);
        let path = d.join("decision.lock");
        if which=="absent" { std::fs::write(&path,b"").unwrap(); }
        if which.starts_with("too") {
            let mut doc = load(&path);
            doc["at"] = if which=="too early" { clock()-1 } else { clock()+1 }.into();
            std::fs::write(&path,encode(&doc).unwrap()).unwrap();
        }
        let r = p.poll();
        assert_eq!(matches!(r,Ok(Poll::Released(_))),which=="equal");
        assert_eq!(d.join("v0.observed").exists(),which=="equal");
        if which=="equal" {
            assert_eq!(load(&d.join("v0.observed")),json!({"at":clock(),"release":id}));
            assert_eq!(p.observed,Some(id));
            assert_eq!(p.observed_sha,Some(sha256(&std::fs::read(d.join("v0.observed")).unwrap())));
        }
    }
}

#[test]
fn publication_window_only() {
    for delta in [1_500_001,1_500_000,1_000_000,999_999] {
        let d=dir();
        let mut actor=participant(&d,"v0");
        set(T0-3_000_000);
        let g=BTreeMap::from([("clock".into(),1)]);
        actor.ready(&g,&[GRANT]).unwrap();
        participant(&d,"relay").ready(&g,&[GRANT]).unwrap();
        publish(&d,T0-delta,false);
        let raw=std::fs::read(d.join("release.json")).unwrap();
        assert_eq!(actor.verify_release(&raw).is_ok(),(1_000_000..=1_500_000).contains(&delta));
    }
    let d=dir();
    let mut actor=participant(&d,"v0");
    actor.observed=Some("a".repeat(64));
    assert!(actor.close_generator("setup").is_err());
    assert!(!d.join("v0.closed").exists());
}

#[test]
fn bind_decision_before_use() {
    let root = dir();
    let d = Descriptor::parse(&base(), T0 - LEAD, &["relay", "v0"]).unwrap();
    let open = || Participant::new(&d, vec!["relay".into(), "v0".into()], &root, clock);
    assert!(open().is_ok());
    std::fs::remove_file(root.join("decision.lock")).unwrap();
    assert!(open().is_err());
}
