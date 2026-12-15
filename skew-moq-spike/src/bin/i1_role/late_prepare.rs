// The detached and journal-bound preparations normally see the same
// projection. Fail the second validation once for the specified attempt.
thread_local! {
    static FAIL_LATE:std::cell::RefCell<Option<PathBuf>>=const{std::cell::RefCell::new(None)};
}
pub(super) fn late_prepare(dir:&Path,config:&mut Value) {
    FAIL_LATE.with_borrow_mut(|target|{
        if target.as_deref()==Some(dir) {
            target.take();
            config["schema"]=Value::Null;
        }
    });
}

#[test]
fn late_prepare_seals_and_joins() {
    let failed=fresh();
    let bind=|dir:&Path|{
        reserve(dir);
        Wired::bind(&desc("relay","pressure.v1"),config(json!({"127.0.0.1:47802":"v0"})),dir)
    };
    // A disarmed run and an unrelated directory both retain the clean path.
    for armed in [false,true]{
        if armed{FAIL_LATE.set(Some(failed.clone()));}
        let dir=fresh();
        let mut w=bind(&dir).unwrap();
        assert!(w.finish(false).is_ok());
        assert_eq!(load(&dir.join("relay/seal"))[0]["status"],"closed");
        assert_eq!(FAIL_LATE.with_borrow(|v|v.is_some()),armed);
    }
    assert!(bind(&failed).is_err());
    assert!(FAIL_LATE.with_borrow(Option::is_none));
    let path=failed.join("relay/seal");
    assert!(failed.join("relay.completion").is_file());
    assert_eq!(load(&path)[0]["status"],"failed");
    assert_eq!(load(&failed.join("relay.completion"))["seal_sha256"],sha256(&fs::read(path).unwrap()));
    assert!(!failed.join("relay.ready").exists());
}
