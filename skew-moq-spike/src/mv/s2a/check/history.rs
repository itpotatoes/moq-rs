//! Verify the execution interval and the complete publisher history.
use super::*;
use anyhow::{ensure, Context, Result};

fn number(row: &Value, name: &str) -> Result<u64> {
    row[name].as_u64().with_context(|| format!("invalid {name}"))
}

fn records<'a>(side: &'a Lines, name: &str) -> Vec<&'a Value> {
    side.rows.iter().filter(|v| v["rec"] == name).collect()
}

fn one<'a>(side: &'a Lines, name: &str) -> Result<&'a Value> {
    let found = records(side, name);
    ensure!(found.len() == 1, "expected one {name}");
    Ok(found[0])
}

pub(super) fn callbacks(side:&Lines)->Result<BTreeMap<u64,Vec<Event>>> {
    let mut out=BTreeMap::<u64,Vec<Event>>::new();
    for row in records(side,"s2a_callback") {
        if row["forward"]==true {
            let n=number(row,"before_batch")?;
            out.entry(n).or_default().push(serde_json::from_value(row["event"].clone())?);
        }
    }
    Ok(out)
}

pub(super) fn verify(p: &Parsed, side: &Lines, v: &Verification, ev: &Evidence) -> Result<()> {
    let pre: Value = serde_json::from_slice(ev.prelaunch.context("prelaunch missing")?)?;
    let t0 = number(&pre, "t0_us")?;
    let horizon = v.horizon_us;
    let start = one(side, "s2a_start")?;
    let bound = one(side, "s2a_bound")?;
    let foot = one(side, "s2a_done")?;
    let shutdown = one(side, "s2a_shutdown")?;
    let shut = number(shutdown, "t_us")?;
    let closed = number(&foot["summary"]["drain"], "closed_us")?;
    let done = number(foot, "t_us")?;
    ensure!(pre["members"] == bound["members"] && pre["live"] == v.live.is_some()
        && number(&pre,"written_us")? <= number(start,"t_us")? && number(start,"t_us")? < t0
        && start["t0_us"] == t0 && bound["horizon_us"] == horizon && bound["caps"] == json!(v.caps)
        && pre["horizon_us"] == horizon && bound["plan_sha256"] == v.plan_sha256
        && shutdown["reason"] == "horizon" && records(side, "s2a_early_stop").is_empty()
        && t0.checked_add(horizon).is_some_and(|due|due<=shut) && shut<=closed && closed-shut<=v.caps.drain_us && closed<=done,
        "prelaunch time, horizon or shutdown mismatch");

    let transport = one(side,"s2a_transport")?;
    let applied = &transport["applied"];
    let requested = json!(v.transport);
    ensure!(transport["requested"] == requested && transport["applied_equals_requested"] == true
        && *applied == super::super::applied_fields(transport["applied_config_debug"].as_str().context("debug")?)
        && transport["priority_mapping"] == v.transport.priority_mapping
        && transport["quinn_priority"] == json!({"tick":255,"pc":254})
        && transport["live_controller"] == v.transport.congestion
        && number(transport,"connect_us")? < t0, "transport attestation");
    for field in ["send_window","receive_window","stream_receive_window","max_concurrent_uni_streams",
                  "max_concurrent_bidi_streams","segmentation_offload"] {
        let key = if field=="segmentation_offload" {"enable_segmentation_offload"} else {field};
        ensure!(applied[key] == requested[field].to_string(), "applied {field}");
    }
    tasks(side, v, t0, closed, done)?;

    // Replay every committed grant and returned credit. The footer maxima
    // refer to post-decision state, not the state at the start of a batch.
    let mut replay = audit::Journal::new(&p.header).map_err(anyhow::Error::msg)?;
    let wakes = records(side,"s2a_wake");
    let states = records(side,"s2a_state");
    ensure!(wakes.len()==p.batches.len() && states.len()==wakes.len(), "wake/state count");
    let mut rates = v.script.rates.iter().filter(|r|r.at_us<=horizon).peekable();
    let mut reports = v.script.reports.iter().filter(|r|r.at_us<=horizon).peekable();
    let mut shutdown_sent = false;
    let mut queue = BTreeSet::new();
    let mut history = 0u64;
    let mut pending = BTreeMap::new();
    let (mut high_queue,mut high_writers,mut high_bytes,mut settled) = (0,0,0,0usize);
    let mut previous_commit = t0;
    let mut inputs=callbacks(side)?;
    let mut exposures=records(side,"s2a_expose").into_iter();
    let mut previous=None;
    let mut table=crate::mv::rpath::broker::Table::new(v.crate_profile.initial.p0);
    let mut by_id=BTreeMap::new();
    for x in &p.header.plan.objects { by_id.insert(x.part.id,x); }
    for ((b,w),state) in p.batches.iter().zip(wakes).zip(states) {
        let n = b.transition.batch;
        let now = b.input.now_us;
        let abs = t0.checked_add(now).context("batch time overflow")?;
        ensure!(previous_commit<=abs, "commit after next batch");
        if v.live.is_some() {
            let o=&w["observations"][0];
            let cut=t0.checked_add(number(o,"cut_us")?).context("cut overflow")?;
            let assembled=number(o,"assembled")?;
            ensure!(previous_commit<=cut && cut<=abs && abs<=assembled
                && assembled<=number(state,"commit_execution_us")?, "noncausal queue cut");
        }
        previous_commit=number(state,"commit_execution_us")?;
        let target = [replay.state().next_wake(), rates.peek().map(|x|x.at_us),
                      reports.peek().map(|x|x.at_us), (!shutdown_sent).then_some(horizon)]
            .into_iter().flatten().min();
        let deadline = shutdown_sent.then(||(shut-t0).saturating_add(v.caps.drain_us));
        let timer = target.into_iter().chain(deadline).min();
        let requested = if b.input.trigger=="timer" { timer } else { None };
        let due = !shutdown_sent && now>=horizon;
        ensure!(w["batch"]==n && w["actual_us"]==now && w["batch_abs_us"]==abs && w["trigger"]==b.input.trigger
            && w["armed_target_us"]==json!(target) && w["requested_us"]==json!(requested)
            && w["lag_us"]==json!(requested.map(|x|now.saturating_sub(x)))
            && requested.is_none_or(|x|now>=x) && abs<=closed
            && w["shutdown"]==json!(due.then_some("horizon"))
            && b.input.events.iter().filter(|e|matches!(e,Event::Shutdown)).count()==usize::from(due)
            && (!due || (shutdown["batch"]==n && abs<=shut)), "wrong wake or shutdown at batch {n}");
        let mut authorized=inputs.remove(&n).unwrap_or_default();
        ensure!(w["cancels"]==json!([]), "B5 unauthorized cancellation");
        let missed:BTreeSet<_>=replay.state().wakes_until(now).map_err(anyhow::Error::msg)?
            .into_iter().filter(|&t|t<now).collect();
        let expired:BTreeSet<_>=by_id.values().filter(|x|x.release_us<now &&
            previous.is_none_or(|prev|x.release_us>prev)).map(|x|x.part.expiry.saturating_add(1))
            .filter(|&t|t<now).collect();
        ensure!(w["missed_boundaries"]==json!(missed) && w["missed_release_expiries"]==json!(expired),
            "B7 false missed boundaries at {n}");
        previous=Some(now);
        shutdown_sent |= due;
        if v.live.is_none() {
            let mut expected = Vec::new();
            while let Some(x) = rates.next_if(|x|x.at_us<=now) {
                authorized.push(Event::Rates(x.rates));
                expected.push(json!({"kind":"rates","at_us":x.at_us,"late_us":now-x.at_us}));
            }
            while let Some(x) = reports.next_if(|x|x.at_us<=now) {
                authorized.push(Event::Report(x.snapshot.clone()));
                expected.push(json!({"kind":"report","seq":x.snapshot.seq,"at_us":x.at_us,"late_us":now-x.at_us}));
            }
            ensure!(w["observations"] == Value::Array(expected),"script observations at {n}");
        } else {
            let arrivals=serde_json::from_value::<Vec<crate::mv::rpath::origin::Received>>(w["observations"][0]["cut"].clone())?;
            let (pair,_) = table.apply(&arrivals,now,shutdown_sent)?;
            authorized.extend(pair);
        }
        if due {authorized.push(Event::Shutdown);}
        ensure!(authorized==b.input.events, "B5 unauthorized input at {n}");
        ensure!(!authorized.is_empty() || target.is_some_and(|t|t<=now)
            || w["observations"][0]["cut"].as_array().is_some_and(|x|!x.is_empty()),"B1 no-op batch");
        let input=Input{events:authorized,now_us:now,trigger:b.input.trigger.clone()};
        let (batch, grants) = replay.batch(&input).map_err(anyhow::Error::msg)?;
        ensure!(state["journal_bytes"]==replay.record_len(),"B14 journal length");
        for action in batch.actions {
            match action {
                Action::Enqueue(id) => { queue.insert(id); }
                Action::Retire(id,_) => { queue.remove(&id); }
                Action::CreditReturn(k,_,bytes) => {
                    ensure!(pending.remove(&k)==Some(bytes),"credit return");
                    settled+=1;
                }
                _ => {}
            }
        }
        for a in grants {
            let x=exposures.next().context("B9 missing exposure")?;
            ensure!(x["batch"]==n && x["token"]==json!(a.token) && x["grant_us"]==now
                && x["enqueue_wait_us"]==a.enqueue_wait_us && x["release_wait_us"]==a.release_wait_us
                && x["bytes"]==a.bytes && x["class"]==format!("{:?}",a.class)
                && previous_commit<=number(x,"expose_us")?,"B9 grant order at {n}");
            previous_commit=number(x,"expose_done_us")?;
            queue.remove(&a.token.id);
            ensure!(pending.insert(a.token,a.bytes).is_none(),"duplicate token");
            history+=u64::from(a.bytes);
        }
        let finish=number(state,"finished_us")?;
        ensure!(previous_commit<=finish && finish<=closed && (!due || finish<=shut),"B4 inverted work at {n}");
        previous_commit=if due { shut } else { finish };
        let mut depths=[0;3];
        for id in &queue {
            depths[match by_id.get(id).context("B7 unknown key")?.part.class() {
                Class::Tick=>0,Class::Base=>1,Class::Optional=>2
            }]+=1;
        }
        ensure!(state["queue"]==json!({"tick":depths[0],"base":depths[1],"optional":depths[2]}),"B7 depths at {n}");
        let bytes = pending.values().map(|&x|u64::from(x)).sum::<u64>();
        high_queue=high_queue.max(queue.len());
        high_writers=high_writers.max(pending.len());
        high_bytes=high_bytes.max(bytes);
        ensure!(state["batch"]==n && state["t_us"]==now && state["outstanding"]==pending.len()
            && state["settled_records"]==settled && state["unsettled_writers"]==pending.len()
            && state["unsettled_writer_bytes"]==bytes && state["track_history_bytes"]==history
            && state["balances"]==json!(replay.state().balances())
            && (abs..=closed).contains(&number(state,"commit_execution_us")?), "state mismatch at {n}");
    }
    ensure!(exposures.next().is_none() && inputs.is_empty(),"B5/B9 surplus input or exposure");
    ensure!(shutdown_sent && rates.next().is_none() && reports.next().is_none(), "incomplete execution");
    let summary = p.summary.as_ref().context("summary")?;
    let expected = json!({"decisions":summary.decisions,"opportunities":summary.census.opportunities,
        "admitted":summary.admitted,"retired":summary.retired,"outstanding":summary.outstanding,
        "balance":summary.balance,"log_sha256":sha256(ev.log),"replay_exact":true,"batches":p.batches.len(),
        "high_queue":high_queue,"high_unsettled_writers":high_writers,"high_unsettled_writer_bytes":high_bytes,
        "track_history_bytes_peak":history,
        "track_history_note":"no eviction in this stage: the peak equals the exposed application bytes",
        "settled_records":settled,"anomalies":0,"drain":{"closed_us":closed,"phase":"Confirming",
        "shutdown_rel_us":shut-t0,"early_stop_rel_us":null,"horizon_us":horizon}});
    ensure!(foot["summary"]==expected && foot["fault_rows_dropped"]==0 && foot["first_failure_at"].is_null(),
            "publisher footer contradicts replay");
    Ok(())
}

fn tasks(side:&Lines,v:&Verification,t0:u64,closed:u64,done:u64)->Result<()> {
    let tracks = ["tick","pc0","pc1","pc2"];
    let announce=one(side,"s2a_announce_ok")?;
    let session=number(announce,"session")?;
    ensure!(number(announce,"t_us")?<t0,"late announce");
    for name in ["s2a_subscribed","s2a_route"] {
        let rows=records(side,name);
        ensure!(rows.len()==4 && tracks.iter().all(|k|rows.iter().any(|r|r["track"]==*k)),
            "missing or repeated {name}");
        let mut ids=BTreeSet::new();
        for row in rows {
            ensure!(number(row,"t_us")?<t0,"late {name}");
            if name=="s2a_subscribed" {
                ensure!(row["session"]==session && ids.insert(number(row,"request")?)
                    && row["alias"]==row["request"],"wrong media session or subscription");
            }
        }
    }
    let mut serve:Vec<_>=tracks.iter().map(|k|format!("serve {k}")).collect();
    if v.live.is_some(){serve.push("feedback".into());}
    let ends=records(side,"s2a_task_end");
    let drains=records(side,"s2a_task_drain");
    ensure!(ends.len()==serve.len()+1 && drains.len()==2,"wrong task count");
    let mut previous=closed;
    for (set,mut members) in [("serve",serve),("network",vec!["session".into()])] {
        let drain=drains.iter().find(|r|r["set"]==set).context("missing drain")?;
        let stop=number(drain,"stop_us")?;
        let start=number(drain,"started_us")?;
        let finish=number(drain,"finished_us")?;
        ensure!(stop<=start && start<=finish && finish<=done
            && finish-start==number(drain,"elapsed_us")? && finish-start<=v.caps.drain_us,
            "D4 invalid {set} interval");
        members.sort();
        ensure!(drain["members"]==json!(members) && drain["joined"]==members.len() && drain["overflow"]==0
            && drain["bound_us"]==v.caps.drain_us && drain["unjoined"]==json!([])
            && drain["timed_out"]==false && drain["abort_timed_out"]==false && stop>=previous,
            "bad {set} drain");
        for task in members {
            let end=ends.iter().find(|r|r["task"]==task).context("missing join")?;
            let at=number(end,"end_us")?;
            let join=number(end,"joined_us")?;
            ensure!(end["stop_us"]==stop && stop<=at && at<=join && start<=join && join<=finish && end["how"]=="stopped"
                && end["class"]=="excused" && end.get("result")==Some(&Value::Null)
                && end.get("normal")==Some(&Value::Null), "bad {task} end");
            previous=finish;
        }
    }
    Ok(())
}
