//! The binaries' reserved head rows (pa-fp): position, exactly once, the
//! opening refused without them, dedicated room beside the 65,536-row
//! pre-opening buffer, and logs without a head unchanged. In memory only.
use super::*;
use crate::e2e_tile::{contract::{Arm,Phase},log::{EnginePolicies,JoinOutcome,Production},optional_policy::OptionalBinding};

#[derive(Clone,Default)]
struct Sink(Arc<Mutex<Vec<u8>>>);
impl Write for Sink {
    fn write(&mut self,buf:&[u8])->std::io::Result<usize>{self.0.lock().unwrap().extend_from_slice(buf);Ok(buf.len())}
    fn flush(&mut self)->std::io::Result<()>{Ok(())}
}
impl LogOutput for Sink {fn sync_all(&mut self)->std::io::Result<()>{Ok(())}}
impl Sink {
    fn records(&self)->Vec<LogRecord> {
        std::str::from_utf8(&self.0.lock().unwrap()).unwrap().lines().map(|l|LogRecord::from_json_line(l).unwrap()).collect()
    }
}
fn opening()->Row { Row::Opening{source_commit:"a".repeat(40),catalogue_sha256:"b".repeat(64),pose_sha256:"c".repeat(64),
    t0_us:4_000_000,arm:Arm::T,host_clock_id:"synthetic".into(),clock:"CLOCK_MONOTONIC".into(),
    max_request_id:16_384,policies:EnginePolicies::clarification4()} }
fn receipt(role:Endpoint)->(u64,Row) { (2,Row::SocketReceipt{role,so_rcvbuf_bytes:Some(7),so_sndbuf_bytes:Some(9),
    read_start_us:1,read_end_us:2,local_addr:"127.0.0.1:4000".into(),error:None}) }
fn binding()->(u64,Row) { let b=OptionalBinding::from_cli(None,None).unwrap(); (3,b.row_for(b.policy)) }
fn kinds(records:&[LogRecord])->Vec<String> {
    records.iter().map(|r|serde_json::to_value(&r.row).unwrap()["kind"].as_str().unwrap().to_owned()).collect()
}
fn contiguous(records:&[LogRecord])->bool {
    records.iter().enumerate().all(|(i,r)|r.seq==i as u64 && r.processing_ordinal==r.seq)
}
fn legacy(role:Endpoint,t:u64)->Row {
    let object=ObjectKey{subscription:SubscriptionKey{track:"ctl".parse().unwrap(),incarnation:1,request:Some(2)},phase:Phase::Warmup,frame:t};
    if role==Endpoint::Publisher {
        Row::Production{object,reference_us:t,expiry_us:None,production:Production::Produced{bytes_including_header:40},production_lock_order:t}
    } else {
        Row::ObjectCompletion{object,bytes_including_header:40,first_byte_us:Some(t),last_byte_us:Some(t),completed_us:t,valid:true,activation_known:true}
    }
}

#[test]
fn head_rows_follow_the_opening_in_reserved_order_whatever_the_supply_order() {
    for (role,binding_first,expected) in [
        (Endpoint::Publisher,false,vec!["opening","socket_receipt","optional_policy_binding","production","closing"]),
        (Endpoint::Publisher,true,vec!["opening","socket_receipt","optional_policy_binding","production","closing"]),
        (Endpoint::Receiver,false,vec!["opening","socket_receipt","object_completion","closing"])] {
        let sink=Sink::default();
        let log=PublisherLog::with_output_and_head(Box::new(sink.clone()),"head",role).unwrap();
        // A legacy row emitted before the head rows are supplied still follows them.
        log.emit(5,legacy(role,5));
        let supply=|(t,row):(u64,Row)|log.supply_head(t,row).unwrap();
        if role==Endpoint::Publisher && binding_first {supply(binding());}
        supply(receipt(role));
        if role==Endpoint::Publisher && !binding_first {supply(binding());}
        log.open(opening()).unwrap(); assert!(log.close(100,true).unwrap());
        let records=sink.records();
        assert_eq!(kinds(&records),expected,"{role:?}");
        assert!(contiguous(&records),"{role:?}: seq == processing_ordinal == row index");
        assert_eq!((records[1].t_us,records[1].seq),(2,1),"{role:?}: the receipt keeps t_us = read_end_us");
        if role==Endpoint::Publisher {assert_eq!((records[2].t_us,records[2].seq),(3,2));}
        assert!(matches!(records.last().unwrap().row,Row::Closing{rows_before_closing,dropped_rows:0,clean:true,..} if rows_before_closing==records.len() as u64-1));
    }
}

#[test]
fn a_full_pre_opening_buffer_and_the_head_lose_nothing_on_both_roles() {
    for role in [Endpoint::Publisher,Endpoint::Receiver] {
        for with_head in [false,true] {
            let sink=Sink::default();
            let log=if with_head {PublisherLog::with_output_and_head(Box::new(sink.clone()),"capacity",role).unwrap()}
                else {PublisherLog::with_endpoint(Box::new(sink.clone()),"capacity",role).unwrap()};
            if with_head {
                log.supply_head(receipt(role).0,receipt(role).1).unwrap();
                if role==Endpoint::Publisher {log.supply_head(binding().0,binding().1).unwrap();}
            }
            for i in 0..CAPACITY {log.emit(10+i as u64,Row::TaskJoin{task:"pre-open".into(),forced:false,outcome:JoinOutcome::Completed});}
            assert_eq!(log.state.lock().unwrap().dropped,0,"{role:?} head={with_head}");
            log.open(opening()).unwrap(); assert!(log.close(100_000,true).unwrap(),"{role:?} head={with_head}");
            let records=sink.records();
            let head=if !with_head {0}else if role==Endpoint::Publisher {2}else{1};
            assert_eq!(records.len(),1+head+CAPACITY+1,"{role:?} head={with_head}: every buffered event retained");
            assert!(!records.iter().any(|r|matches!(r.row,Row::LogGap{..})),"{role:?} head={with_head}: no gap row");
            assert!(contiguous(&records));
            assert!(matches!(records.last().unwrap().row,Row::Closing{dropped_rows:0,clean:true,..}));
        }
    }
}

#[test]
fn without_its_head_rows_a_binary_log_cannot_open_and_writes_nothing() {
    for (role,supplied) in [(Endpoint::Publisher,vec![]),(Endpoint::Publisher,vec!["receipt"]),(Endpoint::Publisher,vec!["binding"]),(Endpoint::Receiver,vec![])] {
        let sink=Sink::default();
        let log=PublisherLog::with_output_and_head(Box::new(sink.clone()),"missing",role).unwrap();
        for which in &supplied {
            let (t,row)=if *which=="receipt" {receipt(role)}else{binding()};
            log.supply_head(t,row).unwrap();
        }
        log.emit(5,legacy(role,5));
        assert!(log.open(opening()).is_err(),"{role:?} {supplied:?}: the opening is refused");
        assert!(sink.0.lock().unwrap().is_empty(),"{role:?} {supplied:?}: nothing written");
        assert!(log.close(100,true).is_err(),"{role:?} {supplied:?}: no opening, no certified close");
        assert!(sink.0.lock().unwrap().is_empty());
    }
}

#[test]
fn each_head_row_is_taken_exactly_once_and_only_into_its_slot() {
    let sink=Sink::default();
    let log=PublisherLog::with_output_and_head(Box::new(sink.clone()),"once",Endpoint::Publisher).unwrap();
    let (t,row)=receipt(Endpoint::Publisher); log.supply_head(t,row).unwrap();
    let (t,row)=receipt(Endpoint::Publisher); assert!(log.supply_head(t,row).is_err(),"duplicate receipt");
    let (t,row)=receipt(Endpoint::Receiver); assert!(log.supply_head(t,row).is_err(),"wrong role");
    assert!(log.supply_head(1,legacy(Endpoint::Publisher,1)).is_err(),"not a head row");
    // An omitted option with a non-default value is not a valid binding row (F2).
    let omitted=OptionalBinding::from_cli(None,None).unwrap();
    let impossible=omitted.row_for(moq_transport::session::OptionalPolicy::new(500_000,15_000).unwrap());
    assert!(log.supply_head(3,impossible).is_err(),"invalid binding row");
    let (t,row)=binding(); log.supply_head(t,row).unwrap();
    let (t,row)=binding(); assert!(log.supply_head(t,row).is_err(),"duplicate binding");
    // A head-kind row through ordinary emission would be a second copy.
    log.emit(4,receipt(Endpoint::Publisher).1);
    log.emit(4,binding().1);
    log.open(opening()).unwrap();
    let (t,row)=binding(); assert!(log.supply_head(t,row).is_err(),"after the opening");
    assert!(!log.close(100,true).unwrap(),"the refused emissions are measurement errors");
    let records=sink.records();
    assert_eq!(kinds(&records).iter().filter(|k|*k=="socket_receipt").count(),1);
    assert_eq!(kinds(&records).iter().filter(|k|*k=="optional_policy_binding").count(),1);
    assert_eq!(kinds(&records)[..3],["opening","socket_receipt","optional_policy_binding"]);
    // The receiver has no binding slot.
    let receiver=PublisherLog::with_output_and_head(Box::new(Sink::default()),"once",Endpoint::Receiver).unwrap();
    let (t,row)=binding(); assert!(receiver.supply_head(t,row).is_err(),"no binding slot on the receiver");
}

#[test]
fn logs_created_without_a_head_behave_as_before() {
    for role in [Endpoint::Publisher,Endpoint::Receiver] {
        let sink=Sink::default();
        let log=PublisherLog::with_endpoint(Box::new(sink.clone()),"plain",role).unwrap();
        let (t,row)=receipt(role); assert!(log.supply_head(t,row).is_err(),"no reserved slot");
        log.emit(5,legacy(role,5));
        log.emit(6,receipt(role).1);
        log.open(opening()).unwrap(); assert!(log.close(100,true).unwrap());
        let records=sink.records();
        let mut expected=vec!["opening",if role==Endpoint::Publisher {"production"}else{"object_completion"},"socket_receipt","closing"];
        assert_eq!(kinds(&records),expected.drain(..).collect::<Vec<_>>());
        assert!(contiguous(&records));
    }
}

// Ported from the second review's logger probes (pa-fp r3, findings 2, 4, 5
// and 8). They pin what the logger does NOT enforce, which INTERFACE_FP_r3.md
// states as a consumer's obligation; no behaviour is changed by them.

/// Closing before the opening is refused and writes nothing; the head can no
/// longer be supplied, yet a later opening still succeeds and leaves a
/// head-only file that can never close (finding 4).
#[test]
fn closing_before_the_opening_is_refused_and_a_later_opening_cannot_close() {
    for role in [Endpoint::Publisher,Endpoint::Receiver] {
        let sink=Sink::default(); let log=PublisherLog::with_output_and_head(Box::new(sink.clone()),"review",role).unwrap();
        let (t,r)=receipt(role); log.supply_head(t,r).unwrap();
        if role==Endpoint::Publisher { let (t,r)=binding();log.supply_head(t,r).unwrap(); }
        assert!(log.close(42,true).is_err(),"{role:?}: no opening, no close");
        assert!(sink.records().is_empty(),"{role:?}: zero bytes");
        let (t,r)=receipt(role);assert!(log.supply_head(t,r).is_err(),"{role:?}");
        assert!(log.open(opening()).is_ok(),"{role:?}: the logger still opens after a refused close");
        assert!(log.close(42,true).is_err(),"{role:?}: and that log cannot close");
        let mut state=log.state.lock().unwrap();drop(state.tx.take());let handle=state.writer.take().unwrap();drop(state);
        assert!(handle.join().unwrap().is_err(),"{role:?}: the writer ends without a closing row");
        assert_eq!(kinds(&sink.records()).as_slice(),if role==Endpoint::Publisher {&["opening","socket_receipt","optional_policy_binding"][..]} else {&["opening","socket_receipt"][..]});
    }
}

/// With 65,537 otherwise valid events buffered before the opening each role
/// loses one: a gap row, an unclean closing, `closing.seq` one past the
/// last kept row index (finding 4).
#[test]
fn one_event_past_the_pre_opening_buffer_is_lost_with_a_gap_and_an_unclean_closing() {
    for role in [Endpoint::Publisher,Endpoint::Receiver] {
        let sink=Sink::default();let log=PublisherLog::with_output_and_head(Box::new(sink.clone()),"review",role).unwrap();
        let (t,r)=receipt(role);log.supply_head(t,r).unwrap();
        if role==Endpoint::Publisher {let (t,r)=binding();log.supply_head(t,r).unwrap();}
        for i in 0..=CAPACITY {log.emit(i as u64,Row::TaskJoin{task:"overflow".into(),forced:false,outcome:JoinOutcome::Completed});}
        log.open(opening()).unwrap();
        assert!(!log.close(42,true).unwrap(),"{role:?}: unclean");
        let rs=sink.records();let close=rs.last().unwrap();
        assert_eq!(close.seq,rs.len() as u64,"{role:?}: closing.seq = row index + 1");assert_eq!(close.processing_ordinal,close.seq);
        assert!(matches!(close.row,Row::Closing{dropped_rows:1,rows_before_closing,clean:false,..} if rows_before_closing==rs.len() as u64-1),"{role:?}");
        assert!(matches!(rs[rs.len()-2].row,Row::LogGap{dropped_rows:1,..}),"{role:?}");
    }
}

/// A headless log drops a binding whose omitted flag carries a non-default
/// value (gap, unclean closing; at 35923b9 it was written and closed clean:
/// finding 5). A supplied receipt whose `read_end_us` is before the row's
/// `t_us` is valid (finding 8). A second binding, or one after the opening,
/// is refused.
#[test]
fn headless_impossible_binding_is_a_gap_and_a_receipt_may_end_before_its_row_time() {
    let sink=Sink::default();let log=PublisherLog::with_output(Box::new(sink.clone()),"review").unwrap();
    let impossible=OptionalBinding::from_cli(None,None).unwrap().row_for(moq_transport::session::OptionalPolicy::new(500_000,15_000).unwrap());
    log.emit(5,impossible);log.open(opening()).unwrap();assert!(!log.close(42,true).unwrap());
    assert_eq!(kinds(&sink.records()),["opening","log_gap","closing"]);
    let sink=Sink::default();let log=PublisherLog::with_output_and_head(Box::new(sink.clone()),"review",Endpoint::Publisher).unwrap();
    let (t,r)=receipt(Endpoint::Publisher);log.supply_head(t+1,r).unwrap();
    let (t,r)=binding();log.supply_head(t,r).unwrap();
    let (t,r)=binding();assert!(log.supply_head(t,r).is_err());
    log.open(opening()).unwrap();let (t,r)=binding();assert!(log.supply_head(t,r).is_err());
    assert!(log.close(42,true).unwrap());
    let rs=sink.records();
    assert_eq!(kinds(&rs),["opening","socket_receipt","optional_policy_binding","closing"]);
    assert!(matches!(rs[1].row,Row::SocketReceipt{read_end_us:2,..}) && rs[1].t_us==3,"read_end_us < t_us is accepted");
}

/// Ordinary `opening` and `closing` rows emitted through `emit` are valid rows
/// and are written; the file then has two of each with contiguous indices and
/// a clean last row (finding 2): exactly-one is a consumer check.
#[test]
fn ordinary_opening_and_closing_rows_are_written_with_contiguous_indices() {
    let sink=Sink::default();let log=PublisherLog::with_output_and_head(Box::new(sink.clone()),"s",Endpoint::Receiver).unwrap();
    let (at,row)=receipt(Endpoint::Receiver);log.supply_head(at,row).unwrap();
    log.emit(3,opening());
    log.emit(4,Row::Closing{rows_before_closing:3,dropped_rows:0,io_errors:0,after_close:0,measurement_errors:0,complete_through_us:1,producers_joined:true,clean:true});
    log.open(opening()).unwrap();assert!(log.close(10,true).unwrap());
    let rs=sink.records();assert_eq!(kinds(&rs),["opening","socket_receipt","opening","closing","closing"]);
    assert!(contiguous(&rs));assert!(matches!(rs.last().unwrap().row,Row::Closing{rows_before_closing:4,clean:true,..}));
}
