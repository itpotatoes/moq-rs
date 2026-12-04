#[cfg(test)]
mod c13r2_regressions {
    use super::*;
    use moq_transport::session::ObjectClass;
    use std::sync::{Arc,Mutex,mpsc};
    #[derive(Clone,Default)] pub(super) struct Memory(pub(super) Arc<Mutex<Vec<u8>>>);
    impl Write for Memory {fn write(&mut self,b:&[u8])->std::io::Result<usize>{self.0.lock().unwrap().extend_from_slice(b);Ok(b.len())}fn flush(&mut self)->std::io::Result<()>{Ok(())}}
    impl LogOutput for Memory {fn sync_all(&mut self)->std::io::Result<()>{Ok(())}}
    fn metadata(frame:u64)->PublicationMetadata {PublicationMetadata {class:ObjectClass::Base,frame,warmup:false,reference_us:0,expiry_us:Some(75_000),track:"base".into(),incarnation:1,request:1}}

    #[tokio::test]
    async fn c13r2_open_entry_excludes_recorder_contention() {
        let memory=Memory::default();let r=TransportRecord::with_output(Box::new(memory.clone()),"probe","publisher",json!({"kind":"config"}),16).unwrap();
        let m=metadata(0);r.produced(&object(&m),32,crate::now_us());
        let guard=r.state.lock().unwrap();
        let (tx,rx)=mpsc::channel();let copy=r.clone();
        let thread=std::thread::spawn(move || {
            tx.send(()).unwrap();copy.open_begin(&m);
            let actual_wrapper_enter=crate::now_us();
            copy.open_return(&m);
            copy.event(&m,&PublicationEvent::Handoff{bytes:32});
            copy.event(&m,&PublicationEvent::Close{released:0,outcome:"probe"});actual_wrapper_enter
        });
        rx.recv().unwrap();std::thread::sleep(Duration::from_millis(80));let released_at=crate::now_us();drop(guard);
        let actual=thread.join().unwrap();
        r.finish(true,&SessionTaskEnd::cancelled_at_release(),"not_observed",crate::now_us()+1_000_000).await.unwrap();
        let data=String::from_utf8(memory.0.lock().unwrap().clone()).unwrap();
        let rows:Vec<Value>=data.lines().map(|l|serde_json::from_str(l).unwrap()).collect();
        let open=&rows.iter().find(|r|r["row"]["kind"]=="open").unwrap()["row"];
        let entered=open["enter_us"].as_u64().unwrap();let returned=open["return_us"].as_u64().unwrap();
        println!("REVIEW_OPEN_TIMING recorded_us={} wrapper_us={} pre_call_us={}",returned-entered,returned-actual,actual-entered);
        assert!(entered>=released_at,"entry must be observed after the contended bookkeeping lock, not before it");
    }

}
