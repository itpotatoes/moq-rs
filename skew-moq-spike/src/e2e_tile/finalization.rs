//! External process completion receipt, independent of the evidence writer.
fn now_us()->u64 {
    #[cfg(test)] if let Some(clock)=tests::CLOCK.get(){return clock();}
    crate::now_us()
}
pub struct Finalization {pub session:String,pub deadline_us:u64}
impl Finalization {
    pub fn arm(session:&str,deadline_us:u64)->Self {
        Self::arm_for(session,deadline_us,"publisher_end")
    }
    pub fn arm_receiver(session:&str,deadline_us:u64)->Self {
        Self::arm_for(session,deadline_us,"receiver_end")
    }
    fn arm_for(session:&str,deadline_us:u64,event:&'static str)->Self {
        // The watchdog must not wait for Rust stdout's mutex, a full pipe, the
        // async runtime, the log queue, or the log writer's join/flush/fsync.
        unsafe {
            let flags=libc::fcntl(libc::STDOUT_FILENO,libc::F_GETFL);
            if flags>=0 {libc::fcntl(libc::STDOUT_FILENO,libc::F_SETFL,flags|libc::O_NONBLOCK);}
        }
        let watchdog=Self{session:session.into(),deadline_us};
        std::thread::Builder::new().name("publisher-finalisation-deadline".into()).spawn(move||{
            loop {
                let now=now_us();
                if now>deadline_us {watchdog.receipt_and_exit_for("finalisation_timeout",124,false,None,event);}
                std::thread::sleep(std::time::Duration::from_micros((deadline_us-now).max(1)));
            }
        }).expect("start process deadline watchdog");
        Self{session:session.into(),deadline_us}
    }
    pub fn finish_and_exit(&self,clean:bool,errors:u64)->! {
        self.finish_for(clean,errors,"publisher_end")
    }
    pub fn finish_receiver_and_exit(&self,clean:bool,errors:u64)->! {
        self.finish_for(clean,errors,"receiver_end")
    }
    fn finish_for(&self,clean:bool,errors:u64,event:&str)->! {
        if now_us()>self.deadline_us {self.receipt_and_exit_for("finalisation_timeout",124,false,Some(errors),event);}
        self.receipt_and_exit_for(if clean{"completed"}else{"failed"},if clean{0}else{1},clean,Some(errors),event)
    }
    pub fn failed_before_phase(session:&str,errors:u64)->! {
        Self{session:session.into(),deadline_us:0}.receipt_and_exit_for("failed",1,false,Some(errors),"publisher_end")
    }
    pub fn receiver_failed_before_phase(session:&str,errors:u64)->! {
        Self{session:session.into(),deadline_us:0}.receipt_and_exit_for("failed",1,false,Some(errors),"receiver_end")
    }
    fn receipt_and_exit_for(&self,status:&str,code:i32,clean:bool,errors:Option<u64>,event:&str)->! {
        let now=now_us();
        if status=="completed" && now>self.deadline_us {
            self.receipt_and_exit_for("finalisation_timeout",124,false,errors,event);
        }
        let record=serde_json::json!({"schema":"e2e-finalisation-1","event":event,"session":self.session,
            "status":status,"exit_code":code,"deadline_us":if self.deadline_us==0{None}else{Some(self.deadline_us)},
            "finished_us":now,"log_complete":clean,"within_exit_deadline":self.deadline_us!=0 && now<=self.deadline_us,
            "measurement_errors":errors,"result":if status=="completed"{"succeeded"}else{"failed"}});
        // Each receipt is one short external line. A post-write timeout may
        // follow a completed line; the timeout and exit code take precedence.
        // A missing/partial line can never certify completion.
        let bytes=format!("\n{record}\n");
        unsafe {
            let written=libc::write(libc::STDOUT_FILENO,bytes.as_ptr().cast(),bytes.len());
            if code==0 && now_us()>self.deadline_us {
                self.receipt_and_exit_for("finalisation_timeout",124,false,errors,event);
            }
            libc::_exit(if code==0 && written!=bytes.len() as isize{1}else{code});
        }
    }
}

#[cfg(test)]
mod tests {
    pub(super) static CLOCK:std::sync::OnceLock<fn()->u64>=std::sync::OnceLock::new();
    fn clock()->u64 {
        static READS:std::sync::atomic::AtomicUsize=std::sync::atomic::AtomicUsize::new(0);
        let times:Vec<u64>=std::env::var("E2E_BOUNDARY_NOW").unwrap().split(',').map(|s|s.parse().unwrap()).collect();
        let index=READS.fetch_add(1,std::sync::atomic::Ordering::SeqCst).min(times.len()-1);
        times[index]
    }
    #[test]
    fn boundary_child(){
        if std::env::var_os("E2E_BOUNDARY_NOW").is_none(){return;}
        CLOCK.set(clock).unwrap();
        if std::env::var_os("E2E_BOUNDARY_WATCHDOG").is_some(){
            super::Finalization::arm("equality",1000);
            loop {std::thread::park();}
        }
        super::Finalization{session:"equality".into(),deadline_us:1000}.finish_and_exit(true,0);
    }
    #[test]
    fn watchdog_waits_through_equality_and_timeout_overrides_a_completed_line(){
        for watchdog in [false,true] {
            let mut command=std::process::Command::new(std::env::current_exe().unwrap());
            command.args(["--exact","e2e_tile::finalization::tests::boundary_child","--nocapture"])
                .env("E2E_BOUNDARY_NOW",if watchdog{"1000,1000,1001"}else{"999,999,1001"});
            if watchdog {command.env("E2E_BOUNDARY_WATCHDOG","1");}
            let output=command.output().unwrap();
            let stdout=String::from_utf8(output.stdout).unwrap();
            let receipts:Vec<serde_json::Value>=stdout.lines().filter_map(|line|serde_json::from_str(line).ok()).collect();
            assert_eq!(output.status.code(),Some(124),"{stdout}");
            assert_eq!(receipts.len(),if watchdog{1}else{2},"{stdout}");
            if !watchdog {assert_eq!(receipts[0]["status"],"completed");assert_eq!(receipts[0]["finished_us"],999);}
            let last=receipts.last().unwrap();
            assert_eq!(last["status"],"finalisation_timeout");assert_eq!(last["finished_us"],1001);
        }
    }
    #[test]
    fn finalization_deadline_is_inclusive(){
        for now in [999,1000,1001] {
            let output=std::process::Command::new(std::env::current_exe().unwrap())
                .args(["--exact","e2e_tile::finalization::tests::boundary_child","--nocapture"]).env("E2E_BOUNDARY_NOW",now.to_string())
                .output().unwrap();
            let stdout=String::from_utf8(output.stdout).unwrap();
            let receipts:Vec<serde_json::Value>=stdout.lines().filter_map(|line|serde_json::from_str(line).ok()).collect();
            assert_eq!(receipts.len(),1,"{now}: {stdout}");
            let completed=now<=1000;
            assert_eq!(output.status.code(),Some(if completed{0}else{124}),"{now}: {stdout}");
            assert_eq!(receipts[0]["status"],if completed{"completed"}else{"finalisation_timeout"});
            assert_eq!(receipts[0]["within_exit_deadline"],completed);
            assert_eq!(receipts[0]["finished_us"],now);
        }
    }

}
