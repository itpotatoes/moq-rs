//! External process completion receipt, independent of the evidence writer.
pub struct Finalization {pub session:String,pub deadline_us:u64}
impl Finalization {
    pub fn arm(session:&str,deadline_us:u64)->Self {
        // The watchdog must not wait for Rust stdout's mutex, a full pipe, the
        // async runtime, the log queue, or the log writer's join/flush/fsync.
        unsafe {
            let flags=libc::fcntl(libc::STDOUT_FILENO,libc::F_GETFL);
            if flags>=0 {libc::fcntl(libc::STDOUT_FILENO,libc::F_SETFL,flags|libc::O_NONBLOCK);}
        }
        let watchdog=Self{session:session.into(),deadline_us};
        std::thread::Builder::new().name("publisher-finalisation-deadline".into()).spawn(move||{
            loop {
                let now=crate::now_us();
                if now>=deadline_us {watchdog.receipt_and_exit("finalisation_timeout",124,false,None);}
                std::thread::sleep(std::time::Duration::from_micros(deadline_us-now));
            }
        }).expect("start process deadline watchdog");
        Self{session:session.into(),deadline_us}
    }
    pub fn finish_and_exit(&self,clean:bool,errors:u64)->! {
        if crate::now_us()>=self.deadline_us {self.receipt_and_exit("finalisation_timeout",124,false,Some(errors));}
        self.receipt_and_exit(if clean{"completed"}else{"failed"},if clean{0}else{1},clean,Some(errors))
    }
    pub fn failed_before_phase(session:&str,errors:u64)->! {
        Self{session:session.into(),deadline_us:0}.receipt_and_exit("failed",1,false,Some(errors))
    }
    fn receipt_and_exit(&self,status:&str,code:i32,clean:bool,errors:Option<u64>)->! {
        let now=crate::now_us();
        if status=="completed" && now>=self.deadline_us {
            self.receipt_and_exit("finalisation_timeout",124,false,errors);
        }
        let record=serde_json::json!({"schema":"e2e-finalisation-1","event":"publisher_end","session":self.session,
            "status":status,"exit_code":code,"deadline_us":if self.deadline_us==0{None}else{Some(self.deadline_us)},
            "finished_us":now,"log_complete":clean,"within_exit_deadline":self.deadline_us!=0 && now<self.deadline_us,
            "measurement_errors":errors,"result":if status=="completed"{"succeeded"}else{"failed"}});
        // One short external line; stdout and exit status together are the
        // receipt. A missing/partial line can never certify completion.
        let bytes=format!("\n{record}\n");
        unsafe {
            let written=libc::write(libc::STDOUT_FILENO,bytes.as_ptr().cast(),bytes.len());
            if code==0 && crate::now_us()>=self.deadline_us {
                self.receipt_and_exit("finalisation_timeout",124,false,errors);
            }
            libc::_exit(if code==0 && written!=bytes.len() as isize{1}else{code});
        }
    }
}
