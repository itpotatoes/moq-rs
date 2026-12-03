//! Producer-stamped publisher stops. Retain early and abnormal causes even if
//! another producer reports an ordinary release before the consumer next polls.
use moq_transport::session::SessionError;
use tokio::sync::watch;

#[derive(Clone,Debug)]
pub(super) struct Event {pub at_us:u64,pub cause:String,pub abnormal:bool}
#[derive(Clone,Debug,Default)]
pub struct Events {first:Option<Event>,abnormal:Option<Event>}
impl Events {
    #[cfg(test)]
    pub(super) fn first(&self)->&Event {self.first.as_ref().unwrap()}
    pub(super) fn failure(&self,release:Option<u64>)->Option<&Event> {
        self.abnormal.as_ref().or_else(||self.first.as_ref().filter(|event|
            release.is_none_or(|instant|event.at_us<instant)))
    }
    pub fn check(&self,release:Option<u64>)->anyhow::Result<()> {
        if let Some(event)=self.failure(release) {
            anyhow::bail!("publisher stop observed at {}: {} (abnormal={})",event.at_us,event.cause,event.abnormal);
        }
        Ok(())
    }
    fn observe(&mut self,event:Event) {
        if event.abnormal && self.abnormal.is_none(){self.abnormal=Some(event.clone());}
        if self.first.as_ref().is_none_or(|first|event.at_us<first.at_us){self.first=Some(event);}
    }
}
pub type StopWatch=watch::Receiver<Events>;
#[derive(Clone)]
pub struct StopSource(watch::Sender<Events>);
pub fn channel()->(StopSource,StopWatch) {
    let (tx,rx)=watch::channel(Events::default());(StopSource(tx),rx)
}
impl StopSource {
    fn capture(&self,cause:String,abnormal:bool) {
        // The clock is read in the producer's publication, never in the actor's
        // later poll. This also serializes concurrent signal/session producers.
        self.0.send_modify(|events|events.observe(Event {at_us:crate::now_us(),cause,abnormal}));
    }
    pub fn signal(&self,name:&str,result:&std::io::Result<()>) {
        match result {
            Ok(())=>self.capture(name.into(),false),
            Err(error)=>self.capture(format!("{name} handler: {error}"),true),
        }
    }
    pub fn session_finished(&self,result:&Result<(),SessionError>) {
        self.capture(match result {Ok(())=>"session ended".into(),Err(error)=>format!("session ended: {error}")},
            result.as_ref().err().is_some_and(|error|!error.is_graceful_close()));
    }
    #[cfg(test)]
    pub(super) fn observe_at(&self,at_us:u64,cause:&str,abnormal:bool) {
        self.0.send_modify(|events|events.observe(Event {at_us,cause:cause.into(),abnormal}));
    }
}
