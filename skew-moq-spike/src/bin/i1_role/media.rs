use super::*;

pub enum Work {
    Media(Tracks,Option<PublishNamespace>),
    Reports(Arc<Link>,SubgroupsWriter,Vec<u16>),
    Controller,
}

pub(super) fn picture(table:&Table,t0:u64,i:usize,pressure:bool)->impl Iterator<Item=wire::Media>+'_ {
    let first=if pressure {0}else{i%16};
    (0..32).filter_map(move|offset| {
        let tier=1+((first*2+offset)%32) as u8;
        table.get(&(i,tier)).map(|&length|wire::Media{index:i,tier,length,t0})
    })
}
fn sample(run:u64,v:u8,t:u64,j:usize,mask:u16,generation_us:u64)->Report{
    Report{viewer:v,run,j,mask,sample_us:g(t,j),generation_us,read_us:0}
}
pub(super) fn emit(tracks:&Mutex<Tracks>,obj:wire::Media,generated:u64)->Result<()>{
    let body=checked(obj.encode(generated))?;
    let mut tracks=tracks.lock().unwrap();
    checked(if obj.tier==0{tracks.tick(obj.index,body)}else{tracks.visual((obj.index,obj.tier),body)})
}
pub(super) type Children=Arc<Mutex<Vec<tokio::task::JoinHandle<()>>>>;
tokio::task_local! { pub(super) static CHILDREN:Children; }

struct Generator(Option<tokio::task::JoinHandle<()>>);
impl Drop for Generator {
    fn drop(&mut self){
        if let Some(handle)=self.0.take(){
            handle.abort();
            // A cancelled produce() leaves the role responsible for
            // collection before it releases permits or closes the tracks.
            let _=CHILDREN.try_with(|owner|owner.lock().unwrap().push(handle));
        }
    }
}

// Record errors at the producer, before a busy sibling can delay the join.
pub(super) async fn join_generators(
    pictures:impl std::future::Future<Output=Result<()>>,
    ticks:impl std::future::Future<Output=Result<()>>+Send+'static,
)->Result<()>{
    let first=Arc::new(Mutex::new(Ok(())));
    let tick_status=first.clone();
    let handle=tokio::spawn(async move{
        let result=ticks.await;
        retain(&mut tick_status.lock().unwrap(),result);
    });
    let mut child=Generator(Some(handle));
    let result=pictures.await;
    retain(&mut first.lock().unwrap(),result);
    let handle=child.0.as_mut().unwrap();
    let joined=handle.await.context("tick task");
    child.0.take();
    let mut status=first.lock().unwrap();
    retain(&mut status,joined);
    std::mem::replace(&mut *status,Ok(()))
}

impl Work {
    pub async fn produce(self,p:&Plan,table:&Table,core:Option<&Arc<Mutex<Relay>>>,sink:&Sink)->Result<()>{
        let t=p.t0_us;
        let close=p.end()+450_000;
        match self {
            Self::Media(tracks,namespace)=>{
                let tracks=Arc::new(Mutex::new(tracks));
                let count=p.pictures;
                let ticks=tracks.clone();
                let record=sink.clone();
                let tick_task=async move{
                    for j in 0..3*count {
                        let obj=wire::Media{tier:0,index:j,length:wire::tick_len(j),t0:t};
                        until(obj.scheduled()).await;
                        let generated=now();
                        record(json!({"kind":"tick_generation","index":j,"at":generated,
                            "scheduled":obj.scheduled(),"slip":generated-obj.scheduled()}));
                        emit(&ticks,obj,generated)?;
                    }
                    Ok::<_,anyhow::Error>(())
                };
                let pictures=async {
                    for i in 0..count {
                        until(g(t,i)).await;
                        let stamp=now();
                        for obj in picture(table,t,i,p.pressure()){
                            emit(&tracks,obj,stamp)?;
                        }
                        sink(json!({"kind":"picture_generation","at":stamp,"index":i}));
                    }
                    Ok::<_,anyhow::Error>(())
                };
                let status=join_generators(pictures,tick_task).await;
                until(close).await;
                if status.is_err(){tracks.lock().unwrap().account_skipped(count,table);}
                tracks.lock().unwrap().finish();
                // Keep the namespace through producer close and the final Done.
                until(p.end()+1_000_000).await;
                drop(namespace);
                status?;
            }
            Self::Reports(link,mut groups,masks)=>{
                let status:Result<()>=async {
                    let mut group=groups.append(0)?;
                    for (j,mask) in masks.into_iter().enumerate(){
                        until(g(t,j)).await;
                        let r=sample(p.number(),link.viewer.context("viewer")?,t,j,mask,now());
                        let bytes=link.enqueue_report(r)?;
                        group.write(bytes::Bytes::copy_from_slice(&bytes))?;
                    }
                    until(close).await;
                    drop(group);
                    Ok(())
                }.await;
                if status.is_err(){
                    until(close).await;
                    for j in 0..p.pictures {link.skipped((66,0,j as u64));}
                }
                drop(groups);
                status?;
            }
            Self::Controller=>{
                let relay=core.context("controller")?;
                for i in 0..p.pictures {
                    until(g(t,i)+1).await;
                    checked(relay.lock().unwrap().wake())?;
                }
                until(close).await;
                loop {
                    if checked(relay.lock().unwrap().finish_complete())? || now()>p.drain(){break;}
                    sleep(Duration::from_millis(2)).await;
                }
            }
        }
        Ok(())
    }
}

pub(super) fn audit(core:&Mutex<Relay>)->Result<()> {
    checked(core.lock().unwrap().audit())
}
