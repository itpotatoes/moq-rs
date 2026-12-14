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
fn emit(tracks:&Mutex<Tracks>,obj:wire::Media,generated:u64)->Result<()>{
    let body=checked(obj.encode(generated))?;
    let mut tracks=tracks.lock().unwrap();
    checked(if obj.tier==0{tracks.tick(obj.index,body)}else{tracks.visual((obj.index,obj.tier),body)})
}
// Poll both generators throughout production. Whichever returns first sets
// the initial status. The survivor must finish even when its sibling fails.
pub(super) async fn join_generators(
    pictures:impl std::future::Future<Output=Result<()>>,
    ticks:impl std::future::Future<Output=Result<()>>,
)->Result<()>{
    tokio::pin!(pictures,ticks);
    tokio::select!{
        biased;
        first=&mut pictures=>first.and(ticks.await),
        first=&mut ticks=>first.and(pictures.await),
    }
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
                let tick_task=async move{
                    for j in 0..3*count {
                        let obj=wire::Media{tier:0,index:j,length:wire::tick_len(j),t0:t};
                        until(obj.scheduled()).await;
                        emit(&ticks,obj,now())?;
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
                // The futures share the owner's lifetime, including early errors.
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
