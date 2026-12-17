use super::*;

/// Wake before checking next_open, and hand each acquired lease to exactly
/// one group writer. The native poll callback advances the same W2 job.
pub(super) async fn pump(gate:Gate,out:Output)->Result<()>{
    let mut changed=gate.lock().unwrap().output_changes();
    let mut sent=std::collections::BTreeSet::new();
    loop{
        changed.borrow_and_update();
        {
            let mut g=gate.lock().unwrap();
            checked(g.advance())?;
            if g.disconnected(){return Ok(())}
            if let Some(id)=g.next_open(){
                if sent.insert(id){
                    let body=g.work(id).context("stale open")?.body.clone();
                    if let Err(e)=out.lock().unwrap().visual(id.0,body){
                        checked(g.cancel(id))?;
                        return Err(anyhow!(e))
                    }
                }
            }
        }
        changed.changed().await?;
    }
}

fn completion(link:&Link,sink:&d::Sink,stream:u64,wire:u64,read:u64)->d::Ref{
    // Cross-process physical identity is deliberately unresolved on the wire.
    // W4 pairs the raw input with the sender's actual acquisition.
    sink.record(read,json!({"kind":"Ingress","session":link.session,
        "stream":stream,"object":wire,"read":read}))
}

pub(super) async fn reports(link:Arc<Link>,reader:TrackReader,gate:Gate,sink:d::Sink)->Result<()>{
    let v=link.viewer.context("report viewer")?;
    let TrackReaderMode::Subgroups(mut groups)=reader.mode().await? else{anyhow::bail!("report mode")};
    let mut group=groups.next().await?.context("report stream")?;
    let mut count=0;
    while let Some(mut obj)=group.next().await?{
        let bytes=obj.read_all().await?;
        let (stream,wire,read)=link.read_stamp(&obj)?;
        let receipt=completion(&link,&sink,stream,wire,read);
        let parsed=checked(wire::Reports::new(link.observer.run,v,link.i2_epoch(),link.i2_count()))?;
        let record=parsed.identity(v,&bytes,read);
        let valid=record.as_ref().is_ok_and(|r|r.j==count && wire==count as u64 && obj.object_id==wire);
        let at=sink.now();
        let validation=sink.record(at,json!({"kind":"ReportValidation","receipt":receipt,"viewer":v,
            "index":count,"valid":valid,"record":record.ok()}));
        let refs=d::Receipt{generation:d::Ref{role:format!("v{v}"),seq:wire+1},read:receipt,validation};
        let result=controller::report(&gate,v,wire,obj.object_id,&bytes,read,refs).await;
        link.attested();
        result?;
        count+=1;
    }
    ensure!(groups.next().await?.is_none(),"second report stream");
    link.event(json!({"kind":"report_suffix","received":count,"expected":link.i2_count()}));
    link.drained(link.report_alias())?;
    Ok(())
}

type Outputs=Arc<Mutex<BTreeMap<u8,Output>>>;
pub(super) async fn upload(link:Arc<Link>,rx:TrackReader,hub:Arc<Mutex<d::Fanout>>,mut driver:Option<TickDriver>,
    outputs:Outputs,sink:d::Sink,tier:u8)->Result<()>{
    let mut children=tokio::task::JoinSet::new();
    let mut permits=BTreeMap::new();
    let mut result=async{
        let mut groups=match rx.mode().await{
            Ok(TrackReaderMode::Subgroups(g))=>g,
            Err(moq_transport::serve::ServeError::Done)=>return Ok(()),
            _=>anyhow::bail!("upload mode"),
        };
        while let Some(mut group)=groups.next().await?{
            if let Some(driver)=driver.as_mut(){
                let mut upstream=None;
                while let Some(mut obj)=group.next().await?{
                    let bytes=obj.read().await?.context("tick")?;
                    let (stream,wire,at)=link.read_stamp(&obj)?;
                    upstream=Some(stream);
                    let complete=completion(&link,&sink,stream,wire,at);
                    let read=d::Read{work:json!({"session":link.session,"job":[1,0,wire]}),stream,complete,complete_us:at};
                    let tick=driver.tick(wire as usize,bytes,wire,obj.object_id,read,|v,j,b|{
                        let target=outputs.lock().unwrap().get(&v).cloned().ok_or("viewer output")?;
                        let result=target.lock().unwrap().tick(j,b);
                        result
                    });
                    link.attested();
                    tick?;
                }
                // Propagate the source FIN only after forwarding the entire
                // received FIFO. Pending writes still run to the normal D fence.
                if upstream.is_some_and(|stream|link.tick_finished(stream)){
                    for out in outputs.lock().unwrap().values(){out.lock().unwrap().finish_tick();}
                }
            }else{
                let (l,h,sink)=(link.clone(),hub.clone(),sink.clone());
                let key=(group.group_id as usize,tier);
                // Independent groups prevent a partial body from blocking
                // following pictures. Their raw readers own the assembly.
                let permit=link.task_permit("visual")?;
                let child=children.spawn(async move{
                    let mut obj=group.next().await?.context("visual")?;
                    let bytes=match obj.read().await{
                        Ok(Some(b)) if b.len()==obj.size=>b,
                        _=>{
                            let proof=sink.record(sink.now(),json!({"kind":"IngressReset","session":l.session,"key":key}));
                            return checked(h.lock().unwrap().reset(key,proof))
                        }
                    };
                    let (stream,wire,at)=l.read_stamp(&obj)?;
                    let complete=completion(&l,&sink,stream,wire,at);
                    let read=d::Read{work:json!({"session":l.session,"job":[2*tier+1,key.0,wire]}),stream,complete,complete_us:at};
                    let serving=l.sub_destination();
                    if let Some(port)=&serving{port.sub_publish(key,sub::Publish::Complete(bytes.clone()))?;}
                    let result=checked(h.lock().unwrap().visual(key,bytes,wire,obj.object_id,read));
                    l.attested();
                    result?;

                    Ok::<_,anyhow::Error>(())
                });
                permits.insert(child.id(),permit);
                while let Some(r)=children.try_join_next_with_id(){
                    let (id,result)=r?;
                    permits.remove(&id);
                    result?;
                }
            }
        }
        Ok::<_,anyhow::Error>(())
    }.await;
    while let Some(r)=children.join_next_with_id().await{
        permits.remove(&match &r{Ok((id,_))=>*id,Err(e)=>e.id()});
        retain(&mut result,r.context("visual task").and_then(|(_,r)|r));
    }
    if let Some(driver)=driver{retain(&mut result,driver.finish().await);}
    retain(&mut result,link.drained(2*tier as u64+1).map_err(Into::into));
    result
}
