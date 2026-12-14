"""A sealed synthetic pressure ledger, generated without opening sockets."""
from i1.common import encode, decode, digest, tick_size, g, u
from i1.launch import immutable
from i1.plan import create
from i1.records import Recorder
from i1.schema import ports
from i1.evidence import IO, CONTROL, framing

RUN="000000000000001a"
T=30000000
D=T+7000000
WAYS=ports("pressure","step")


def var(n):
    return bytes([n]) if n<64 else (n+16384).to_bytes(2,"big")


def string(s):
    return var(len(s))+s.encode()


def track(a):
    if a==66:
        return "view.v0"
    return "tick" if a==0 else f"pc.t{(a//2-1)//2}."+("base" if a%4==2 else "enh")


def control(a,op,count):
    body=var(a)
    if op in (3,29):
        body+=var(3)+string("i1")+string(RUN)+string("reports" if a==66 else "media")+string(track(a))
    if op in (4,29):
        body+=var(a)
    done=None
    if op==11:
        body+=var(2)+var(count)+var(0)
        done=[a,count,2]
    else:
        body+=bytes([1,16,1])
    wire=var(op)+len(body).to_bytes(2,"big")+body
    return dict(name=CONTROL[op],encodable=True,hex=wire.hex(),done=done)


def fixture(root,damage=None):
    plan,master=create(root,26,T-20000000,"I1-LITE","pressure",1,[],"pressure","step")
    d=root/RUN
    (root/"archive").mkdir()
    plan.archive_after_exit(root/"archive")
    raw=encode({})
    (d/"build.json").write_bytes(raw)
    slot=dict(slot="pressure",attempt=1,run=RUN,label="EXPLORATORY",pin=digest(raw))
    immutable(root/"pressure-try-1.json",slot)
    immutable(d/"manifest.json",dict(**slot,argv=[],t0=T,start=T-20000000,master=master))
    immutable(d/"processes.json",dict(starts={r:1 for r in WAYS},exits={r:0 for r in WAYS},error=None))
    immutable(d/"classification.json",dict(label="ran",run=RUN))
    (d/"go").write_text(RUN)
    log=Recorder(d/"launcher",RUN,"launcher")
    log.put(T-3000000,"ready","launcher",roles=["relay","v0"])
    log.put(T-2000000,"go","launcher",run=RUN)
    log.close(D+100,{})
    if damage=="launcher":
        (d/"launcher").rename(d/"missing-launcher")
    logs={role:Recorder(d/role,RUN,role) for role in ("relay","v0")}
    def put(role,at,kind,**x):
        assert logs[role].put(at,kind,role,connection=1,session=1,peer=47805,**x),kind
    through=dict(readers=0,aliases=0,validations=0)
    cursor={role:0 for role in logs}
    def publish(src,dst,stamp,length):
        before=cursor[src]
        put(src,stamp,"control_offer",cursor=before,length=length)
        put(src,stamp,"control_progress",cursor=before,offered=length,accepted=length)
        put(dst,stamp,"input_span",cursor=before,read=length,stream=None)
        cursor[src]+=length
    def controls(src,dst,stamp,a,op,count=0):
        msg=control(a,op,count)
        for stage in ("enqueue","dequeue","encoded"):
            put(src,stamp,"control",stage=stage,**msg)
        publish(src,dst,stamp,len(msg["hex"])//2)
        put(dst,stamp,"control",stage="decoded",**msg)
    for role in logs:
        files=plan.documents[role+".json"]
        put(role,5,"bootstrap",count=1,clock="CLOCK_MONOTONIC",workers=2,start=1,opened=2,read=3,parsed=4,hash=digest(files))
        put(role,6,"socket_arm",requested=4194304,buffers=[8388608]*2,port=WAYS[role],drops=0,inode=1)
        put(role,7,"connection",cc="cubic" if role=="relay" else "bbr",protocol="moqt-16",path="/",
            remote="127.0.0.1:47805",timeouts=0,limiter=False,mapping="moqt-v2")
        put(role,8,"limits",local=100,peer_limit=100)
        put(role,8,"control_priority",installed=2147483647)
        for side in ("client","server"):
            for stage in (("encode_start","encoded") if (side=="server")==(role=="relay") else ("decoded",)):
                put(role,9,"setup",side=side,stage=stage,priority=2147483647,limit=100)
        for work in sorted(IO):
            put(role,10,"io_start",work=work)
    for src,dst in (("relay","v0"),("v0","relay")):
        publish(src,dst,11,7)
    for a in range(0,68,2):
        put("v0",12,"allocate",id=a)
        controls("v0","relay",12,a,29 if a==66 else 3)
        controls("relay","v0",12,a,30 if a==66 else 4)
        for role in logs:
            put(role,12,"bind",id=a,report=a==66,track=track(a),inc=a+1,
                namespace="/i1/"+RUN+("/reports" if a==66 else "/media"),**{"in":(role=="relay")==(a==66)})
    masks=decode(plan.documents["truth.json"])["masks"][0]
    for role in logs:
        put(role,13,"ready",sessions=1)
        put(role,T-1000000,"armed",t0=T)
    for src,dst,alias,sid,kind,count,schedule in (("relay","v0",0,7,"tick",360,u),("v0","relay",66,6,"report",120,g)):
        offset=0
        poll=1
        traffic=[[0,0,0] for _ in range(3)]
        def stats(t,fence):
            put(src,t,"stats",inventory=fence,actual=t,scheduled=t,pending=[[0]*5]*3,
                cumulative=[0]*16,delta=[0]*16,cwnd=100,a6=[16384]*4,missed=0,lost=0,duplicate=False)
            put(src,t,"writer_interval",actual=t,classes=traffic)
            for i in range(3):
                traffic[i]=[0,0,0]
        slot=T
        for j in range(count):
            t=T+schedule(j)
            while slot<=t:
                stats(slot,False)
                slot+=10000
            size=32 if alias else tick_size(j)
            job=[alias,0,j]
            if alias:
                put(src,t,"report_sample",ordinal=j,sample=t,generation=t)
            put(src,t,"generator",job=job,skipped=False)
            put(src,t+1,"offer",job=job,n=size,**{"class":kind})
            info=dict(alias=alias,group=0,stream=sid)
            if not j:
                put(src,t+2,"open",**info)
                put(src,t+2,"poll",**info,object=j,stage="Open",poll=1,offered=1,accepted=1,
                    start=t+2,end=t+2,result="positive",cursor=0,**{"class":kind})
                put(src,t+2,"quinn_branch",seq=1,event=[t+2,0,1,1,0,16384,int(not alias),0])
                put(src,t+2,"quinn_branch",seq=2,event=[t+2,1,1,1,1,16384,int(not alias),0])
                put(src,t+2,"priority",stream=sid,wire=0,permit=False,expiry=False,installed=255)
                put(dst,t+3,"raw_accept",stream=sid)
                put(dst,t+3,"prefix_read",stream=sid)
                put(dst,t+3,"lookup",inc=alias+1,**info)
            start=offset
            seq=poll+1
            for stage,n in ([("Prefix",3)] if j==0 else [])+[("Framing",framing((1,*job),size)),("Application",size)]:
                poll+=1
                put(src,t+4,"poll",**info,object=j,stage=stage,poll=poll,offered=n,accepted=n,
                    start=t+4,end=t+4,result="positive",live=True,cursor=offset,**{"class":kind})
                offset+=n
                tr=traffic[2 if alias else 1]
                tr[0]+=1
                tr[2]+=n
            put(src,t+5,"handoff",stream=sid,object=j,length=size,priority=255)
            put(src,t+5,"poll_totals",**info,object=j,data=dict(calls=poll-seq+1,positive=poll-seq+1,
                bytes=offset-start,pending=0,errors=0,crossings=0,wait_us=0,first=[seq,t+4,t+4],last=[poll,t+4,t+4]))
            put(dst,t+6,"input_span",stream=sid,cursor=start,read=offset-start)
            put(dst,t+6,"header",**info,object=j,length=size,priority=0)
            put(dst,t+7,"payload",stream=sid,object=j,bytes=size,remaining=0)
            put(dst,t+7,"receipt",stream=sid,object=j,read=t+7)
            if alias:
                rec=dict(viewer=0,j=j,run=26,mask=masks[j],sample_us=t,generation_us=t,read_us=t+7)
                put(dst,t+9,"report",stream=sid,record=rec,commit=dict(commit_us=t+8,record=rec,seq=j+1))
            else:
                put(dst,t+9,"attestation",stream=sid,object=j,gen=t,read=t+7,error=None)
        put(src,t+10,"fin",stream=sid,cursor=offset,ok=True)
        put(src,t+11,"stopped",stream=sid,status="ack")
        put(src,t+11,"quinn_branch",seq=3,event=[t+10,0,4,sid,2,16384,1,0])
        put(dst,t+12,"rx_terminal",stream=sid,error=None)
        put(dst,t+12,"rx_end",stream=sid)
        while slot<D:
            stats(slot,False)
            slot+=10000
        stats(D,True)
    for i in range(30,120):
        for tile in range(1,11):
            job=[2*tile,i,0]
            put("relay",T+g(i),"generator",job=job,skipped=False)
            put("relay",T+g(i),"offer",job=job,n=16416,**{"class":"visual"})
            put("relay",T+g(i),"abandon",job=job,bytes=16416)
    for a in range(0,68,2):
        src,dst=("v0","relay") if a==66 else ("relay","v0")
        count=int(a in (0,66))
        put(src,D+1,"fence",alias=a,count=count)
        controls(src,dst,D+1,a,11,count)
        if a==66:
            put(dst,D+2,"report_suffix",received=120,expected=120,done=[1,2])
        for stage in ("producer_close","drained","join","retire"):
            put(dst,D+2,stage,id=a,fence=True)
    for role,log in logs.items():
        peer="relay" if role=="v0" else "v0"
        put(role,D+3,"input_span",cursor=cursor[peer],read=None,stream=None,buffered=0,read_at=D+3,error=False)
        put(role,D+3,"control_eof",cursor=cursor[peer],buffered=0,read_at=D+3)
        for work in sorted(IO):
            put(role,D+3,"io_end",work=work)
        put(role,D+4,"observer_join",active=0,failed=False)
        put(role,D+4,"io_stopped",active=0)
        n=120 if role=="relay" else 360
        put(role,D+5,"receiver_inventory",clock="CLOCK_MONOTONIC",since=1,through=D+5,**through,reads=n,attested=n)
        put(role,D+6,"connection_end",closed=True)
        put(role,D+7,"quiescent")
        for seq,phase in enumerate(("D","final")):
            put(role,D+seq*8,"socket_counts",phase=phase,port=47805,inode=1,drops=0,truncated=0,
                errors=0,overflow=False,failed=[0,0],post=[0,0],stopped=bool(seq),sequence=seq,
                sent=[0,0],read=[0,0],unread=[0,0])
        assert log.close(D+10,through)["lost"]==0
    # An inert zero-service link exercises the real file reader. No pressure
    # claim is possible. Nothing here models UDP delivery or measured timing.
    from i1.lite import a6
    _,link,_=a6()
    cfg=link.config(T,WAYS["relay"],WAYS["proxy"],WAYS["v0"],link.LOW,[])
    immutable(d/"link-config.json",cfg)
    immutable(d/"schedule.json",[])
    with (d/"link.jsonl").open("xb") as journal:
        for direction in ("down","up"):
            stats={prefix+unit:0 for prefix in ("in_","out_","queue_dropped_") for unit in ("bytes","datagrams")}
            stats.update(sent_bytes_per_100ms={},max_datagram=0,max_queue_bytes=0,max_busy_gap_us=0)
            if damage=="total" and direction=="down":
                stats["in_bytes"]=1
            journal.write(encode(dict(steps_planned_applied_bps_backlog=[],start_us=T-1,t0_us=T,direction=direction,
                delay_us=link.DELAY,queue_bound=link.LIMIT,bucket_bytes=link.BUCKET,initial_bps=link.LOW,
                receive_requested=4194304,receive_readback=8388608,stats=stats)))
    if damage!="missing":
        (d/"link.timing.jsonl").touch()
