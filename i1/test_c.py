"""Synthetic negative evidence only. All times virtual. All artifacts ephemeral."""
import sys
from pathlib import Path
from tempfile import TemporaryDirectory
from collections import Counter
import unittest,copy,json,subprocess,os
from i1.plan import truth,opportunities,read_table
from i1.native_gate import gates
from i1.common import now
from i1 import test_build
from i1.test_build import T,D,RUN
from i1.test_fix import role_log
from i1.checker import attempt,Issues,progress,REQUIRED
from i1.common import decode,g,u,tick_size
from i1.launch import immutable,Interlock
from i1.plan import create
from i1.records import Recorder,replay
from i1.native import Native
from i1.replay import expected_snapshot
from i1 import reductions as rd
from i1.evidence import IO
from i1.schema import Context
def launch(mode):
    with TemporaryDirectory() as tmp:
        p,pin=create(Path(tmp),26,0,"B","pressure",1,[],"pressure","step")
        root=p.context.directory
        lock=Interlock(p.context,pin,lambda:100)
        lock.withhold()
        rows=[(0,"begin",dict(manifest=pin)),(0,"sample",dict(slip=0,rss_B=1,cpu_us=0,load_milli=0,output_B=0))]
        for k,role in enumerate(lock.roles):
            rows.append((1,"spawn",dict(role=role,pid=100+k)))
            immutable(root/(role+".closed"),dict(role=role,at=10,run=RUN,released=False,generated=0,
                cause="bind" if mode!="wrong-cause" else "policy error"))
        rows.append((20,"stop",dict(error="bind")))
        for role in lock.roles:
            rows.append((40,"exit",dict(role=role,status=-9 if mode=="signal" else 0,forced=mode=="forced",cpu_us=0,rss_B=1)))
        seal=role_log(root,"launcher",rows,101,{"children":0})
        immutable(root/"attempt.json",dict(run=RUN,slot="pressure",series="B",attempt=1,unjoined=0,
          failure=[] if mode=="bad-type" else "bind",published=False,withheld=True,launcher_chain=seal["chain"]))
        if mode=="watchdog":
            role_log(root,"proxy",[(30,"socket",dict(drops=2,truncated=True))],101,{})
        if mode=="wrong-config":
            role_log(root,"relay",[(30,"connection",dict(peer=47805,session=17,connection=1,cc="bbr",
                protocol="moqt-16",path="/",mapping="moqt-v2",timeouts=0,limiter=False))],101,{})
        if mode=="bad-media":
            role_log(root,"relay",[(30,"generator",dict(job=[0,0,0],peer=47805,session=17,connection=1,skipped=False))],101,{})
        inv,_=attempt(p,pin)
        return inv["verdict"],inv["relaunch"],inv["issues"][:4]
def coverage(mode):
    a=test_build.NativeBindings()
    a.setUp()
    n=Native(a.ctx,a.ledger)
    with TemporaryDirectory() as d:
        p=Path(d)
        rows=[]
        def emit(dt,kind,**data):
            rows.append((T+dt,kind,dict(data,peer=47805,connection=1,session=12)))
        emit(-600,"connection",mapping="moqt-v2",cc="bbr",protocol="moqt-16",path="/",limiter=False,timeouts=0)
        emit(-590,"limits",local=100,peer_limit=100)
        for w in sorted(IO):emit(-580,"io_start",work=w)
        for x in a.events["v0"]:
            if x["kind"]=="bind":
                rows.append((T-570,"bind",{k:v for k,v in x.items() if k not in ("kind","at")}))
        for w in sorted(IO):emit(-560 if mode=="early" else 7000002,"io_end",work=w,cancelled=True)
        emit(-550 if mode=="early" else 7000003,"io_stopped",active=0)
        if mode=="broken":
            emit(7000004,"receipt",object=0,stream=3,read=T+10)
        for i in range(0,66,2):
            emit(7000005,"producer_close",id=i,fence=True)
            for k in ("drained","join","retire"):emit(7000006,k,id=i)
        emit(7000007,"receiver_inventory",since=T-600,through=T+7000007,clock="CLOCK_MONOTONIC",readers=0,
             validations=0,aliases=0,reads=0,attested=0)
        role_log(p,"v0",rows,T+7000008,dict(readers=0,validations=0,aliases=0))
        n.load(p/"v0","v0")
        n.reconcile()
        return sorted(n.coverage),Counter(r["D"] for r in n.materialize() if r["receiver"]=="v0"),n.faults,n.gaps[:3]
def raw(case):
    a=test_build.NativeBindings()
    a.setUp()
    tx,rx=a.events["relay"],a.events["v0"]
    if case=="future-write":
        for e in tx[6:]:
            e["at"]+=100000
            if e["kind"]=="poll":
                e["start"]+=100000
                e["end"]+=100000
            if e["kind"]=="quinn_branch" and e["seq"]==2:e["event"][0]+=100000
    if case=="priority-after-fin":
        tx.insert(-1,dict(kind="priority",at=T+10,connection=1,peer=47805,session=17,stream=3,
                         wire=0,installed=255,expiry=False,permit=False))
    if case=="early-rx-end":
        rx.insert(3,rx.pop(8))
        rx[3]["at"]=T+3
    if case=="unexpected-media":
        tx.append(dict(kind="poll",at=T+11,connection=1,peer=47805,session=17,alias=0,group=0,object=8888,
           stage="Application",start=T+11,end=T+11,cursor=220,stream=3,result="positive",offered=10,accepted=10,poll=10))
    if case=="impossible-wait":
        tx[6]["wait"]=T+900
    if case=="invalid":
        rx[7]["error"]="bad_filler"
    n=a.replay()
    m=next(x for x in n.materialize() if x["key"]==(1,0,0,0))
    return m["D"],m.get("first_app"),m.get("read"),n.faults,sorted(set(str(g[-1]) for g in n.gaps))
def leak(mode):
    with TemporaryDirectory() as tmp:
        p,pin=create(Path(tmp),26,0,"B","life",1,[],"lifecycle","direct")
        n=Native(p.context,decode(p.documents["opportunities.json"]))
        o=n.occupied[0,1]
        snap=expected_snapshot(T,26,0,1,o,{},{},T+g(1)+5,11,0)
        t=next(k for k in range(1,33) if o>>((k-1)//2)&1 and k not in snap["layers"])
        snap["eligible"]=[0]*14
        if mode=="missing-seq":del snap["seq"]
        if mode=="missing-reason":del snap["reason"]
        if mode=="wrong-layer":snap["layers"].append(t)
        base=dict(peer=47802,session=1,connection=1)
        obj=n.objects[1,2*t,1,0]
        f=snap["freeze"]
        rows=[(f,"snapshot",dict(data=snap)),
          (f+1,"bind",dict(base,id=2*t,inc=1,report=False,track=obj["track"],namespace=f"/i1/{RUN}/media",**{"in":False})),
          (f+2,"open",dict(base,alias=2*t,group=1,stream=3))]
        role_log(p.context.directory,"relay",rows,T+4000001,{})
        inv,st=attempt(p,pin)
        return "alias",2*t,inv["verdict"],st.faults[:4]
def window():
    samples=[(i,i,1,True) for i in range(2000000,3000000,10000)]
    def stream():
        return dict(connection=1,end=7000000,writer_through=7000000,covered=True,receipts={},
                    polls=[(0,2000001,2000001,0,1,0,False)],reason="error")
    out,ok=rd.pressure_seconds(samples,[],[(2000001,100)],[(2000000,1615000)],stream(),stream())
    return ok,out[2]["report"]["accepted_B"],out[2]["report"]["reason"]
def proxy(case):
    with TemporaryDirectory() as d:
        p=Path(d)/RUN
        p.mkdir()
        ctx=Context("pressure","step",RUN,T,p)
        seq=[(0,"datagram","up","input",[1,4097 if case=="oversize" else 60]),(40000 if case=="late" else 10000,"datagram","up","send",1)]
        if case=="idle":seq=[(0,"wake","down","poll",T+10000),(30001,"wake","down","timer",None)]
        if case=="unsent":seq=[(0,"datagram","down","send",1)]
        role_log(p,"proxy",[(T+t,k,dict(direction=d,action=a,data=x)) for t,k,d,a,x in seq],T+7000000,{"queues":0})
        issues=Issues()
        o=rd.link_inventory(ctx,issues)
        return issues.rows,o.get("up"),o.get("idle")
def seal():
    with TemporaryDirectory() as d:
        p=Path(d)
        role_log(p,"relay",[(D+100,"rx_terminal",dict(stream=3)),(D+200,"rx_end",dict(stream=3))],D,{})
        return replay(p/"relay",RUN,"relay",lambda e:None)["through"]
def state():
    a=test_build.NativeBindings()
    a.setUp()
    return Native(a.ctx,a.ledger)
def do(n,role,seq,t,k,**x):
    data=dict(peer=47805,session=17 if role=="relay" else 12,connection=1,**x)
    row=[seq,T+t,k,role,data]
    n.evidence.take(role,row)
    n.read(role,row)
def tied(mode):
    with TemporaryDirectory() as tmp:
        p,pin=create(Path(tmp),26,0,"B","life",1,[],"lifecycle","direct")

        n=Native(p.context,decode(p.documents["opportunities.json"]))
        v,i=0,0
        snap=expected_snapshot(T,26,v,i,n.occupied[v,i],{},{},T+5,1,0)
        n.snapshots[v,i]=snap
        t=snap["layers"][0]
        key=1,2*t,0,0
        n.joins[v,i]=dict(freeze=T+5,activation=T+6,anchor=T+6,closed=False,version_seq=1)
        n.marks[0,1,0,0].update(validated=T+6,read=T+6)
        n.marks[0,2*t+1,0,0].update(validated=T+7,read=T+7)
        n.evidence.inputs[v,(0,0)]=(T+6,2)
        n.evidence.inputs[v,(0,t)]=(T+7,3)
        n.evidence.disconnect[v]=T+8
        seq=(4,5) if mode in ("control","forged") else (5,4)
        n.evidence.gate_sequence=[(v,seq[0],T+8,"gate_poll"),(v,seq[1],T+8,"disconnect")]
        n.evidence.physical[key]=[("Open",T+8,T+8,0,1)]
        n.evidence.gate_polls[key]=n.evidence.physical[key].copy()
        n.marks[key].update(offered=T+7,opened=T+8)
        n.dispositions[key]=dict(selected=True,admit=T+7,earliest=T+7,open=T+8,job_releases=1,
            job_release_at=T+8,job_release_seq=seq[1],cancel=T+8,valid=T+7,complete=T+7,first_app=None,handoff=None,
            at_d=dict(cursor=0,opened=True,result="admit" if "forged" in mode else "cancel_write"))
        gates(n)
        return [r[-1] for r in n.faults if r[1]==key]
def trace():
    masks=",".join(map(str,truth()[1][0]))
    raw=subprocess.check_output(["cargo","test","--locked","--offline","--features","i1","-p","moq-transport","--lib","live_dual_role_and_ranges","--","--nocapture"],env=dict(os.environ,I1_FIX_MASKS=masks),text=True,timeout=300)
    rows={"relay":[],"v0":[]}
    for line in raw.splitlines():
        if line.startswith("I1_ROW "):
            _,role,doc=line.split(" ",2)
            rows[role].append(json.loads(doc))
    return rows
def captured(test,rows):
    with TemporaryDirectory() as tmp:
        ctx=Context("smoke","direct",RUN,T,Path(tmp)/RUN)
        ctx.directory.mkdir()
        n=Native(ctx,opportunities(ctx,read_table(),10))
        events=copy.deepcopy(rows)
        tx=events["v0"]
        rx=events["relay"]
        def first(data,kind,**attrs):
            return next(j for j,x in enumerate(data) if x["kind"]==kind and all(x[k]==v for k,v in attrs.items()))
        if test=="late-priority":
            e=tx.pop(first(tx,"priority"))
            tx.append(e)
        if test=="allocate-after-encode":
            e=tx.pop(first(tx,"allocate",id=66))
            tx.append(e)
        if test=="encode-before-enqueue":
            e=tx.pop(first(tx,"control",stage="encoded",name="Publish"))
            tx.insert(first(tx,"control",stage="enqueue",name="Publish"),e)
        if test=="future-wait":
            tx[first(tx,"poll",stage="Application")]["wait"]=D+1
        if test=="fake-wait-us":
            tx[first(tx,"poll_totals")]["data"]["wait_us"]=D+1
        if test=="no-receive-control":

            rx[:]=[r for r in rx if r["kind"]!="input_span" or r["stream"] is not None]
        if test=="expired":
            from i1.evidence import message
            changed=0
            for e in tx+rx:
                if e["kind"]=="control" and e["name"]=="PublishDone":
                    b=bytearray.fromhex(e["hex"])
                    assert b[5]==2 and e["done"]==[66,1,2]
                    b[5]=5
                    e["hex"]=b.hex()
                    e["done"][2]=5
                    assert message(e,RUN,1)[:2]==(11,66)
                    changed+=1
                if e["kind"]=="report_suffix":e["done"]=[1,5]
            assert changed==4
        if test=="false-peer":
            tx[first(tx,"connection")]["remote"]="127.0.0.1:1"
        if test=="no-stats-D":
            for e in tx:
                if e["kind"]=="stats":e["pending"]=[[0,123456789,0,123456789,999999]]*3
        if test=="error-instead-of-ack":
            tx[first(tx,"stopped")]["status"]="NO_SUCH_CODE"
        if test=="no-commit":
            rx[first(rx,"report")]["commit"]=None
        if test=="end-before-body":
            e=rx.pop(first(rx,"rx_end"))
            rx.insert(first(rx,"payload"),e)
        if test=="invented-extra-uni":
            e=copy.deepcopy(next(e for e in tx if e["kind"]=="quinn_branch" and e["event"][2]==1 and e["event"][1]!=0))
            old=[e2 for e2 in tx if e2["kind"]=="quinn_branch"]
            idx=max(a["event"][4]+1 for a in old if a["event"][2]==1 and a["event"][3]==1)
            e["seq"]=len(old)+1
            e["event"]=[35000000,0,1,1,idx,16384,0,0]
            tx.append(e)
            tx.append(dict(e,seq=e["seq"]+1,event=[35000000,0,4,4*idx+2,idx+1,16384,idx,1]))
        for role,peer in [("relay","v0"),("v0","relay")]:
            n.port[peer]=events[role][0]["peer"]
            batches=[(e.pop("at"),e.pop("kind"),e) for e in events[role]]
            role_log(ctx.directory,role,batches,D,{})
            n.load(ctx.directory/role,role)
        n.evidence.audit()
        valid=sum(1 for r in n.materialize() if r["key"][:2]==(1,66) and r["D"]=="valid")
        return valid,Counter(x[-1] for x in n.faults),Counter(x[-1] for x in n.gaps),Counter(x[-1] for x in n.terminal)


class ReviewC(unittest.TestCase):
    def test_N01(self):
        self.assertEqual(launch("control")[1],1)
        for case in ("wrong-cause","watchdog","bad-type","wrong-config","bad-media","signal","forced"):
            with self.subTest(case=case):
                try:
                    v,retry,issues=launch(case)
                except TypeError as exc:
                    self.fail(str(exc))
                self.assertEqual(retry,0)
                if case=="watchdog":
                    self.assertEqual(v,"FAULT")

    def test_N02(self):
        for case in ("control","early","broken"):
            with self.subTest(case=case):
                _,counts,_,_=coverage(case)
                label="not_observed_by_cutoff" if case=="control" else "unknown"
                self.assertEqual(counts,{label:1260})

    def test_N03(self):
        self.assertEqual(raw("control")[3],[])
        for case,reason in [("future-write","read before write"),("priority-after-fin","priority order"),
                            ("unexpected-media","unexpected poll"),("impossible-wait","poll wait"),
                            ("invalid","invalid content"),("early-rx-end","wire order")]:
            with self.subTest(case=case):
                status,_,_,faults,gaps=raw(case)
                self.assertIn(reason,[x[-1] for x in faults])
                if case=="future-write":self.assertEqual(status,"valid")

    def test_N04(self):
        for mode in ("control","missing-seq","missing-reason","wrong-layer"):
            with self.subTest(mode=mode):
                self.assertIn("suppression leak",[x[-1] for x in leak(mode)[3]])

    def test_N05(self):
        self.assertFalse(window()[0])

    def test_N07(self):
        a=rd.carrier([((1,1),1,1200,None,"sent")],[((2,1),1200,None,True,False)],(1,0),(1,0),(1,2),(3,1),[])
        self.assertEqual(a["delayed_B"],1200)

    def test_N08(self):
        self.assertRaises(ValueError,rd.proxy_replay,[(0,1,"poll",1000),(2000,2,"timer",None),(1000,3,"edge",66000000)],[(1000,66000000)])

    def test_N09(self):
        self.assertRaises(ValueError,rd.proxy_replay,[(0,1,"reverse_input",(1,4097)),(10000,2,"reverse_send",1)],[])

    def test_N10(self):
        self.assertRaises(ValueError,rd.proxy_replay,[(0,1,"reverse_input",(1,64)),(40000,2,"reverse_send",1)],[])

    def test_N11(self):
        for case in ("oversize","late","unsent"):
            with self.subTest(case=case):
                self.assertIn("fault",[x[2] for x in proxy(case)[0]])
        self.assertEqual(proxy("idle")[2],rd.tails([20001]))

    def test_N12(self):
        self.assertRaisesRegex(ValueError,"settlement",seal)

    def test_N13(self):
        rows=trace()
        valid,faults,gaps,_=captured("control",rows)
        self.assertEqual((valid,faults),(420,{}))
        for case in ["late-priority","allocate-after-encode","encode-before-enqueue","future-wait","fake-wait-us",
                     "no-receive-control","false-peer","no-stats-D","error-instead-of-ack","end-before-body",
                     "invented-extra-uni","expired","no-commit"]:
            with self.subTest(case=case):
                n,f,g,t=captured(case,rows)
                if case=="no-commit":
                    self.assertEqual((n,f,g["missing commit"]),(420,{},1))
                else:
                    reason={"late-priority":"priority order","allocate-after-encode":"enqueue before allocation",
                        "encode-before-enqueue":"control order","future-wait":"poll wait","fake-wait-us":"wait duration",
                        "no-receive-control":"control receive spans","false-peer":"peer tuple",
                        "no-stats-D":"pending inventory","error-instead-of-ack":"STOP status",
                        "end-before-body":"wire order","invented-extra-uni":"unattributed infrastructure open",
                        "expired":"expired"}[case]
                    self.assertIn(reason,f+(g-gaps))

    def test_N18(self):

        n=state()
        for i in range(100):
            offset=2000000+10000*i
            do(n,"relay",2*i+1,offset,"stats",scheduled=T+offset,actual=T+offset,inventory=False,
               pending=[[0,123456789,0,123456789,999999],[0]*5,[0]*5],a6=[16384]*4+[0,0],lost=0,duplicate=False,
               missed=0,delta=[0]*16,cumulative=[0]*16,cwnd=123)
            do(n,"relay",2*i+2,offset,"writer_interval",actual=T+offset,classes=[[0]*3]*3)
        windows,ex=n.evidence.pressure(dict(queue=[(2000000,1)],serviced=[(2000000,1615000)]))
        self.assertTrue(n.faults)
        self.assertFalse(windows[2]["stats"]["pressure"])
        self.assertEqual(windows[2]["label"],"offered load, saturation or exposure unverified")

    def test_N19(self):
        for mode in ("io-error","child","raw","aborted-name"):
            with self.subTest(mode=mode):
                n=state()
                if mode=="io-error":
                    do(n,"relay",1,0,"io_start",work="uni")
                    do(n,"relay",2,1,"io_end",work="uni",error="role violation")
                if mode=="child":do(n,"relay",1,1,"child_terminal",error="invalid content")
                if mode=="raw":
                    do(n,"relay",1,0,"raw_accept",stream=6)
                    do(n,"relay",2,1,"rx_terminal",stream=6,error="role violation")
                    do(n,"relay",3,2,"rx_end",stream=6)
                if mode=="aborted-name":
                    do(n,"relay",1,0,"task_start",id=1,after=1,work="reports")
                    do(n,"relay",2,1,"task_end",id=1,after=0,result="aborted")
                n.reconcile()
                self.assertTrue(n.faults if mode!="aborted-name" else "aborted child" in [x[-1] for x in n.gaps])

    def test_N20(self):
        for mode in ("earlier-same-rate","oversize-down","timer-early","idle","late-first","early-first"):
            with TemporaryDirectory() as d:
                p=Path(d)/RUN
                p.mkdir()
                ctx=Context("pressure","step",RUN,T,p)
                seq=[(0,"wake","poll",T+10000),(30001,"wake","timer",None)]
                if mode=="earlier-same-rate":seq=[(0,"wake","poll",T+10000),(30001,"wake","early",None)]
                if mode=="oversize-down":seq=[(0,"datagram","input",[0,4097,False])]
                if mode=="timer-early":seq=[(0,"wake","poll",T+10000),(9999,"wake","timer",None)]
                if mode in ("late-first","early-first"):
                    dt=40000 if mode=="late-first" else 9999
                    seq=[(0,"datagram","input",[0,1200,False]),(0,"wake","service",0),(dt,"datagram","send",0)]
                role_log(p,"proxy",[(T+t,k,dict(direction="down",action=a,data=x)) for t,k,a,x in seq],T+7000000,{"queues":0})
                issues=Issues()
                o=rd.link_inventory(ctx,issues)
                with self.subTest(mode=mode):
                    if mode=="idle":self.assertEqual(o.get("idle"),rd.tails([20001]))
                    elif mode=="earlier-same-rate":self.assertEqual(o.get("idle"),rd.tails([]))
                    else:self.assertIn("fault",[x[2] for x in issues.rows])

    def test_N22(self):
        self.assertEqual(tied("control"),[])
        for case,reason in [("cancel_then_poll","poll after cancellation"),("forged","D result")]:
            with self.subTest(case=case):self.assertIn(reason,tied(case))

    def test_clock(self):
        start=now()
        output=subprocess.check_output(["cargo","test","--locked","--offline","--features","i1","-p",
            "moq-transport","--lib","host_epoch","--","--nocapture"],text=True)
        end=now()
        stamp=int(output.split("I1_CLOCK ")[1].split()[0])
        self.assertLessEqual(start,stamp)
        self.assertLessEqual(stamp,end)
