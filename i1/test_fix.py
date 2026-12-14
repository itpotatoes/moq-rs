"""Offline replay and loopback handler regressions. No role executable or media series."""
from pathlib import Path
import unittest
from tempfile import TemporaryDirectory
from collections import Counter

from i1 import test_build
from i1.test_build import RUN, T, D, FOCUS
from i1.checker import adjudicate, attempt, Issues, progress
from i1.launch import Interlock, bindings, immutable, publication
from i1.records import Recorder, replay, worksheet
from i1 import reductions as rd
from i1.plan import create, read_table, opportunities, truth
from i1.schema import Context
from i1.native import Native
from i1.common import g, u, tick_size
from i1.replay import expected_snapshot
from i1.accounting import Spans, resources

def scoped(mode):
    with TemporaryDirectory() as tmp:
        path=Path(tmp)
        a=Recorder(path/"launcher",RUN,"launcher")
        assert a.put(T-2000000,"ready","launcher",generation=1)
        assert a.put(T-1500000,"interlock","launcher",published=True,generation=1)
        a.close(D+2,{})
        a=Recorder(path/"relay",RUN,"relay")
        assert a.put(T-100,"installed","relay",mapping="moqt-v2",expiry=None,grant=16384)
        assert a.put(T+1,"freeze","relay",index=0,cutoff=T,winner=None,closed=False)
        assert a.put(D,"telemetry","relay",cwnd=1,hist=[])
        a.close(D+2,{})
        a=Recorder(path/"v0",RUN,"v0")
        assert a.put(D,"read","v0",session=10,ordinal=1,id=8)
        assert a.put(D if mode=="same" else D+1,"validation","v0",read=D,digest=FOCUS[2],id=9 if mode=="wrong-id" else 8)
        assert a.put(D+2,"receiver","v0",session=10,clock=True,reads=1,validations=1,readers=0,pending=0)
        a.close(D+2,{})
        r=adjudicate(path,RUN,1,T,FOCUS,D)
        return r["verdict"],r["focus_L1"],r["issues"]
def native_variant(case):
    a=test_build.NativeBindings()
    a.setUp()
    relay,v0=a.events["relay"],a.events["v0"]
    if case=="different-raw":
        for x in v0:
            if "stream" in x: x["stream"]=7
    if case=="no-sender":
        relay[:]=[relay[-1]]
    if case=="truncated":
        relay.pop(8) # handoff
        relay.pop(7) # last application write
        relay[7].update(cursor=112,ok=False)
    if case=="bad-control":
        relay.append(dict(at=T+11,session=17,connection=1,peer=47805,kind="control",stage="encode_failed",name="PUBLISH_DONE",hex="",encodable=False))
        relay.append(dict(at=T+12,session=17,connection=1,peer=47805,kind="limits",local=66))
        relay.append(dict(at=T+13,session=17,connection=1,peer=47805,kind="fence",alias=0,count=99))
        relay.append(dict(at=T+13,session=17,connection=1,peer=47805,kind="priority",stream=3,wire=1,installed=254,permit=False,expiry=False))
    if case=="peer-only":
        relay.append(dict(at=T+12,session=17,connection=1,peer=47805,kind="limits",local=100,peer_limit=66))
    if case=="unsettled":
        relay.append(dict(at=T+11,session=17,connection=1,peer=47805,kind="io_start",work="control_in"))
        relay.append(dict(at=T+12,session=17,connection=1,peer=47805,kind="io_stopped",active=0))
        relay.append(dict(at=T+13,kind="lease",id=0,add=True))
    if case=="premature-retire":
        v0.insert(1,v0.pop(9))
    if case=="branch-without-open":
        # Raw 7 cites an application poll. No second stream exists in the sender journal.
        relay[-2].update(seq=3,event=[T+9,0,4,3,2,16384,0,2])
        relay.insert(-2,dict(at=T+10,session=17,connection=1,peer=47805,kind="quinn_branch",seq=2,event=[T+5,5,1,1,1,16384,1,1]))
        relay.insert(-1,dict(at=T+10,session=17,connection=1,peer=47805,kind="quinn_branch",seq=4,event=[T+10,0,4,7,2,16384,1,3]))
    if case=="future-report":
        v0.extend([])
        msk=truth()[1][0][8]
        tag=dict(at=T+g(8)+1,session=17,connection=1,peer=47805)
        rec=dict(j=8,run=26,viewer=0,mask=msk,sample_us=T+g(8)+11,generation_us=T+g(8)+2,read_us=T+g(8)+1)
        for k,fields in [
            ("bind",dict(id=66,inc=2,report=True,track="view.v0",namespace=f"/i1/{RUN}/reports",**{"in":True})),
            ("raw_accept",dict(stream=6)),("lookup",dict(stream=6,alias=66,group=0,inc=2)),
            ("header",dict(stream=6,object=8,alias=66,group=0,length=32)),
            ("receipt",dict(stream=6,object=8,read=rec["read_us"])),
            ("payload",dict(stream=6,object=8,bytes=32,remaining=0)),
            ("report",dict(stream=6,record=rec,commit=None)),("rx_end",dict(stream=6))]:
            relay.append(dict(**tag,kind=k,**fields))
    if case=="bad-inc": v0[2]["inc"]=123
    state=a.replay()
    out={r["key"]:r for r in state.materialize()}
    m=out[(1,66,0,8) if case=="future-report" else (1,0,0,0)]
    return dict(faults=state.faults,gaps=state.gaps,D=m["D"],accepted=m.get("accepted"),branch_streams=len(state.branches),sender_streams=len(state.opened))
def role_log(root,role,rows,through,balances):
    log=Recorder(root/role,RUN,role)
    for at,kind,data in rows: assert log.put(at,kind,role,**data)
    return log.close(through,balances)
def readiness(ctx, pin):
    lock=Interlock(ctx,pin,lambda:T-2000000)
    refs={}
    for role in lock.roles:
        keys=bindings(ctx,role)
        grants=[[16384]*4 for k in keys if k=="upload" or k.endswith("/session")]
        refs[role]=lock.ready(role,{k:1 for k in keys},grants)
    return lock,refs

class Review(unittest.TestCase):

    def test_loopback_journals(self):
        # Only the report leg runs. Missing sibling sessions cannot earn coverage.
        import json,os,subprocess
        masks=",".join(map(str,truth()[1][0]))
        output=subprocess.check_output(["cargo","test","--locked","--offline","--features","i1",
            "-p","moq-transport","--lib","live_dual_role_and_ranges","--","--nocapture"],
            env=dict(os.environ,I1_FIX_MASKS=masks),text=True)
        rows={"v0":[],"relay":[]}
        for line in output.splitlines():
            if line.startswith("I1_ROW "):
                _,role,raw=line.split(" ",2)
                x=json.loads(raw)
                rows[role].append((x.pop("at"),x.pop("kind"),x))
        with TemporaryDirectory() as tmp:
            ctx=Context("smoke","direct",RUN,T,Path(tmp)/RUN)
            ctx.directory.mkdir()
            state=Native(ctx,opportunities(ctx,read_table(),10))
            for role,peer in [("relay","v0"),("v0","relay")]:
                state.port[peer]=rows[role][0][2]["peer"]
                role_log(ctx.directory,role,rows[role],D,{})
                state.load(ctx.directory/role,role)
            state.evidence.audit()
            self.assertEqual(Counter(x[-1] for x in state.faults),{})
            self.assertEqual(len(state.history[0]),420)
            self.assertEqual(sum(1 for x in state.materialize() if x["key"][:2]==(1,66) and x["D"]=="valid"),420)
            self.assertNotIn("control stages",{x[-1] for x in state.gaps})
            self.assertFalse(state.coverage)
            # Reserialize the exact production trace with one peer-only lie.
            # Missing sibling sessions cannot hide this contradiction.
            bad=Native(ctx,state.ledger)
            with TemporaryDirectory() as scratch:
                for role,peer in [("relay","v0"),("v0","relay")]:
                    bad.port[peer]=state.port[peer]
                    events=[(at,k,dict(x,peer_limit=66) if k=="limits" and role=="v0" else x)
                            for at,k,x in rows[role]]
                    role_log(Path(scratch),role,events,D,{})
                    bad.load(Path(scratch)/role,role)
                bad.evidence.audit()
                self.assertIn("request limit",{x[-1] for x in bad.faults})

    def test_P01(self):
        self.assertEqual(scoped("same")[:2], ("CLEAN","valid"))
        self.assertEqual(scoped("late")[:2], ("CLEAN","valid"))
        self.assertEqual(scoped("wrong-id")[0],"FAULT")

    def test_P02(self):
        for name in ("baseline","different-raw","no-sender","truncated","bad-control","peer-only","unsettled","premature-retire","branch-without-open","future-report","bad-inc"):
            with self.subTest(name=name):
                r=native_variant(name)
                if name == "baseline":
                    self.assertEqual(r["D"],"valid")
                else:
                    reasons={x[-1] for x in r["faults"]+r["gaps"]}
                    expected={"different-raw":{"raw id mismatch"},"no-sender":{"missing sender"},
                        "truncated":{"failed FIN","short accepted prefix"},
                        "bad-control":{"control failure","request limit","opener fence","class priority"},
                        "peer-only":{"request limit"},"unsettled":{"io settlement","ownership leak"},
                        "premature-retire":{"after retirement or fence"},"branch-without-open":{"branch poll"},
                        "future-report":{"report sequence or time","wire order"},"bad-inc":{"incarnation"}}
                    self.assertLessEqual(expected[name],reasons)
                if name in ("truncated","different-raw","no-sender"):
                    self.assertEqual(r["D"],"valid")

    def test_P03(self):
        self.empty_pressure(2**32+1,"FAULT")
        self.empty_pressure(1,"UNKNOWN")

    def empty_pressure(self,rss,expected):
        with TemporaryDirectory() as tmp:
            plan,pin=create(Path(tmp),26,0,"B","pressure",1,[],"pressure","step")
            ctx=plan.context
            root=ctx.directory
            lock,refs=readiness(ctx,pin)
            launcher=Recorder(root/"launcher",RUN,"launcher")
            lock.clock=lambda:T-1500000
            rid=lock.commit(refs,lambda _:True,launcher)
            for role in lock.roles: lock.observe(role)
            assert launcher.put(T+100,"sample","launcher",slip=100,cpu_us=5000,rss_B=rss,load_milli=1000,output_B=0)
            end=T+7000000
            seal=launcher.close(end,{"children":0})
            immutable(root/"attempt.json",dict(run=RUN,slot="pressure",series="B",attempt=1,unjoined=0,failure=None,
                published=True,withheld=False,launcher_chain=seal["chain"]))
            for role in ("relay","v0"):
                base=dict(session=2 if role=="relay" else 1,connection=1,peer=47805)
                rows=[(T-4000000,"connection",dict(base,mapping="moqt-v2",cc="cubic" if role=="relay" else "bbr",
                    protocol="moqt-16",path="/",timeouts=0,limiter=False))]
                for a in ([66] if role=="relay" else range(0,66,2)):
                    name="view.v0" if a==66 else "tick" if a==0 else f"pc.t{(a//2-1)//2}."+("base" if a%4==2 else "enh")
                    rows.append((T-3200000,"bind",dict(base,id=a,inc=1+a,report=a==66,track=name,
                        namespace=f"/i1/{RUN}/"+("reports" if a==66 else "media"),**{"in":True})))
                rows.append((T,"stats",dict(base,a6=[16384]*4+[0,0],lost=0,delta=[0]*16,cumulative=[0]*16,
                         scheduled=T,actual=T,inventory=False,duplicate=False,missed=0,cwnd=12000,pending=[[0]*5]*3)))
                for a in ([66] if role=="relay" else range(0,66,2)):
                    rows.append((T+1,"retire",dict(base,id=a)))
                role_log(root,role,rows,end,dict(aliases=0,validations=0,readers=0))
            role_log(root,"proxy",[(T,"datagram",dict(direction="down",action="input",data=[7,4096,False])),
                (T,"wake",dict(direction="down",action="service",data=7)),
                (T,"datagram",dict(direction="down",action="input",data=[8,1200,False])),
                (T,"wake",dict(direction="down",action="poll",data=T+706)),
                (T+706,"wake",dict(direction="down",action="timer",data=None)),
                (T+706,"wake",dict(direction="down",action="service",data=8)),
                (T+10000,"datagram",dict(direction="down",action="send",data=7)),
                (T+10706,"datagram",dict(direction="down",action="send",data=8))],end,{"queues":0})
            r,st=attempt(plan,pin)
            self.assertEqual((r["verdict"],len(st.coverage),r["opportunities"]),(expected,0,1380))
            self.assertIn("generator inventory",{x[-1] for x in r["issues"]})
            self.assertIn("telemetry grid",{x[-1] for x in r["issues"]})
            self.assertIn("socket inventory",{x[-1] for x in r["issues"]})
            self.assertEqual(sum(row["D"]=="unknown" for row in st.materialize()),1380)

    def test_P04a(self):
        with TemporaryDirectory() as tmp:
            plan,pin=create(Path(tmp),26,0,"B","direct",1,[],"lifecycle","direct")
            root=plan.context.directory
            lock=Interlock(plan.context,pin,lambda:T-1500000)
            lock.withhold()
            role_log(root,"launcher",[(1,"sample",dict(slip=1,cpu_us=10,rss_B=2**32+1,load_milli=1000,output_B=0))],T,{"children":0})
            immutable(root/"attempt.json",dict(run=RUN,attempt=1,unjoined=0,failure="readiness",published=True,withheld=False,launcher_chain="bad"))
            r,_=attempt(plan,pin)
            self.assertEqual((r["verdict"],r["relaunch"]),("FAULT",0))
            self.assertLessEqual({"contradictory published","contradictory withheld","contradictory launcher_chain"},
                                 {x[-1] for x in r["issues"]})

    def test_P04b(self):
        with TemporaryDirectory() as tmp:
            plan,pin=create(Path(tmp),26,0,"B","pressure",1,[],"pressure","step")
            root=plan.context.directory
            lock=Interlock(plan.context,pin,lambda:T-1500000)
            lock.withhold()
            role_log(root,"launcher",[(1,"sample",dict(slip=1,cpu_us=10,rss_B=2**32+1,load_milli=1000,output_B=0))],T,{"children":0})
            immutable(root/"attempt.json",dict(run=RUN,attempt=1,unjoined=0,failure="readiness",published=True,withheld=False,launcher_chain="bad"))
            r,_=attempt(plan,pin)
            self.assertEqual((r["verdict"],r["relaunch"]),("FAULT",0))
            self.assertLessEqual({"contradictory published","contradictory withheld","contradictory launcher_chain"},
                                 {x[-1] for x in r["issues"]})

    def test_P05(self):
        with TemporaryDirectory() as tmp:
            p=Path(tmp)/RUN
            p.mkdir()
            ctx=Context("pressure","step",RUN,T,p)
            lock,refs=readiness(ctx,"a"*64)
            log=Recorder(p/"launcher",RUN,"launcher")
            times=iter((18500000,18500001,18900000,18900001))
            lock.clock=lambda:next(times)
            rid=lock.commit(refs,lambda _:True,log)
            log.close(T,{})
            for role in lock.roles:
                immutable(p/(role+".observed"),dict(at=18600000,release=rid))
            immutable(p/"v0.revoked",dict(at=18700000,generation=1,binding="0/session",post=True))
            issues=Issues()
            self.assertTrue(publication(lock,issues))
            self.assertIn("fault",{x[2] for x in issues.rows})

    def test_reverse_identity_and_timer_independently(self):
        batch=[(0,1,"reverse_input",(1,100)),(10000,2,"reverse_send",1)]
        self.assertRaisesRegex(ValueError,"duplicate proxy packet",rd.proxy_replay,
                               batch+[(20000,3,"reverse_input",(1,100)),(30000,4,"reverse_send",1)],[])
        self.assertRaisesRegex(ValueError,"poll deadline",rd.proxy_replay,
                     [batch[0],(1,2,"poll",10001),(10001,3,"timer",None),(10001,4,"reverse_send",1)],[])

    def test_P11(self):
        with TemporaryDirectory() as tmp:
            p=Path(tmp)/RUN
            p.mkdir()
            ctx=Context("pressure","step",RUN,T,p)
            ev=[(0,"datagram","up","input",[1,100]),(1,"wake","down","poll",T+10001),(10001,"wake","down","timer",None),
                (10001,"datagram","up","send",1),(20000,"datagram","up","input",[1,100]),(30000,"datagram","up","send",1)]
            role_log(p,"proxy",[(T+t,k,dict(direction=d,action=a,data=v)) for t,k,d,a,v in ev],T+7000000,{})
            issues=Issues()
            result=rd.link_inventory(ctx,issues)
            self.assertIn("fault",{x[2] for x in issues.rows})

    def test_P12(self):
        with TemporaryDirectory() as tmp:
            p=Path(tmp)/RUN
            p.mkdir()
            ctx=Context("pressure","step",RUN,T,p)
            role_log(p,"proxy",[(T,"datagram",dict(direction="down",action="input",data=[1,1200,False]))],T+7000000,{"queues":0})
            issues=Issues()
            result=rd.link_inventory(ctx,issues)
            self.assertIn("fault",{x[2] for x in issues.rows})

    def test_P13(self):
        with TemporaryDirectory() as tmp:
            root=Path(tmp)
            role_log(root,"v0",[(D+99,"receipt",dict(read=D+99))],D,{})
            out=[]
            self.assertRaises(ValueError,replay,root/"v0",RUN,"v0",out.append)

    def test_P04c(self):
        with TemporaryDirectory() as tmp:
            plan,pin=create(Path(tmp),26,0,"B","pressure",1,[],"pressure","step")
            root=plan.context.directory
            lock=Interlock(plan.context,pin,lambda:T-1500000)
            lock.withhold()
            r=Recorder(root/"launcher",RUN,"launcher")
            assert r.put(1,"sample","launcher",slip=1,cpu_us=10,rss_B=2**32+1,load_milli=1000,output_B=0)
            assert r.put(2,"stop","launcher",error="ValueError")
            seal=r.close(T,{"children":0},"reset")
            immutable(root/"attempt.json",dict(run=RUN,slot="pressure",series="B",attempt=1,unjoined=0,failure="ValueError",published=False,withheld=True,launcher_chain=seal["chain"]))
            inv,_=attempt(plan,pin)
            self.assertEqual((inv["verdict"],inv["relaunch"]),("FAULT",0))
            self.assertIn("rss_B limit",{x[-1] for x in inv["issues"]})

    def test_P06(self):
        self.assertEqual(progress("direct","pass",{"v0_join": True}), ("stop","pending"))
        self.assertEqual(progress("qual1","pass",{},["timer"]),("pressure","pending"))
        self.assertEqual(progress("step","pass",{"sealed":True}),("finish","pending"))

    def test_P07(self):
        ticks=dict(connection=1,end=7000000,writer_through=7000000,covered=True,receipts={},polls=[(j,u(j),u(j),0,tick_size(j),tick_size(j),False) for j in range(360)])
        reports=dict(connection=1,end=7000000,covered=True,receipts={},polls=[(0,1,1,0,32,32,False),(0,2000000,2000000,32,32,0,True)])
        samples=[(i,i,1,True) for i in range(2000000,3000000,10000)]
        for label,stream in [("complete j0 re-polled beyond 32B",reports),("uncovered wait",dict(reports,covered=False,polls=[(0,1,1,0,32,0,True)])),("ended before load",dict(reports,end=1000000,polls=reports["polls"][:1]))]:
            with self.subTest(label=label):
                args=(samples,[],[(2000000,1)],[(2000000,1615000)],ticks,stream)
                if stream is reports:
                    self.assertRaises(ValueError,rd.pressure_seconds,*args)
                else:
                    self.assertFalse(rd.pressure_seconds(*args)[1])

    def test_P08(self):
        self.assertRaises(ValueError,rd.carrier,[], [((2,1),1200,None,True,False)],(1,0),(1,0),(1,1),(3,1),[])

    def test_P09(self):
        a=Spans(T,D)
        a.record(1,T,T,"offer",("application",1),0,10)
        a.record(2,D,D+1,"pending",("application",1),0,10)
        self.assertEqual(a.crossing,[(2,D,D+1,0,0)])

    def test_P10(self):
        self.assertRaises(ValueError,rd.proxy_replay,[(0,1,"poll",10000),(1,2,"input",(0,60,False)),(1,3,"service",0),(10001,4,"send",0),(10002,5,"timer",None)],[])

    def test_broken_middle_shard_retains_later_fault(self):
        with TemporaryDirectory() as tmp:
            path=Path(tmp)/"v0"
            log=Recorder(path,RUN,"v0",shard=1)
            for i in range(3):
                self.assertTrue(log.put(T+i,"sample","v0",rss_B=(i==2)*2**33))
            log.close(D,{})
            # Corrupt only this new throwaway fixture.
            (path/"00001.i1").write_bytes(b"damaged")
            rows=[]
            self.assertRaises(ValueError,replay,path,RUN,"v0",rows.append,shard=1)
            self.assertEqual([x[0] for x in rows],[1,3])
            self.assertGreater(rows[-1][4]["rss_B"],2**32)

    def test_enforced_mix_and_reserve(self):
        from i1.records import AUX,CAP
        s=worksheet()
        self.assertEqual({k:sum(r["mix"].values()) for k,r in s["roles"].items()},CAP)
        self.assertEqual(s["burst"]["snapshot"],32768+13496+2)
        self.assertLessEqual(s["burst"]["snapshot_slots"],s["queue_entries"])
        self.assertLess(s["total_B"],s["stop_B"])
        self.assertRaises(ValueError,worksheet,1024,dict(AUX,reductions=0))

    def test_P14(self):
        slot=("q","B")
        rows=[(1,*slot,"A",4,"add",4,0,4),(2,*slot,"A",4,"release",4,4,0),(3,*slot,"B",4,"add",4,0,4),(4,*slot,"A",4,"wait",4,4,4),(5,*slot,"B",4,"release",4,4,0)]
        self.assertRaises(ValueError,resources,rows,{slot:4},{(slot,m):4 for m in "AB"})

    def test_P15_P16(self):
        from i1.common import decode
        with TemporaryDirectory() as tmp:
            p,pin=create(Path(tmp),26,0,"B","life",1,[],"lifecycle","direct")
            ctx=p.context
            ledger=decode(p.documents["opportunities.json"])
            def run(case):
                state=Native(ctx,ledger)
                with TemporaryDirectory() as data:
                    path=Path(data)/"relay"
                    r=Recorder(path,ctx.run,"relay")
                    def ev(at,kind,**x):
                        assert r.put(at,kind,"relay",**x)
                    for (v,i),occ in state.occupied.items():
                        f=T+g(i)+5
                        seq=1 if case=="seq" else 1+10*i
                        snap=expected_snapshot(T,26,v,i,occ,{},{},f,seq,0)
                        snap["eligible"]=[0]*14
                        ev(f,"snapshot",data=snap)
                        inject=(v,i)==(0,0)
                        admit=inject and case in ("anchor","late")
                        ev(T+4000001,"join_state",viewer=v,index=i,
                           data=dict(freeze=f,activation=(T+150001 if case=="late" else T+4) if admit else None,
                               anchor=None,closed=True,version_seq=seq))
                        for t in range(1,33):
                            if not (occ>>((t-1)//2))&1: continue
                            sel=t in snap["layers"]
                            first=inject and t==snap["layers"][0]
                            if first: target=t
                            stamp=(T+150001 if case=="late" else T+9) if first and admit else None
                            ev(T+4000001,"clone_state",viewer=v,key=[i,t],
                               data=dict(selected=sel,admit=stamp,earliest=stamp,charge=9 if first and case=="nocharge" else None,
                                    job_releases=2 if first and case=="nocharge" else 0))
                    if case in ("anchor","late"):
                        alias=target*2+1
                        o=state.objects[0,alias,0,0]
                        def src(dt,k,**x):
                            ev(T+dt,k,connection=0,session=99,peer=47801,**x)
                        src(0,"bind",id=alias,inc=1,report=False,track=o["track"],namespace=f"/i1/{ctx.run}/media",**{"in":True})
                        src(1,"raw_accept",stream=6)
                        src(2,"lookup",alias=alias,group=0,inc=1,stream=6)
                        src(3,"header",alias=alias,group=0,object=0,length=o["app_B"],stream=6)
                        src(4,"receipt",read=T+4,object=0,stream=6)
                        src(4,"payload",bytes=o["app_B"],remaining=0,object=0,stream=6)
                        ev(T+5,"validated",key=[0,target],gen=T+1,read=T+4)
                        src(6,"rx_end",stream=6)
                        src(7,"stats",a6=[16384]*4+[0,0],lost=0,delta=[0]*16,cumulative=[0]*16)
                    r.close(T+4000002,{})
                    state.load(path,"relay")
                    state.reconcile()
                    rows=list(state.materialize())
                    row=next(x for x in rows if x["key"]==(1,2*target,0,0))
                    if case != "baseline":
                        self.assertIn(dict(anchor="join latch",late="join latch",seq="sequence reuse",
                                           nocharge="job balance")[case],{x[-1] for x in state.faults})
            for name in ["baseline","anchor","late","seq","nocharge"]:
                with self.subTest(name=name):
                    run(name)
            # Real attempt entry point, one damaged snapshot plus independent positive proof of a later leak.
            def malformed(drop):
                root=ctx.directory
                log=Recorder(root/"relay",ctx.run,"relay")
                first=ledger["pictures"][0]
                if drop:
                    assert log.put(T+5,"snapshot","relay",data=dict(viewer=0,index=0,eligible=[0]*14))
                v,i=0,1
                occ=next(row["occupied"] for row in ledger["pictures"] if row["viewer"]==v and row["index"]==i)
                snap=expected_snapshot(T,26,v,i,occ,{},{},T+g(i)+5,11,0)
                snap["eligible"]=[0]*14
                assert log.put(snap["freeze"],"snapshot","relay",data=snap)
                o=next(o for o in ledger["source"] if o["index"]==i and o["tier"]>0 and o["tier"] not in snap["layers"])
                alias=o["tier"]*2
                def event(t,name,**x):
                    assert log.put(t,name,"relay",connection=1,session=1,peer=47802,**x)
                event(T+g(i)+6,"bind",id=alias,inc=1,report=False,track=o["track"],namespace=f"/i1/{ctx.run}/media",**{"in":False})
                event(T+g(i)+7,"open",alias=alias,group=i,stream=3)
                log.close(T+4000001,{})
                a,s=attempt(p,pin)
                missed=[x for x in a["issues"] if x[3]=="incomplete reconciliation"]
                self.assertIn("suppression leak",[x[2] for x in s.faults])
                self.assertEqual(a["verdict"],"FAULT")
                self.assertFalse(missed)
                (root/"relay").rename(root/("saved-"+str(drop)))
            malformed(False)
            malformed(True)
