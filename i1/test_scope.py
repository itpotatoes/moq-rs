"""Scope v3.1 offline contracts. Synthetic clocks only, no series launcher."""
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from i1.common import decode,digest,g
from i1.launch import immutable
from i1.manual import SLOTS,CHECKS,PREFLIGHT,schedule,reserve,release_tables
from i1.native import Native
from i1.plan import create,read_master,opportunities,read_table
from i1.replay import reconstruct
from i1.schema import Context
from i1.timing import derive,lag,report_row,anchor_row,startup
from i1.test_build import T,RUN,D


def smoke():
    ctx=Context("smoke","direct",RUN,T,Path("/offline")/RUN)
    return Native(ctx,opportunities(ctx,read_table(),10))


MASTER=dict(run=RUN,series="unit",slot="direct",attempt=1)


def pair(n,k,sender,stream):
    receiver="relay"
    for role in (sender,receiver):
        tag=role,k[0]
        n.tags[tag]=12
        n.bindings[tag,k[1]]=14
        n.evidence.bound[tag,k[:3]]=stream
    n.coverage.add((receiver,k[0]))


class Timing(unittest.TestCase):
    def test_delayed_fifo_partial(self):
        n=smoke()
        key=1,66,0,0
        pair(n,key,"v0",6)
        m=n.marks[key]
        m.update(ordinal=0,generation=T+1,sample=T,offered=T+55,read=T+120,validated=T+130,
                 bytes=32,commit=T+125,commit_seq=1,handoff=T+111)
        n.writers[("v0",1),6]=key[:3]
        m["stage"]="Application"
        for i,(b,when) in enumerate([(0,80),(11,90),(21,110)],1):
            x=dict(connection=1,session=12,peer=47800,alias=66,group=0,object=0,stream=6,
                   stage="Application",start=T+when-1,end=T+when,poll=i,result="positive" if b else "pending",
                   cursor=m.get("accepted",0),offered=32-m.get("accepted",0),accepted=b)
            last=m.pop("handoff")
            n.read("v0",[i,T+when,"poll","v0",x])
            m["handoff"]=last
        row=next(r for r in n.materialize() if r["key"]==key)
        r=report_row(n,MASTER,0,0,row)
        self.assertEqual((r["first_poll"]["id"],r["accepted_B"],r["send_us"]),(1,32,T+90))
        self.assertRaises(ValueError,report_row,n,MASTER,0,1,row)
        self.assertEqual((r["availability_delay_us"],r["read_delay_us"],r["queue_us"],r["commit_offset_us"]),
                         (35,30,89,125))
        self.assertEqual((r["stream"],r["incarnations"],r["sessions"]),(6,[14,14],[12,12]))
        row["read"]=T+109
        self.assertEqual(report_row(n,MASTER,0,0,row)["reason"],"overlapping poll/read")
        row["read"]=T+108
        self.assertEqual(report_row(n,MASTER,0,0,row)["reason"],"impossible report order")
        self.assertTrue(n.faults)

    def test_sender_record(self):
        n=smoke()
        data=dict(connection=1,peer=47800,session=11,ordinal=1,sample=T+g(1),generation=T+g(1)+3)
        n.read("v0",[7,T+g(1)+8,"report_sample","v0",data])
        m=n.marks[1,66,0,1]
        self.assertEqual((m["generation"],m["sample_ref"]),(T+g(1)+3,7))
        self.assertRaises(ValueError,n.read,"v0",[7,T+g(1)+8,"report_sample","v0",data])
        self.assertRaises(ValueError,n.read,"v0",[8,T+g(1)+8,"report_sample","v0",dict(data,ordinal=2)])
        m=n.marks[1,66,0,0]
        m["generation"]=T+1
        self.assertRaises(ValueError,n.read,"v0",[9,T+9,"report_sample","v0",dict(data,ordinal=0,sample=T,generation=T+2)])

    def test_uncertain_commit(self):
        from i1.native_gate import gates
        from i1.replay import expected_snapshot
        n=smoke()
        n.occupied={(0,3):65535}
        n.uncertain_commits[0].add(0)
        n.marks[1,66,0,0].update(read=T+8)
        n.uncommitted[0,0]=dict(mask=7)
        n.snapshots[0,3]=expected_snapshot(T,26,0,3,65535,{}, {},T+g(3)+1,44,0)
        n.marks[1,64,3,0].update(opened=T+g(3)+8)
        gates(n)
        self.assertIn(((0,3),"commit membership"),n.gaps)
        self.assertNotIn((0,3),n.selection)
        self.assertIsNone(n.marks[1,2,3,0].get("selected"))
        self.assertIn(("relay",(1,64,3,0),"suppression leak"),n.faults)

    def test_lag(self):
        a=dict(i=9,viewer=1,anchor_us=T+15,anchor_seq=10,tick_read_us=T+11,D="valid")
        r=dict(j=8,viewer=1,commit_us=T+15,commit_seq=9,D="valid",read_us=T+5)
        self.assertEqual(lag(1,a,r)["available"],"yes")
        self.assertEqual(lag(1,a,dict(r,commit_seq=11))["available"],"no")
        self.assertEqual(lag(1,a,dict(r,commit_seq=10))["available"],"unknown")
        late=lag(1,a,dict(r,commit_seq=11,commit_us=T+17))
        self.assertEqual((late["available"],late["slack_us"]),("no",-2))
        early=lag(1,a,dict(r,commit_us=T+11))
        self.assertEqual((early["available"],early["slack_us"],early["at_read"]),("yes",4,"unknown"))
        self.assertEqual(lag(1,a,dict(r,commit_us=T+10))["at_read"],"yes")
        self.assertEqual(lag(1,a,dict(r,commit_us=None))["reason"],"missing first commit")
        self.assertEqual(lag(1,dict(a,anchor_us=None),r)["reason"],"missing gate input")
        self.assertEqual(lag(2,dict(a,i=0),None)["available"],"N/A")
        self.assertEqual(lag(1,a,dict(r,paired=False))["available"],"unknown")
        self.assertEqual(lag(1,dict(a,coverage=False),r)["available"],"unknown")
        self.assertRaises(ValueError,lag,1,a,dict(r,viewer=2))

    def test_join_deadline_and_freeze(self):
        n=smoke()
        key=0,1,0,3
        pair(n,key,"shared",2)
        due=T+g(1)+150000
        n.snapshots[0,1]=dict(freeze=due,seq=14,winner=None)
        for dt in (-1,0,1):
            n.evidence.inputs[0,(3,0)]=(due+dt,12)
            n.joins[0,1]=dict(activation=due if dt<=0 else None,closed=dt>0)
            n.marks[key].update(read=due-5,attested_read=due-5,validated=due-4,bytes=210)
            row=next(r for r in n.materialize() if r["key"]==key)
            a=anchor_row(n,MASTER,0,1,row)
            self.assertEqual((a["late"],a["activation_us"]),(dt>0,None if dt>0 else due))
            self.assertEqual((a["tick_offset_us"],a["anchor_offset_us"]),(149995,150000+dt))
            self.assertEqual(lag(1,a,dict(viewer=0,j=0,commit_us=due,commit_seq=13,D="valid"))
                             ["available"],"no" if dt<=0 else "unknown")
        n.objects[key]["event"]=99
        self.assertRaises(ValueError,anchor_row,n,MASTER,0,1,row)

    def test_complete_table(self):
        n=smoke()
        for v in range(3):
            pair(n,(v+1,66,0,0),f"v{v}",6)
        pair(n,(0,1,0,0),"shared",2)
        for i in range(420):
            t=T+g(i)
            key=0,1,0,3*i
            n.marks[key].update(read=t+4,attested_read=t+4,validated=t+5,bytes=n.objects[key]["app_B"])
            for v in range(3):
                n.evidence.inputs[v,(3*i,0)]=t+6,2*i+2
                n.marks[v+1,66,0,i].update(ordinal=i,sample=t,generation=t,offered=t+1,first_app=t+2,
                    accepted=32,last_positive=(t+1,t+2),handoff=t+2,read=t+3,validated=t+5,
                    bytes=32,commit=t+4,commit_seq=2*i+1)
        result=derive(n,MASTER,n.materialize())
        for row in result["counts"]:
            self.assertEqual((row["joined"],row["compared"]),(420,419))
            self.assertEqual(row["lag"],{1:{"yes":419,"N/A":1},2:{"yes":418,"N/A":2}})
        self.assertEqual(result["pictures"][2]["lags"][1]["slack_us"],g(2)+2)
        self.assertEqual(result["pictures"][2]["lags"][1]["read_slack_us"],g(2))
        self.assertEqual(n.faults,[])

    def test_inventory(self):
        n=smoke()
        result=derive(n,MASTER,n.materialize())
        self.assertEqual([len(result[k]) for k in ("reports","pictures")],[1260,1260])
        for k in (1,2):
            self.assertEqual(sum(r["lag"][k]["unknown"] for r in result["counts"]),1260-3*k)
        self.assertTrue(all(row["reason"] for row in result["pictures"]+result["reports"]))
        hist={j:dict(at=T+g(4)+int(j==1),report=dict(mask=7)) for j in range(4)}
        self.assertEqual(reconstruct(T,0,4,1,hist)["winner"],0)
        hist[1]["at"]-=1
        self.assertEqual(reconstruct(T,0,4,1,hist)["winner"],1)

    def test_no_synthetic_absence(self):
        from i1.score import tick
        from i1.journal import Member
        with TemporaryDirectory() as d:
            p,pin=create(Path(d),26,0,"unit","direct",1,[])
            n=Native(p.context,decode(p.documents["opportunities.json"]))
            n.coverage.add(("v0",1))
            n.seals["v0"]={"through":D}
            n.marks[1,0,0,0].update(read=D,validated=D+1,bytes=208)
            journal=n.score_input(read_master(p,pin),decode(p.documents["truth.json"]))
            self.assertEqual(tick(journal,Member(0,0,"a"),D-T)["age"],D-T)
            self.assertEqual(tick(journal,Member(0,1,"a"))["received"],"unknown")
            self.assertFalse(any(e.kind=="seal" for e in journal.frames.values()))
            self.assertEqual(len(journal.pictures),1260)


class Accounting(unittest.TestCase):
    def test_crossing(self):
        n=smoke()
        s=n.evidence.settlement
        tag="v0",1
        k=1,66,0,0
        n.writers[tag,6]=k[:3]
        s.take(tag,1,T,"offer",{"job":k[1:],"n":32,"class":"report"})
        x=dict(alias=66,group=0,object=0,stage="Application",stream=6,cursor=12,accepted=12,end=D)
        s.take(tag,2,D,"poll",x)
        s.take(tag,3,D,"pending_range",dict(actual=D,span=[6,12,24,4,3]))
        sample=dict(scheduled=D,actual=D,inventory=True,ranges=1,pending=[[0]*5,[0]*5,[20,4,3,27,1]])
        self.assertTrue(s.take(tag,4,D,"stats",sample))
        s.take(tag,5,D+1,"poll",dict(x,cursor=24,accepted=5,start=D,end=D+1,poll=8))
        s.take(tag,6,D+2,"reset",dict(stream=6,reset=True,object=0))
        self.assertTrue(s.take(tag,7,D+3,"stats",dict(sample,actual=D+3,ranges=0,pending=[[0]*5]*3)))
        s.finish(tag)
        self.assertEqual(n.gaps+n.faults,[])
        self.assertEqual([r["poll"] for r in s.watermarks[tag]["crossings"]],[8])
        self.assertEqual(s.watermarks[tag]["D"]["report"],dict(offered=32,accepted=12,outstanding=20,abandoned=0))
        self.assertEqual(s.watermarks[tag]["final"]["report"],dict(offered=32,accepted=17,outstanding=0,abandoned=15))
        s.take(tag,8,D+4,"pending_range",dict(actual=D+4,span=[6,12,29,1,0]))
        self.assertFalse(s.take(tag,9,D+4,"stats",dict(sample,actual=D+4)))
        self.assertIn("pending inventory",[x[-1] for x in n.faults])

    def test_retirement_boundary(self):
        for dt in (0,1):
            n=smoke()
            s=n.evidence.settlement
            tag="v0",1
            n.writers[tag,6]=(1,66,0)
            s.take(tag,1,T,"offer",dict(job=[66,0,0],n=32,**{"class":"report"}))
            s.take(tag,2,T+5,"poll",dict(alias=66,group=0,object=0,stage="Application",stream=6,
                                         cursor=12,accepted=32,end=T+5))
            s.take(tag,3,D+dt,"stopped",dict(stream=6,status="ack"))
            s.take(tag,4,D+3,"stats",dict(scheduled=D,actual=D+3,inventory=True,ranges=0,pending=[[0]*5]*3))
            s.finish(tag)
            self.assertEqual(s.watermarks[tag]["D_sample"] is None,dt==1)
            self.assertEqual(bool(n.gaps),dt==1)

    def test_late_inventory(self):
        n=smoke()
        s=n.evidence.settlement
        tag="relay",1
        s.take(tag,1,T,"offer",{"job":[0,0,0],"n":208,"class":"tick"})
        s.take(tag,2,D+3,"stats",dict(scheduled=D,actual=D+3,inventory=True,pending=[[0]*5,[208,0,0,208,1],[0]*5]))
        s.finish(tag)
        self.assertIn("D range boundary unknown",[x[-1] for x in n.gaps])
        self.assertIn("unsettled application bytes",[x[-1] for x in n.faults])

    def test_startup(self):
        n=smoke()
        n.evidence.settlement.history["relay",1].append(dict(actual=T,cwnd=1234,flight=56,pending=[[0,1,2,3,1]]))
        n.marks[1,66,0,0].update(read=T+5,commit=T+6)
        t=startup(n,0,dict(queue=[(1,20)],drops=[(1,4)]))
        self.assertEqual((len(t),t[0]["cwnd_B"],t[0]["flight_B"],t[0]["report_age_us"]),(30,[1234],[56],5))
        self.assertEqual(t[0]["drop_B"],4)
        self.assertIsNone(t[29]["pending_peak_B"])


class Manual(unittest.TestCase):
    def setUp(self):
        self.gate=dict.fromkeys(PREFLIGHT,"unit evidence")
        self.gate.update(series="unit",version="i1.3.1",released=True,inputs={s:s for s,*_ in SLOTS})
        self.rows=[dict(slot=s,attempt=1,run=f"{i:016x}",inputs=s,entry="yes",process="ran",
                        evidence="log",owner="review",decision="advance",diagnostics=[],gaps=[],faults=[],
                        safety_stop=False,veto=False,elapsed_us=1,failed_suite=False,
                        checks=dict.fromkeys(CHECKS[s],"log")) for i,(s,*_) in enumerate(SLOTS)]

    def test_gate(self):
        self.assertEqual(schedule(self.gate,self.rows)["smokes"],2)
        self.assertRaises(ValueError,schedule,dict(self.gate,released=False),[])
        self.assertRaises(ValueError,schedule,dict(self.gate,B2_reruns=""),[])
        for changes in (dict(veto=True),dict(faults=["leak"]),dict(gaps=["lost"]),dict(safety_stop=True),
                        dict(entry="unknown"),dict(checks={}),dict(process="crashed")):
            with self.subTest(changes=changes):
                self.assertRaises(ValueError,schedule,self.gate,[dict(self.rows[0],**changes)])
        self.assertRaises(ValueError,schedule,self.gate,[dict(self.rows[0],entry="no",decision="retry",
                          process="setup failure",retry_proof=True)])
        with TemporaryDirectory() as d:
            root=Path(d)
            immutable(root/"step7.json",self.gate)
            args=(root,root,26,"unit","lifeA",1,"lifecycle","direct","lifeA")
            self.assertRaises(ValueError,reserve,*args[:-1],"wrong")
            reserve(*args)
            self.assertRaises(FileNotFoundError,reserve,*args)

    def test_retries(self):
        direct=self.rows[2]
        retry=dict(direct,entry="no",process="setup failure",decision="retry",retry_proof=True)
        for change in (dict(entry="yes"),dict(entry="unknown"),dict(retry_proof=False),dict(veto=True)):
            self.assertRaises(ValueError,schedule,self.gate,self.rows[:2]+[dict(retry,**change)])
        seq=self.rows[:2]+[retry,dict(retry,run="a"*16,attempt=2)]
        self.assertRaises(ValueError,schedule,self.gate,seq+[dict(retry,run="b"*16,attempt=3)])
        from i1.manual import inventory
        items=inventory(seq+[dict(retry,run="b"*16,attempt=3)])
        self.assertTrue(items[2]["exhausted"] and items[3]["unstarted"])
        last=dict(direct,run="b"*16,attempt=3)
        self.assertEqual(schedule(self.gate,seq+[last])["next"],"qualify")
        for change in (dict(inputs="drift"),dict(run=retry["run"]),dict(attempt=4)):
            self.assertRaises(ValueError,schedule,self.gate,seq+[dict(last,**change)])

    def test_qualification(self):
        q=self.rows[3]
        failed=dict(q,decision="retry",failed_suite=True,diagnostics=["timer"])
        seq=self.rows[:3]+[failed]
        second=dict(q,run="f"*16,attempt=2)
        self.assertEqual(schedule(self.gate,seq+[second])["pending"],["timer"])
        for change in (dict(inputs="other"),dict(checks={}),dict(failed_suite=True,decision="retry"),dict(elapsed_us=45000001)):
            self.assertRaises(ValueError,schedule,self.gate,seq+[dict(second,**change)])
        self.assertEqual(schedule(self.gate,self.rows[:5])["next"],"step")

    def test_firewall(self):
        data=b"independent rule"
        doc=dict(hash=digest(data),owner="owner",date="date",approval="record",independent_sources="external",
                 sizing_rule="independent",excluded_I1_roots="register",allowed_feedback="engineering",
                 independent=True,engineering_only=True,timing_for_design=False,influenced=False)
        access=[dict(owner="owner",rationale="verification",time="time")]
        self.assertEqual(release_tables(doc,data,access,[]),digest(data))
        self.assertRaises(ValueError,release_tables,doc,b"changed",access,[])
        self.assertRaises(ValueError,release_tables,dict(doc,timing_for_design=True),data,access,[])
        self.assertRaises(ValueError,release_tables,doc,data,[],[])
        record=dict(owner="reviewer",time="time",rationale="engineering",approval="record",previous=digest(data))
        from i1.common import encode
        self.assertEqual(release_tables(doc,data,access,[record]),digest(encode(record)))
        self.assertRaises(ValueError,release_tables,doc,data,access,[record,record])

    def test_release_boundary(self):
        from unittest.mock import patch
        from i1.launch import Interlock, bindings, watchdog, launch
        from i1.schema import limits
        with TemporaryDirectory() as tmp:
            root=Path(tmp)
            ctx=Context("smoke","direct",RUN,T,root/RUN)
            ctx.directory.mkdir()
            from i1.launch import Supervisor
            from types import SimpleNamespace
            stub=SimpleNamespace(log=SimpleNamespace(first_loss=False,error=None),children={},ctx=ctx,
                                 next=T+100000000,limits=limits("smoke"))
            with patch("i1.launch.now",return_value=T+stub.limits["reap_us"]+1):
                self.assertRaises(ValueError,Supervisor.check,stub)
            stub.log.first_loss=1
            with patch("i1.launch.now",return_value=T):
                self.assertRaises(ValueError,Supervisor.check,stub)
            late=Interlock(ctx,"a"*64,lambda:T-1999999)
            self.assertRaises(ValueError,late.ready,"v0",dict.fromkeys(bindings(ctx,"v0"),1),[[16384]*4])
            with patch("i1.launch.signal.signal"), patch("i1.launch.signal.setitimer") as timer, patch("i1.launch.now",return_value=T+5):
                watchdog(T,"smoke")
                self.assertEqual(timer.call_args.args[1],(limits("smoke")["watchdog_us"]-5)/1e6)
            with patch("i1.launch.preflight"), patch("i1.launch.inventory",return_value={}), patch(
                    "i1.plan.create",side_effect=AssertionError("spawn before hold")):
                from i1.common import encode
                self.assertRaises(FileNotFoundError,launch,root,root,27,"unit","lifeA",1,"lifecycle","direct",
                                  dict.fromkeys(("relay","v0","v1","v2","shared"),"unit"),{},[],digest(encode({})))

    def test_inventory_chain(self):
        from unittest.mock import patch
        with TemporaryDirectory() as tmp:
            root=Path(tmp)
            immutable(root/"step7.json",self.gate)
            reserve(root,root,26,"unit","lifeA",1,"lifecycle","direct","lifeA")
            row=decode((root/"try-01.json").read_bytes())
            immutable(root/(RUN+".review.json"),dict(self.rows[0],**row))
            args=(root,root,27,"unit","lifeB",1,"lifecycle","direct","lifeB")
            for label,issues in (("no",[]),("unknown",[]),("yes",[("relay",None,"gap","lost")]),
                                 ("yes",[("relay",None,"fault","leak")])):
                with patch("i1.manual.evidence",return_value=dict(entry_label=label,issues=issues)):
                    self.assertRaises(ValueError,reserve,*args)
            with patch("i1.manual.evidence",return_value=dict(entry_label="yes",issues=[])):
                self.assertEqual(reserve(*args)["next"],"lifeB")


class Witness(unittest.TestCase):
    def test_exposure(self):
        from i1.reductions import exposure
        stats=dict(pressure=1,proxy=1)
        for live in (False,True):
            row=exposure("report",2,[(0,1500000,1500001,0,32,0,True,live)],2500000,{},"live",stats)
            self.assertEqual(row["claim"],live)
            self.assertEqual(row["wait_us"],500000 if live else 0)
            self.assertEqual(set(row["cohort"]["D"].values()),{"not_observed_by_cutoff"})

    def test_status(self):
        n=smoke()
        e=n.evidence
        def take(kind,**kw):
            e.take("relay",(1,T,kind,"relay",dict(connection=1,**kw)))
        self.assertRaises(ValueError,take,"owner_join",active=1,leases=0,panic=False,timeout=False,failed=False)
        self.assertRaises(ValueError,take,"owner_join",active=0,leases=0,panic=False,timeout=False,cancelled=True,failed=False)
        self.assertRaises(ValueError,take,"observer_join",active=1,failed=False)
        self.assertRaises(ValueError,take,"observer_join",active=0,failed=True)
        self.assertRaises(ValueError,take,"control_priority",installed=0)
        self.assertRaises(ValueError,take,"report_suffix",received=0,expected=420,done=[1,2])
        n=smoke()
        e=n.evidence
        self.assertRaises(ValueError,take,"report_suffix",received=0,expected=420,done=[1,18])
        n=smoke()
        e=n.evidence
        take("report_suffix",received=0,expected=420,done=[1,3])
        self.assertIn("unproved cancellation",[g[-1] for g in n.gaps])
        self.assertIn("report suffix",[g[-1] for g in n.terminal])
