"""Offline review counterexamples. Only generated records and in-memory stubs."""
import os
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase
from unittest.mock import patch, Mock

from i1 import lite, lite_reduce as lr
from i1.common import encode, decode, digest, g
from i1.launch import immutable, load
from i1.native import Native
from i1.plan import create, opportunities, read_table
from i1.records import Recorder
from i1.schema import Context, ports
from i1.test_scope import T, RUN, MASTER, pair, smoke

TAG=("relay",1)
PEER=("v0",1)


def pressure():
    ctx=Context("pressure","step",RUN,T,Path("/offline")/RUN)
    n=Native(ctx,opportunities(ctx,read_table(),10))
    n.evidence=lr.LiteEvidence(n,{},{"starts":{}})
    return n


class Replay(TestCase):
    def test_retire(self):
        for order in ("ack-first","release-first","after"):
            for dt in ((-1,0) if order=="after" else (-1,0,1)):
                n=pressure()
                s=n.evidence.settlement
                n.writers[PEER,6]=(1,66,0)
                s.take(PEER,1,T,"offer",{"job":[66,0,0],"n":32,"class":"report"})
                s.take(PEER,2,T+1,"poll",dict(stage="Application",alias=66,group=0,object=0,
                    stream=6,cursor=12,accepted=32,end=T+1))
                def release():
                    s.take(PEER,4,n.end+5,"quinn_branch",dict(event=[n.end+dt,0,4,6,0,0,0,0]))
                if order=="release-first":
                    release()
                s.take(PEER,3,n.end+1,"stopped",dict(stream=6,status="ack"))
                if order=="ack-first":
                    release()
                s.take(PEER,5,n.end+7,"pending_range",dict(actual=n.end,span=[6,12,44,32,0]))
                s.take(PEER,6,n.end+8,"stats",dict(actual=n.end,scheduled=n.end,inventory=True,
                    ranges=1,pending=[[0]*5,[0]*5,[0,32,0,32,1]]))
                if order=="after":
                    release()
                self.assertTrue(n.faults,"dead span")
                self.assertNotIn(PEER,s.d,"quarantine cut")
                self.assertEqual(s.retired[PEER,6],n.end+dt,"earliest retirement")

    def test_socket(self):
        n=pressure()
        e=n.evidence
        n.tags.update({TAG:1,PEER:2})
        for role,c in n.tags:
            e.armed[role]=T-1
            e.closed[role,c]=n.end+2
            e.quiet[role]=n.end+3
            n.seals[role]=dict(through=n.end+5,balances={})
            e.counts[role,47805,"D"]=dict(at=n.end,sequence=1)
            e.counts[role,47805,"final"]=dict(at=n.end+(1 if role=="v0" else 4),sequence=2)
        e.leases.add(("v0",4))
        n.reconcile()
        self.assertIn("socket stop order",[r[-1] for r in n.faults],"fence fault")
        self.assertIn(("v0",None,"ownership leak"),n.faults,"independent ownership")
        self.assertEqual(set(e.settlement.watermarks),set(n.tags),"both watermarks")
        self.assertEqual(set(e.socket),{TAG},"quarantined tag")

    def test_eof(self):
        for cursor,accepted in ((7,7),(8,7),(7,8)):
            n=pressure()
            n.tags.update({TAG:1,PEER:2})
            e=n.evidence
            n.cursors[TAG,"control"]=accepted
            n.cursors[PEER,"rx",None]=cursor
            e.publications[TAG]=[7]
            e.stopped.add(TAG)
            e.io_ends[TAG].add("control_out")
            e.take("v0",[2,n.end+2,"input_span","v0",dict(connection=1,stream=None,read=None,
                cursor=cursor,read_at=n.end+1,buffered=0,error=False)])
            e.take("v0",[3,n.end+3,"control_eof","v0",dict(connection=1,cursor=cursor,read_at=n.end+1,buffered=0)])
            n.bindings[PEER,0]=8
            n.reconcile()
            self.assertEqual("control EOF cursor" in [x[-1] for x in n.faults],cursor!=accepted,"peer cursor")
            self.assertIn((PEER,"missing Done"),n.gaps,"required control")
            self.assertIn((PEER,"EOF peer teardown"),n.gaps,"peer teardown")

    def test_bins(self):
        n=pressure()
        e=n.evidence
        for role,alias in (("relay",0),("v0",66)):
            tag=role,1
            e.bound[tag,(1,alias,0)]=3
            e.writes[tag,alias]=[(0,1,10,0,32,0,True,True)]
            e.end[tag,3]=(n.end,"reset")
            n.seals[role]=dict(through=n.end+1)
            e.stopped.add(tag)
        e.take("relay",[1,T+1000000,"offer","relay",{"connection":1,"job":[2,30,0],"n":16416,"class":"visual"}])
        for j in range(201):
            t=T+2000000+j*10000
            data=dict(connection=1,scheduled=t,actual=t,inventory=False,missed=0,duplicate=False,
                lost=0,cwnd=1,delta=[int(j==99)]+[0]*15,pending=[[16416,0,0,16416,1],[0]*5,[0]*5])
            try:
                e.take("relay",[2+j,t,"stats","relay",data])
            except ValueError as exc:
                n.faults.append(("relay",j,str(exc)))
            e.take("relay",[203+j,t,"writer_interval","relay",dict(connection=1,actual=t,classes=[[0]*3]*3)])
            e.take("v0",[2+j,t,"stats","v0",dict(data,delta=[0]*16,pending=[[0]*5]*3)])
            e.take("v0",[203+j,t,"writer_interval","v0",dict(connection=1,actual=t,classes=[[0]*3]*3)])
        link=dict(queue=[(2000000,1),(3000000,1)],serviced=[(2000000,1615000),(3000000,1615000)])
        windows,exercise=e.pressure(link)
        self.assertIn("block counters",[x[-1] for x in n.faults],"counter fault")
        self.assertFalse(windows[2]["exercise"],"bad bin veto")
        self.assertEqual(windows[2]["stats"]["n"],99,"dependent bin")
        self.assertTrue(exercise and windows[3]["exercise"],"independent second")
        self.assertIn("unverified",windows[2]["label"])
        e.traffic_samples[TAG].remove(T+3000000)
        self.assertFalse(e.pressure(link)[1],"interval gap")
        self.assertEqual(e.pressure(link)[0][3]["stats"]["n"],99,"interval bin")
        e.traffic_samples[TAG].add(T+3000000)
        e.reject_bin("relay",[0,T,"stats","relay",dict(connection=1,actual=T+3000000)])
        self.assertIn((TAG,T+3000000),e.settlement.invalid,"quarantine rejected stats")
        e.settlement.invalid.clear()
        self.assertFalse(e.pressure(link)[1],"rejected bin")
        e.bad_bins.clear()
        e.settlement.invalid.add((TAG,T+3000000))
        self.assertFalse(e.pressure(link)[1],"invalid inventory")

    def test_sealed(self):
        from i1.lite_fixture import fixture
        with TemporaryDirectory() as tmp:
            root=Path(tmp)
            fixture(root)
            self.assertEqual(lr.export(root,RUN,root/"finished"),0,"sealed success")
            r=decode((root/"finished/reduction.json").read_bytes())
            self.assertEqual(len(r["seals"]),2,"both role seals")
            self.assertEqual(len(r["control_eof"]),2,"two EOF joins")
            self.assertEqual(len(r["coverage"]),2,"intact receivers")
            self.assertEqual(len(r["delay"]),2,"pressure cohorts")
            self.assertIn("reports",r["timing"],"report rows")
            self.assertEqual(r["observations"]["valid"],480,"positive receipts")
            self.assertEqual(r["commits"],120,"pressure commits")
            self.assertEqual(len(r["windows"]),4,"pressure reduction")
            self.assertFalse(r["exercise"],"no pressure claim")
            reports=r["timing"]["reports"]
            self.assertEqual([x["availability_delay_us"] for x in reports],[4]*120,"committed send delays")
            self.assertEqual([x["read_delay_us"] for x in reports],[3]*120,"read send delays")
            w=r["windows"]["2"]["report"]
            self.assertEqual(sorted(w["delays"]),["active","carried","scheduled"],"load groups")
            self.assertEqual(w["delays"]["active"]["D"]["indices"],list(range(60,90)),"active reports")
            self.assertEqual(w["delays"]["carried"]["D"]["indices"],[],"carried reports")
            self.assertEqual(w["delays"]["scheduled"]["D"]["metrics"]["send_to_commit_us"]["n"],30,"scheduled reports")

    def test_auxiliary(self):
        from i1.lite_fixture import fixture
        for label,kind in (("missing","gaps"),("total","faults"),("launcher","gaps")):
            with TemporaryDirectory() as tmp:
                root=Path(tmp)
                fixture(root,label)
                out=root/label
                self.assertEqual(lr.export(root,RUN,out),1,"failed auxiliary evidence")
                r=decode((out/"reduction.json").read_bytes())
                scope="launcher" if label=="launcher" else "proxy"
                self.assertIn(scope,[v[0] for v in r[kind]],"scoped diagnostics")
                self.assertEqual(len((out/"ledger.jsonl").read_bytes().splitlines()),1380,"ledger survives")
                self.assertEqual(r["observations"]["valid"],480,"positive evidence survives")
                self.assertFalse(r["exercise"],"dependent claims withheld")

    def test_delay(self):
        from i1.lite_delay import cohort,point
        n=pressure()
        pair(n,(1,66,0,0),"v0",6)
        rows={}
        for j,delay in enumerate((10,30,40,50,60)):
            t=T+g(j)
            row=dict(key=(1,66,0,j),sender="v0",receiver="relay",size=32,schedule=t,generation=t+2,
                     offered=t+delay//2,first_app=t+delay,last_positive=[t+delay-1,t+delay],
                     accepted=32,bytes=32,validated=t+110,read=t+100,commit=t+105,D="valid",O="valid")
            if j==2:
                row.pop("read")
            if j==4:
                row.update(read=n.end+1,commit=n.end+2,validated=n.end+3)
            rows[j]=point(n,MASTER,row,dict(paired=True,coverage=True))
        r=cohort(rows,rows,n.end,True)["metrics"]
        self.assertEqual(r["schedule_to_read_us"]["p50"],100,"schedule age")
        self.assertEqual(r["send_to_read_us"]["p50"],70,"send age")
        self.assertEqual(r["send_to_commit_us"]["p50"],75,"commit age")
        self.assertEqual(r["offer_to_send_us"]["p50"],20,"FIFO age")
        self.assertEqual(r["generation_to_send_us"]["p50"],38,"generation age")
        self.assertEqual(r["previous_read_to_read_us"]["n"],1,"no bridge")
        self.assertEqual(r["send_to_read_us"]["late_audit"][0]["index"],4,"late audit")
        self.assertEqual(r["send_to_read_us"]["missing"],2,"unknown reasons")
        self.assertEqual(r["send_to_read_us"]["unknown"]["after cutoff"],1,"late count")

    def test_carry(self):
        from i1.lite_delay import delays
        n=pressure()
        pair(n,(1,66,0,0),"v0",6)
        key=1,66,0,29
        t=T+1000000
        n.marks[key].update(ordinal=29,generation=t-20000,offered=t-19000,first_app=t+1,
            accepted=32,last_positive=(t,t+1),read=t+9,bytes=32,validated=t+15,commit=t+13,commit_seq=1)
        w={"tick":dict(scheduled=list(range(90,180)),work=[],carry=[]),
           "report":dict(scheduled=list(range(30,60)),work=[29],carry=[29])}
        result=dict(windows={1:w})
        delays(n,MASTER,list(n.materialize()),result)
        report=w["report"]["delays"]
        self.assertEqual(report["carried"]["D"]["metrics"]["send_to_commit_us"]["p50"],12,"carried commit")
        self.assertEqual(report["active"]["O"]["metrics"]["send_to_read_us"]["p50"],8,"active read")
        self.assertEqual(report["scheduled"]["D"]["metrics"]["send_to_read_us"]["n"],0,"scheduled exclusion")


    def test_smoke(self):
        from i1.lite_delay import delays
        from i1.timing import derive
        n=smoke()
        pair(n,(0,1,0,0),"shared",2)
        for v in range(3):
            pair(n,(v+1,66,0,0),f"v{v}",6)
            for i in range(420):
                t=T+g(i)
                key=0,1,0,3*i
                n.marks[key].update(read=t+4,attested_read=t+4,validated=t+5,bytes=n.objects[key]["app_B"])
                n.evidence.inputs[v,(3*i,0)]=t+6,2*i+2
                n.marks[v+1,66,0,i].update(ordinal=i,sample=t,generation=t,offered=t+1,first_app=t+2,
                    accepted=32,last_positive=(t+1,t+2),handoff=t+2,read=t+3,validated=t+5,
                    bytes=32,commit=t+4,commit_seq=2*i+1)
        rows=list(n.materialize())
        timing=derive(n,MASTER,rows)
        self.assertEqual((len(timing["reports"]),len(timing["pictures"])),(1260,1260),"timing rows")
        self.assertEqual([sum(r["lag"][k]["yes"] for r in timing["counts"]) for k in (1,2)],[1257,1254],"lag counts")
        tracks=dict(delays(n,MASTER,rows,dict(timing=timing)))
        self.assertEqual(len(tracks),7,"tick hops")
        for c in (1,2,3):
            self.assertEqual(len(tracks[c,66]["phases"]),3,"scheduled phases")
        for c in (1,2,3):
            phases=tracks[c,66]["phases"]
            self.assertEqual([x["scheduled"]["O"]["metrics"]["send_to_commit_us"]["n"] for x in phases],
                             [90,180,150],"viewer phases")

    def test_diagnostics(self):
        from i1.lite_fixture import fixture
        with TemporaryDirectory() as tmp:
            root=Path(tmp)
            fixture(root)
            def audit(e):
                e.n.gaps.extend([("z","z"),("a","a")])
            with patch.object(lr.LiteEvidence,"audit",audit):
                result,_=lr.reduce_run(root,RUN)
            self.assertEqual(result["gaps"],sorted(result["gaps"],key=encode),"stable diagnostics")


class Entry(TestCase):
    def setUp(self):
        tmp=TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root=Path(tmp.name)/"series"
        self.root.mkdir()
        self.review=self.root.parent/"review.json"
        self.enterContext(patch.object(lite.entry,"REVIEW",self.review))

    def test_authority(self):
        immutable(self.review,dict(action="direct",root=str(self.root),identity="approved",register=digest(encode({}))))
        self.assertEqual(lite.budget(self.root,"direct","approved"),1,"first attempt")
        second=self.root.parent/"second"
        second.mkdir()
        with self.assertRaisesRegex(ValueError,"canonical series root",msg="second root"):
            lite.budget(second,"direct","approved")
        with self.assertRaisesRegex(ValueError,"reviewed inputs",msg="stale binary"):
            lite.budget(self.root,"direct","stale")
        with self.assertRaisesRegex(ValueError,"reviewed inputs",msg="action binding"):
            lite.entry.authorize(self.root,"pressure","approved")
        with self.assertRaisesRegex(ValueError,"functional closed",msg="functional permanently closed"):
            lite.budget(self.root,"functional","approved")
        (self.root/RUN).mkdir()
        with self.assertRaisesRegex(ValueError,"orphan reservation",msg="orphan attempt"):
            lite.budget(self.root,"direct","approved")
        (self.root/RUN).rename(self.root/"other")
        (self.root/"qualification-1").mkdir()
        for name in ("protocol","outcome"):
            immutable(self.root/"qualification-1"/(name+".json"),{})
        with self.assertRaisesRegex(ValueError,"unreviewed register",msg="complete register"):
            lite.budget(self.root,"direct","approved")

    def test_retry(self):
        for i,case in enumerate(("good","fault","loss","early","released","staged","task","unmarked","flag"),1):
            run=f"{i:016x}"
            d=self.root/run
            d.mkdir()
            logs=dict(cause="barrier timeout",setup_only=True,exits={"relay":0},commands={"relay":[]},
                      usage={"relay":{}},error="ValueError: barrier timeout ready")
            if case=="early":
                logs["error"]="ValueError: early exit relay"
            if case=="released":
                (d/"go").touch()
            if case=="staged":
                (d/"go.staged").touch()
            if case!="unmarked":
                (d/"withheld").write_text(run)
            if case=="flag":
                logs["setup_only"]=False
            for role in ("relay","launcher"):
                log=Recorder(d/role,run,role)
                if role=="relay" and case=="fault":
                    log.put(1,"io_end",role,error="bad",**{"class":"integrity"})
                if role=="relay" and case=="task":
                    log.put(1,"task_end",role,result="handler error")
                if role=="relay" and case=="loss":
                    log.put(1,"io_end",role,error="x"*1024)
                log.put(2,"setup_withheld",role,run=run)
                log.close(3,{})
            self.assertEqual(lite.premedia(d,logs),case=="good","affirmative setup")
            immutable(d/"processes.json",logs)
            if case=="fault":
                with self.assertRaisesRegex(ValueError,"cannot retry",msg="manual classification veto"):
                    lite.classify(self.root,run,"setup failure","stub")

    def test_qualification_artifacts(self):
        import sys
        path=self.root/"qualification-1"
        path.mkdir()
        stages=list(lite.entry.STAGES)
        pin={"wrapper":"reviewed"}
        protocol=immutable(path/"protocol.json",dict(root=str(path),pin=pin,stages=stages,
                            python=str(Path(sys.executable).resolve())))
        suite=Mock(RELAY=1,PROXY=2,VIEWER=3,STAGES={s:(9,[],1,[1]) for s in stages})
        link=Mock()
        config=dict(t0_us=T)
        link.config.return_value=config
        link.command.return_value=["inert"]
        checks=dict(up=dict(n=1),down=dict(n=1))
        link.verify.return_value=(checks,[])
        for name in stages:
            d=path/name
            d.mkdir()
            for file in lite.entry.ARTIFACTS:
                data={"manifest.json":dict(config=config,stage=name,argv=["inert"]),"schedule.json":[],
                      "endpoints.json":dict(tx=[1],rx=[1]),"checks.json":checks}.get(file,{})
                immutable(d/file,data)
        immutable(path/"outcome.json",dict(pin=pin,protocol=protocol,stages=stages,passed=True,wall_us=1,
                                          artifacts=lite.entry.artifacts(path,stages)))
        with patch.object(lite,"a6",return_value=(None,link,suite)),patch.object(lite.entry,"verify_traffic"):
            self.assertEqual(lite.qualification(self.root,pin),0,"verified suite")
            self.assertEqual(link.verify.call_count,4,"all four stages")
            link.verify.return_value=({"down":{"n":2},"up":{"n":1}},[])
            with self.assertRaisesRegex(ValueError,"stage counters",msg="changed stage counters"):
                lite.qualification(self.root,pin)
            link.verify.return_value=(checks,[])
            link.command.return_value=["other"]
            with self.assertRaisesRegex(ValueError,"stage binding",msg="changed stage command"):
                lite.qualification(self.root,pin)
            link.command.return_value=["inert"]
            with self.assertRaisesRegex(ValueError,"qualification changed",msg="wrapper identity"):
                lite.qualification(self.root,{"wrapper":"changed"})
            with patch.object(lite.entry,"artifacts",return_value={}):
                with self.assertRaisesRegex(ValueError,"stage integrity",msg="artifact digest"):
                    lite.qualification(self.root,pin)
            with patch.object(lite.entry,"sha",return_value="wrong"):
                with self.assertRaisesRegex(ValueError,"suite protocol",msg="protocol digest"):
                    lite.qualification(self.root,pin)
            (path/stages[2]/"checks.json").rename(path/stages[2]/"moved.json")
            with self.assertRaisesRegex(ValueError,"missing artifact",msg="missing stage"):
                lite.qualification(self.root,pin)

    def test_storage(self):
        d=self.root/RUN
        d.mkdir()
        (self.root/"archive"/RUN).mkdir(parents=True)
        (d/"log").write_bytes(bytes(100))
        (self.root/"archive"/RUN/"plan").write_bytes(bytes(30))
        with patch.dict(lite.entry.L,output_B=lite.entry.RESERVE+120):
            with self.assertRaisesRegex(ValueError,"resource stop",msg="sibling archive"):
                lite.entry.room(d)
        with patch.dict(lite.entry.L,output_B=lite.entry.RESERVE+lite.entry.EXPORT+120), \
                patch.object(lr,"reduce_run",side_effect=ValueError("already reducing")):
            with self.assertRaisesRegex(ValueError,"resource stop",msg="export reserve"):
                lr.export(self.root,RUN,self.root/"output")
        c=lite.Children(Context("pressure","step",RUN,T,d),Mock())
        with patch.object(lite,"sample",return_value=(0,(4<<30)+1)):
            with self.assertRaisesRegex(ValueError,"resource stop",msg="launcher RSS"):
                c.monitor()

    def test_export_budget(self):
        d=self.root/RUN
        d.mkdir()
        immutable(self.root/"series.json",{})
        parent=self.root/"exports"/RUN
        parent.mkdir(parents=True)
        (parent/"previous").write_bytes(bytes(41))
        with self.assertRaisesRegex(ValueError,"measured export path",msg="untracked export"):
            lite.entry.export_room(d,self.root/"untracked",1)
        with patch.dict(lite.entry.L,output_B=lite.entry.RESERVE+50):
            with self.assertRaisesRegex(ValueError,"resource stop",msg="repeated export"):
                lite.entry.export_room(d,parent/"another",10)
        with patch.object(lr,"reduce_run",return_value=(dict(faults=[],gaps=[],issues=[]),[dict(data="x"*100)])),patch.object(lite.entry,"EXPORT",30):
            with self.assertRaisesRegex(ValueError,"export budget",msg="materialized export"):
                lr.export(self.root,RUN,parent/"oversize")

    def test_suite_identity(self):
        import sys
        with patch.object(lite.entry,"sha",return_value="ok"):
            identity=lite.suite_pin()
        self.assertIn(str(lite.REPO/"i1/lite.py"),identity,"wrapper pin")
        self.assertIn(str(lite.REPO/"i1/lite_entry.py"),identity,"verifier pin")
        self.assertIn(str(Path(sys.executable).resolve()),identity,"runtime pin")
        path=self.root/"qualification-1"
        path.mkdir()
        immutable(path/"outcome.json",dict(pin="stub",passed=True,stages=list(lite.entry.STAGES)))
        with patch.object(lite.entry,"verify_stages"),patch.object(lite,"a6",return_value=(None,None,None)):
            with self.assertRaisesRegex(ValueError,"incomplete qualification",msg="summary only"):
                lite.qualification(self.root,"stub")

    def test_register(self):
        d=self.root/RUN
        d.mkdir()
        pin=immutable(d/"build.json",{"version":1})
        immutable(self.root/"direct-try-1.json",dict(run=RUN,slot="direct",pin=pin,attempt=1))
        for name in ("manifest","processes","classification"):
            immutable(d/(name+".json"),dict(run=RUN))
        with self.assertRaisesRegex(ValueError,"archive inventory",msg="archive binding"):
            lite.entry.register(self.root,pin)
        (self.root/"archive"/RUN).mkdir(parents=True)
        previous=lite.entry.register(self.root,pin)
        (d/"go").write_text(RUN)
        self.assertNotEqual(lite.entry.register(self.root,pin),previous,"release history")
        with self.assertRaisesRegex(ValueError,"attempt register",msg="across slots"):
            lite.entry.register(self.root,"stale")

    def test_proxy_schedule(self):
        d=self.root/RUN
        d.mkdir()
        ctx=Context("pressure","step",RUN,T,d)
        link=Mock()
        link.config.return_value={}
        link.verify.return_value=({},[])
        immutable(d/"link-config.json",{})
        immutable(d/"schedule.json",[1])
        with patch.object(lr,"a6",return_value=(None,link,None)):
            with self.assertRaisesRegex(ValueError,"proxy schedule",msg="bad schedule"):
                lr.proxy_inventory(ctx)

    def test_survivors(self):
        d=self.root/RUN
        d.mkdir()
        (d/"go").write_text(RUN)
        c=lite.Children(Context("pressure","step",RUN,T,d),Mock())
        c.children={"relay":Mock(returncode=1),"v0":Mock(returncode=None)}
        (d/"v0.quiet").touch()
        with patch.object(lite,"now",return_value=T),patch.object(c,"monitor"), \
             patch.object(c,"status",side_effect=lambda r:c.children[r].returncode):
            try:
                c.wait(["relay.quiet","v0.quiet"],T+10000)
            except ValueError:
                self.fail("premature peer kill")
        self.assertEqual(c.early,{"relay.quiet"},"retain child failure")

    def test_withhold(self):
        d=self.root/RUN
        d.mkdir()
        c=lite.Children(Context("pressure","step",RUN,T,d),Mock(first_loss=None))
        c.children={"relay":Mock()}
        with patch.object(c,"status",side_effect=[None,0]):
            self.assertEqual(c.withhold(ValueError("barrier timeout relay"),RUN),"barrier timeout","cooperative stop")
        self.assertTrue((d/"withheld").is_file() and (d/"withheld").read_text()==RUN,"written marker")
        self.assertEqual(c.log.put.call_count,1,"withholding journal")
        self.assertEqual(c.log.put.call_args.args[1],"setup_withheld","withholding event")

    def test_bad_telemetry(self):
        n=pressure()
        e=n.evidence
        x=dict(connection=1,scheduled=T,actual=T,inventory=False,missed=0,duplicate=False,
               lost=0,cwnd=1,delta=[0]*16,pending=[[0]*5]*3)
        e.reject_bin("relay",[1,T,"quinn_branch","relay",{"connection":1}])
        e.take("relay",[2,T,"stats","relay",x])
        self.assertFalse(e.stats[TAG][-1][-1],"bad branch batch")
        e.take("relay",[3,T+10000,"stats","relay",dict(x,scheduled=T+10000,actual=T+10000)])
        self.assertTrue(e.stats[TAG][-1][-1],"next clean batch")
        with self.assertRaisesRegex(ValueError,"sample alignment",msg="reject off-grid"):
            e.take("relay",[4,T+1,"stats","relay",dict(x,scheduled=T+1,actual=T+1)])

    def test_measured_room(self):
        d=self.root/RUN
        d.mkdir()
        immutable(self.root/"series.json",{})
        with patch.dict(lite.entry.L,output_B=lite.entry.RESERVE+2):
            with self.assertRaisesRegex(ValueError,"resource stop",msg="control budget"):
                lite.entry.room(d)
        with patch("i1.launch.exclusive") as lock,patch.object(lr,"write_export",return_value=0):
            lr.export(self.root,RUN,self.root/"exports"/RUN/"next")
            self.assertEqual(lock.call_count,1,"serialized exports")
