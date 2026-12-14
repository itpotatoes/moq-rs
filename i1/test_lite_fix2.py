"""R2 offline counterexamples. No live I1 entry, no link traffic."""
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase
from unittest.mock import patch

from i1.common import decode,g
from i1.lite_delay import cohort,point
from i1.lite_fixture import fixture,T,D,RUN
from i1.lite_reduce import export
from i1.records import Recorder
from i1.test_lite_fix import MASTER,PEER,TAG,pair,pressure
from i1.timing import report_row


class Evidence(TestCase):
    def test_quarantine(self):
        for case in ("prior","later","final","absent"):
            n=pressure()
            d=n.end
            s=n.evidence.settlement
            n.writers[PEER,6]=(1,66,0)
            def take(seq,t,kind,**x):
                s.take(PEER,seq,t,kind,x)
            def release(seq):
                take(seq,d+2,"quinn_branch",event=[d-1,0,4,6,0,0,0,0])
            def sample(seq,t,dead):
                rows=[[0]*5 for _ in range(3)]
                if dead:
                    take(seq-1,t+2,"pending_range",actual=t,span=[6,12,44,32,0])
                    rows[2]=[0,32,0,32,1]
                take(seq,t+2,"stats",actual=t,scheduled=t,inventory=True,ranges=int(dead),pending=rows)
            take(1,d-10,"offer",job=[66,0,0],n=32,**{"class":"report"})
            take(2,d-9,"poll",stage="Application",alias=66,group=0,object=0,stream=6,cursor=12,accepted=32,end=d-9)
            if case!="later":
                release(3)
            if case in ("prior","later"):
                sample(5,d,True)
            if case=="later":
                release(6)
            sample(7,d+3,False)
            if case=="final":
                sample(9,d+5,True)
            s.finish(PEER)
            w=s.watermarks[PEER]
            self.assertEqual(bool(n.faults),case!="absent","inventory contradiction")
            if case in ("prior","later"):
                self.assertIsNone(w["D_sample"],"contradictory D never reconstructed")
                self.assertIn((PEER,d),s.invalid,"same quarantine")
                self.assertIn((PEER,"D range boundary unknown"),n.gaps,"D gap")
                self.assertEqual(w["settled"]["actual"],d+3,"independent final")
            if case=="final":
                self.assertIn((PEER,"final meter fence"),n.gaps,"failed final fence")
                self.assertTrue(w["settled"].get("invalid"),"no final fallback")
                self.assertEqual(w["settled"]["actual"],d+5,"last attempted fence")
            if case=="absent":
                self.assertEqual(w["D_sample"]["proof"],"all accepted spans retired","independent proof")
                self.assertFalse(n.gaps)

    def test_tick_slip(self):
        n=pressure()
        t=n.ctx.t0_us+g(8)
        def read(at,slip):
            n.read("relay",[1,at,"tick_generation","relay",dict(index=24,scheduled=t,slip=slip)])
        with self.assertRaisesRegex(ValueError,"tick generation stamp",msg="wrong slip"):
            read(t+10,8)
        read(t+10,10)
        m=n.marks[1,0,0,24]
        self.assertEqual(m.get("generation_slip_us"),10,"aligned slip replay")
        self.assertEqual(m.get("generation"),t+10,"actual generation")

    def test_reset_join(self):
        for case in ("valid","missing","early","short","terminal","identity","unsealed","late"):
            n=pressure()
            e=n.evidence
            n.tags={TAG:1,PEER:2}
            n.seals["v0"]=dict(through=n.end+10,balances={})
            key=(1,66,0)
            n.readers[TAG,6]=n.writers[PEER,6]=key
            n.raw.add((TAG,6))
            n.retired.add((TAG,6))
            e.input_bytes[TAG,6]=44
            def take(role,kind,**x):
                e.take(role,[1,n.end+3,kind,role,dict(connection=1,**x)])
            if case=="early":
                with self.assertRaisesRegex(ValueError,"invalid drain reset",msg="strict reset issue"):
                    take("v0","reset",stream=6,object=1,cursor=44,reset=True,issued=n.end,code=0x10d)
                continue
            if case!="missing":
                take("v0","reset",stream=6,object=1,cursor=43 if case=="short" else 44,
                     reset=True,issued=n.end+1,code=0x10d)
            if case=="unsealed":
                n.seals.clear()
            if case=="late":
                e.drain_resets[PEER,6]=(n.end+4,44)
            if case!="terminal":
                try:
                    take("relay","rx_terminal",stream=6,cursor=44,peer_reset=True,drain_stop=True)
                except ValueError:
                    self.fail("bound drain accepted")
            if case=="identity":
                n.readers[TAG,6]=(1,0,0)
                with self.assertRaisesRegex(ValueError,"drain suffix identity",msg="bound report only"):
                    take("relay","report_suffix",received=0,expected=120,drain_stream=6)
                continue
            take("relay","report_suffix",received=0,expected=120,drain_stream=6)
            n.reconcile()
            self.assertEqual(TAG in e.bad_rx,case!="valid","paired post-D proof")
            if case=="terminal":
                self.assertIn(((TAG,6),"missing drain terminal"),n.gaps,"suffix requires terminal")
            if case in ("missing","short"):
                self.assertIn(((TAG,6),"unpaired drain reset"),n.gaps,"peer reset proof")

    def test_sealed_partial(self):
        put=Recorder.put
        cursor=0
        def change(log,at,kind,role,**x):
            nonlocal cursor
            if role=="v0" and x.get("stream")==6:
                if kind=="fin":
                    kind,at="reset",D+1
                    x.update(object=120,reset=True,code=0x10d,issued=D+1)
                if kind=="stopped":
                    return True
            if role=="relay":
                if x.get("stream")==6:
                    if kind=="input_span" and at==T+g(119)+6:
                        x["read"]-=20
                        cursor=x["cursor"]+x["read"]
                    if kind=="payload" and x["object"]==119:
                        x.update(bytes=12,remaining=20)
                    if kind=="receipt" and x["object"]==119 or kind=="report" and x["record"]["j"]==119:
                        return True
                    if kind=="rx_terminal":
                        at=D+2
                        x.update(cursor=cursor,peer_reset=True,drain_stop=True)
                    if kind=="rx_end":
                        at=D+2
                if kind=="report_suffix":
                    x.update(received=119,drain_stream=6)
                if kind=="receiver_inventory":
                    x.update(reads=119,attested=119)
            return put(log,at,kind,role,**x)
        with TemporaryDirectory() as tmp:
            root=Path(tmp)
            with patch.object(Recorder,"put",change):
                fixture(root)
            status=export(root,RUN,root/"out")
            result=load_summary(root/"out")
            self.assertEqual(status,0,(result["faults"][:2],result["gaps"][:2]))
            self.assertEqual(len(result["coverage"]),2,"both receivers remain covered")
            self.assertEqual(result["observations"],{"valid":479,"not_observed_by_cutoff":901},"surviving positives")
            self.assertEqual(result["commits"],119,"no partial commit")

    def test_operands(self):
        n=pressure()
        t=n.ctx.t0_us
        key=(1,66,0,0)
        pair(n,key,"v0",6)
        row=dict(key=key,sender="v0",receiver="relay",size=32,schedule=t,generation=t+2,offered=t+10,
                 first_app=t+40,last_positive=[t+39,t+40],accepted=32,handoff=t+42,
                 deadline="unknown",O="not_observed_by_cutoff",D="not_observed_by_cutoff")
        def metrics(**x):
            data=dict(row,**x)
            r=report_row(n,MASTER,0,0,data)
            return cohort({0:point(n,MASTER,data,r)},[0],n.end,True)["metrics"]
        for m in (metrics(),metrics(read=n.end+1,validated=n.end+2,commit=n.end+2,bytes=32)):
            self.assertEqual(m["generation_to_send_us"]["p50"],38,"generation independent of read")
            self.assertEqual(m["offer_to_send_us"]["p50"],30,"offer independent of read")
            self.assertEqual(m["send_to_read_us"]["n"],0,"receiver cutoff")
        self.assertEqual(len(m["send_to_read_us"]["late_audit"]),1,"late separately")
        m=metrics(read=t+50,validated=t+52,bytes=32,commit=t+49)
        r=report_row(n,MASTER,0,0,dict(row,read=t+50,validated=t+52,bytes=32,commit=t+49))
        self.assertEqual((r["read_delay_us"],r["commit_offset_us"],r["availability_delay_us"]),(10,None,None),"read without commit")
        self.assertEqual(m["send_to_read_us"]["n"],1,"independent read")
        self.assertEqual(m["send_to_commit_us"]["n"],0,"invalid commit")
        self.assertEqual(metrics(accepted=12)["offer_to_send_us"]["n"],1,"positive prefix")
        self.assertEqual(metrics(accepted=0)["offer_to_send_us"]["n"],0,"unproved send")
        self.assertEqual(metrics(generation=t+11)["generation_to_send_us"]["n"],0,"generation ordering")
        self.assertEqual(metrics(generation=t+11)["offer_to_send_us"]["n"],1,"generation independent offer")
        self.assertEqual(metrics(offered=t+41)["offer_to_send_us"]["n"],0,"FIFO ordering")
        self.assertEqual(metrics(ordinal=1)["offer_to_send_us"]["n"],0,"sender ordinal")
        self.assertEqual(metrics(first_app=n.end+1,last_positive=[n.end,n.end+1])["offer_to_send_us"]["n"],0,"sender cutoff")
        self.assertEqual(metrics(read=t+39,validated=t+52,bytes=32)["send_to_read_us"]["n"],0,"overlapping poll")
        self.assertEqual(metrics(read=t+50,validated=t+49,bytes=32)["schedule_to_read_us"]["n"],0,"read after validation")
        self.assertEqual(metrics(read=t+50,validated=t+52,bytes=32,attested_read=t+51)["schedule_to_read_us"]["n"],0,"conflict")
        n.coverage.clear()
        self.assertEqual(metrics()["offer_to_send_us"]["n"],1,"sender survives receiver gap")
        n.loaded.add("v0")
        self.assertEqual(metrics()["offer_to_send_us"]["n"],0,"missing sender seal")
        n.seals["v0"]=dict(through=n.end)
        self.assertEqual(metrics()["generation_to_send_us"]["n"],0,"sender generation provenance")
        self.assertEqual(metrics(sample_ref=3)["generation_to_send_us"]["n"],1,"sender sample")
        n.evidence.bad_jobs.add(key)
        self.assertEqual(metrics()["offer_to_send_us"]["n"],0,"bad sender poll")
        n.evidence.bad_jobs.clear()
        n.evidence.totals[key]=[{}]
        self.assertEqual(metrics()["offer_to_send_us"]["n"],0,"incomplete totals")
        n.evidence.totals.clear()
        n.seals["v0"]=dict(through=t+39)
        self.assertEqual(metrics()["offer_to_send_us"]["n"],0,"insufficient through")
        n.seals["v0"]=dict(through=n.end)
        n.bindings.clear()
        self.assertEqual(metrics()["offer_to_send_us"]["n"],0,"unbound sender")

    def test_batch(self):
        n=pressure()
        e=n.evidence
        t=n.ctx.t0_us
        x=dict(connection=1,scheduled=t,actual=t,inventory=False,missed=0,duplicate=False,
               lost=0,cwnd=1,delta=[0]*16,pending=[[0]*5]*3)
        e.denials[TAG].append((1,["cc"]))
        with self.assertRaisesRegex(ValueError,"future denial",msg="events precede closing batch"):
            e.take("relay",[1,t,"stats","relay",x])
        e.reject_bin("v0",[2,t+1000001,"poll_totals","v0",dict(connection=1,alias=66,group=0,object=30)])
        self.assertIn((1,66,0,30),e.bad_jobs,"poll identity rejected")
        e.invalidate_polls(PEER,[dict(start=t+999999)],t+1000001)
        self.assertEqual(e.bad_writes[PEER],{0,1},"crossing intervals")

    def test_pressure(self):
        for case in ("49","50","counter","totals","interval","edge","missing_poll"):
            with self.subTest(case=case),TemporaryDirectory() as tmp:
                root=Path(tmp)
                stressed(root,case)
                dest=root/"out"
                rc=export(root,RUN,dest)
                result=load_summary(dest)
                self.assertEqual(len((dest/"ledger.jsonl").read_bytes().splitlines()),1380,"complete ledger")
                self.assertEqual(result["observations"]["valid"],480,"independent positives")
                self.assertEqual(result["exercise"],case=="50","validated exposure")
                w=result["windows"]["2"]
                self.assertEqual(w["stats"]["blocks"],49 if case in ("49","counter") else 50,"occurrence credit")
                if case=="counter":
                    self.assertEqual(w["stats"]["skipped"],[99],"last bin quarantined")
                if case in ("interval","totals","edge"):
                    self.assertFalse(w["report"]["continuous"],"reverse writer coverage")
                if case=="missing_poll":
                    self.assertTrue(any(x[-1]=="writer order" for x in result["diagnostics"]),"scoped broken FIFO")
                    self.assertTrue(result["windows"]["1"]["report"]["continuous"],"independent prefix")
                    self.assertIsNone(w["report"]["exposed"],"broken sequence unknown")
                    self.assertEqual(w["report"]["scheduled"],list(range(60,90)),"scheduled preserved")
                self.assertEqual(rc,int(case not in ("49","50")),"damage exits nonzero")


def load_summary(dest):
    return decode((dest/"reduction.json").read_bytes())


def stressed(root,case):
    # One real outstanding visual. Bin 99 closes with the 3 s sample.
    put=Recorder.put
    branch=2
    count=0
    def change(log,at,kind,role,**x):
        nonlocal count,branch
        dt=at-T
        if role=="relay":
            job=[2,30,0]
            fields=dict(connection=1,session=1,peer=47805)
            if x.get("job")==job:
                return True
            if kind=="quinn_branch" and x["seq"]==3:
                x["seq"]=branch+1
            if kind=="stats":
                if dt==1000000:
                    assert put(log,at,"generator",role,**fields,job=job,skipped=False)
                    assert put(log,at,"offer",role,**fields,job=job,n=16416,**{"class":"visual"})
                if 1000000<=dt<4000000:
                    x["pending"]=[[16416,0,0,16416,1],[0]*5,[0]*5]
                if dt==4000000:
                    assert put(log,at,"abandon",role,**fields,job=job,bytes=16416)
                k=(dt-2000000)//10000-1
                if 0<=k<49 or k==99 and case!="49":
                    branch+=1
                    assert put(log,at,"quinn_branch",role,**fields,seq=branch,event=[at-100,0,5,0,0,0,8,0])
                    if k!=99 or case!="counter":
                        x["delta"][3]=x["delta"][6]=1
                        count+=1
                x["cumulative"][3]=x["cumulative"][6]=count
        if role=="v0" and x.get("object")==60:
            if case=="totals" and kind=="poll_totals":
                x["data"]["calls"]+=1
            if case=="missing_poll" and kind=="poll" and x["stage"]=="Application":
                return True
        if role=="v0" and kind=="writer_interval" and (case,dt) in (("interval",2010000),("edge",3000000)):
            return True
        return put(log,at,kind,role,**x)
    with patch.object(Recorder,"put",change):
        fixture(root)
