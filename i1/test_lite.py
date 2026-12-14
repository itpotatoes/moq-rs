"""A6-style launcher contracts, synthetic boundary cases and one immutable replay.

No media launcher, proxy or qualification process is invoked by these tests.
"""
from collections import Counter
import os
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

from i1 import lite
from i1.common import decode, digest, encode, g
from i1.evidence import Evidence
from i1.journal import Journal
from i1.launch import immutable, load
from i1.lite_reduce import LiteEvidence, check_leg, proxy_inventory, reduce_run, restore
from i1.native import Native
from i1.plan import create, read_master
from i1.schema import Context
from i1.score import reduce_viewer, object_rows

RUN = "000000000000001a"
T = 30000000
RECORDED = os.environ.get("I1_LITE_RECORDED")


class Contracts(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.enterContext(patch.object(lite.guard,"run",side_effect=self.inline))
        self.enterContext(patch.object(lite.guard,"clear"))

    def test_proxy(self):
        _,link,suite = lite.a6()
        self.assertEqual(list(suite.STAGES), ["latency","saturation","burst","high_peak"])
        self.assertEqual(suite.BIN, lite.BIN)
        for number,slot in enumerate(("step","pressure"),1):
            plan, _ = create(self.root, number, T, "I1-LITE", slot, 1, [], *lite.SLOTS[slot])
            spec,argv = lite.proxy(plan)
            self.assertEqual(argv[0], str(lite.BIN/"a5_ratecap"))
            self.assertEqual(spec["viewer"], 47802)
            self.assertEqual(spec["relay"], 47800)
            self.assertEqual(spec["port"], 47805)
            self.assertEqual(spec["bps"], 66000000 if slot=="step" else 13600000)
            self.assertEqual(spec["steps"], link.STEPS if slot=="step" else [])
            self.assertEqual([spec[k] for k in ("queue_bytes","delay_us","bucket_bytes")], [85000,10000,4096])
            roles = decode(plan.documents["relay.json"])
            self.assertEqual(roles["peers"]["127.0.0.1:47805"],"v0")
            self.assertNotIn("report_masks", roles)
            self.assertNotIn("127.0.0.1:47802", roles["peers"])
            d = plan.context.directory
            immutable(d/"link-config.json",spec)
            immutable(d/"schedule.json",spec["steps"])
            at = spec["t0_us"]
            events = [dict(down=True, received_us=at+1, service_us=at+10, queue_before=2, dropped=False, bytes=7),
                      dict(down=True, received_us=at+2, queue_before=85000, dropped=True, bytes=5),dict(down=False)]
            with patch.object(link,"verify",return_value=({},events)) as verify:
                result = proxy_inventory(plan.context)
                self.assertEqual(verify.call_count,1)
            self.assertEqual(result,dict(queue=[(1,9),(2,85000)],drops=[(2,5)],serviced=[(10,7)]))

    def test_qualification(self):
        stages = ["latency","saturation","burst","high_peak"]
        for i in (1,2):
            self.assertEqual(lite.qualification(self.root,"p"),i)
            path = self.root/f"qualification-{i}"
            path.mkdir()
            immutable(path/"outcome.json",dict(passed=False,pin="p",stages=stages[:1]))
        self.assertRaises(ValueError,lite.qualification,self.root,"p")
        for i,steps in enumerate((stages[:3],stages)):
            root = self.root/str(i)
            d = root/"qualification-1"
            d.mkdir(parents=True)
            immutable(d/"outcome.json",dict(passed=True,pin="p",stages=steps))
            self.assertRaises(ValueError,lite.qualification,root,"other")
            self.assertRaises(ValueError,lite.qualification,root,"p")

    def test_qualification_gate(self):
        with patch.object(lite,"pin",return_value={}), patch.object(lite,"suite_pin",return_value={}), \
             patch.object(lite,"budget",side_effect=ValueError("past gate")):
            for slot in ("step","pressure"):
                with self.assertRaisesRegex(ValueError,"qualification required"):
                    lite.launch(self.root,slot)

    def test_suite_wrapper(self):
        stages = ["latency","saturation","burst","high_peak"]
        calls = []
        suite = SimpleNamespace(STAGES=stages,stage=calls.append)
        with patch.object(lite,"a6",return_value=(None,None,suite)),patch.object(lite,"suite_pin",return_value={}), \
             patch.object(lite.entry,"authorize") as authorize,patch.object(lite,"pin",return_value={}), \
             patch.object(lite.entry,"artifacts",return_value={}),patch.object(lite.entry,"verify_stages"):
            lite.qualify(self.root)
            self.assertEqual(authorize.call_count,1,"suite dispatch")
            self.assertEqual(calls,stages,"stage action")
            self.assertEqual(lite.guard.clear.call_count,8,"before and after every stage")
            state = load(self.root/"qualification-1"/"outcome.json")
            self.assertTrue(state["passed"],"stage result")
            self.assertEqual(state["stages"],stages)
            self.assertEqual(state.get("protocol"),digest((self.root/"qualification-1"/"protocol.json").read_bytes()),"suite protocol hash")
            self.assertRaises(ValueError,lite.qualify,self.root)

    @patch.object(lite.entry,"authorize")
    @patch.object(lite.entry,"ordinary",return_value=True)
    def test_attempts(self,*mocks):
        for i in (1,2,3):
            self.assertEqual(lite.budget(self.root,"direct","p"),i)
            name = f"{i:016x}"
            d = self.root/name
            d.mkdir()
            immutable(self.root/f"direct-try-{i}.json",dict(run=name,pin="p",attempt=i))
            immutable(d/"processes.json",dict(setup_only=True,exits={"relay":1},error="setup"))
            lite.classify(self.root,name,"setup failure","withheld go")
            self.assertRaises(FileExistsError,lite.classify,self.root,name,"crashed","rewrite")
            self.assertRaises(ValueError,lite.budget,self.root,"direct","different")
        self.assertRaises(ValueError,lite.budget,self.root,"direct","p")

    def test_closed(self):
        d = self.root/RUN
        d.mkdir()
        immutable(d/"processes.json",dict(setup_only=True,exits={"relay":1},error="exit"))
        (d/"go").touch()
        for label in ("ran","setup failure"):
            self.assertRaises(ValueError,lite.classify,self.root,RUN,label,"already released")
        lite.classify(self.root,RUN,"crashed","after release")
        self.assertEqual(load(d/"classification.json")["label"],"crashed")
        immutable(self.root/"direct-try-1.json",dict(run=RUN,pin="p",attempt=1))
        self.assertRaises(ValueError,lite.budget,self.root,"direct","p")

    def test_early_setup(self):
        d = self.root/RUN
        d.mkdir()
        immutable(d/"manifest.json",dict(slot="functional"))
        log = dict(setup_only=False,commands={"relay":[]},exits={"relay":-15})
        self.assertFalse(lite.premedia(d, log))
        self.assertFalse(lite.premedia(d, dict(log,commands={"relay":[],"v0":[]})))
        (d/"listen.ready").touch()
        self.assertFalse(lite.premedia(d, log))

    def test_barrier(self):
        ctx = Context("lifecycle","direct",RUN,T,self.root/RUN)
        ctx.directory.mkdir()
        log = Mock()
        log.put.return_value = True
        c = lite.Children(ctx,log)
        c.children["relay"] = SimpleNamespace(pid=1,returncode=None)
        self.assertEqual(c.deadline,T-2000000)
        with patch.object(lite,"now",return_value=T-1),patch.object(lite,"sample",return_value=(17,19)):
            c.monitor()
            self.assertEqual(log.put.call_args.kwargs["usage"]["relay"],[17,19])
            with patch.object(c,"status",return_value=None):
                self.assertRaises(ValueError,c.wait,[])
        c.children["relay"].returncode=1
        with patch.object(lite,"now",return_value=T+4_000_000):
            self.assertRaises(ValueError,c.wait,["relay.quiet"],T+8_000_000)
        with patch.object(lite,"now",return_value=T+4_000_001):
            c.wait(["relay.quiet"],T+8_000_000)

    def test_carrier(self):
        sent = dict(sent=[105,3])
        received = dict(read=[90,1], unread=[10,1])
        counts = dict(in_bytes=105,out_bytes=100,queue_dropped_bytes=5,
                      in_datagrams=3,out_datagrams=2,queue_dropped_datagrams=1)
        check_leg(sent,received,counts)
        check_leg(dict(sent=[100,2]),received)
        self.assertRaises(ValueError,check_leg,sent,received)
        for key in counts:
            self.assertRaises(ValueError,check_leg,sent,received,dict(counts,**{key:counts[key]+1}))

    def test_range_time(self):
        ctx = Context("lifecycle","direct",RUN,T,self.root/RUN)
        plan,_ = create(self.root, 26, T, "I1-LITE", "functional", 1, [], "lifecycle")
        for offset in (-1,0,1):
            n = Native(ctx,decode(plan.documents["opportunities.json"]))
            tag = ("v0",1)
            n.writers[tag,6] = (1,66,0)
            s = n.evidence.settlement
            s.take(tag,1,T,"offer",{"job":[66,0,0],"n":32,"class":"report"})
            s.take(tag,2,T+1,"poll",dict(stage="Application",alias=66,group=0,object=0,
                                         stream=6,cursor=12,accepted=32,end=T+1))
            s.take(tag,3,T+5+offset,"stopped",dict(stream=6,status="ack"))
            s.take(tag,4,T+7,"pending_range",dict(actual=T+5,span=[6,12,44,32,0]))
            ok = s.take(tag,5,T+8,"stats",dict(actual=T+5,scheduled=T+4,ranges=1,
                                               pending=[[0]*5,[0]*5,[0,32,0,32,1]]))
            self.assertEqual(ok,offset>0)

    @patch.object(lite.entry,"authorize")
    def test_mock_launcher(self,authorization):
        # Exercise launch sequencing with no subprocess, listener or media.
        stages = []
        class Stub(lite.Children):
            def spawn(self, role, argv, fds=()):
                stages.append(role)
                self.children[role] = SimpleNamespace(returncode=0)
                self.commands[role] = [str(x) for x in argv]
                if len(fds)!=(2 if role=="relay" else 1):
                    raise ValueError("descriptor count")
            def wait(self, files, deadline=None):
                stages.append(files)
            def finish(self,failed):
                stages.append("failed" if failed else "closed")
        with patch.object(lite,"Children",Stub), patch.object(lite,"pin",return_value={}), \
             patch.object(lite,"a6",return_value=(Mock(),None,None)), patch.object(lite.time,"time_ns",return_value=26), \
             patch.object(lite.subprocess,"Popen",side_effect=AssertionError("unexpected process")), \
             patch("i1.plan.verify",return_value={}):
            rc = lite.launch(self.root,"functional")
        self.assertIsNone(rc)
        d = self.root/RUN
        roles = ["relay","shared","v0","v1","v2"]
        self.assertEqual(stages, ["relay",["listen.ready"],"shared",["upload.ready"],"v0","v1","v2",
                                  [r+".ready" for r in roles],[r+".quiet" for r in roles],"closed"])
        self.assertTrue((d/"go").exists() and (d/"drain").exists())
        self.assertEqual((d/"go").read_text(),RUN)
        proc = load(d/"processes.json")
        self.assertFalse(proc["setup_only"])
        self.assertEqual(set(proc["commands"]),set(roles))
        for role in roles:
            data = (self.root/"archive"/RUN/(role+".json")).read_bytes()
            self.assertEqual(proc["commands"][role][3],lite.digest(data),"role projection hash")
        lite.classify(self.root,RUN,"ran","mock only")
        self.assertRaises(ValueError,lite.budget,self.root,"functional",lite.digest(encode({})))

    @patch.object(lite.entry,"authorize")
    def test_proxy_bootstrap(self,authorization):
        # Command construction and teardown sequencing only. Stub every IO edge.
        old, link, suite = lite.a6()
        events = []
        class Stub(lite.Children):
            def spawn(self,role,argv,fds=()):
                events.append(role)
                self.children[role] = SimpleNamespace(pid=35,returncode=0)
                self.commands[role] = list(argv)
            def wait(self,files,deadline=None):
                events.append(tuple(files))
            def finish(self,failed):
                events.append("failed" if failed else "closed")
        with patch.object(lite,"Children",Stub), patch.object(lite,"pin",return_value={}), \
             patch.object(lite,"a6",return_value=(Mock(),link,suite)), patch.object(lite.time,"time_ns",return_value=26), \
             patch.object(lite,"suite_pin",return_value={}), patch.object(lite,"qualification",return_value=0), \
             patch.object(lite.os,"kill",side_effect=lambda pid,sig:events.append((pid,sig))), \
             patch.object(lite.subprocess,"Popen",side_effect=AssertionError("unexpected process")), \
             patch("i1.plan.verify",return_value={}):
            self.assertIsNone(lite.launch(self.root,"step"))
        d = self.root/RUN
        self.assertIn("proxy",events)
        self.assertIn(("link.ready",),events)
        self.assertEqual(events[-2:],[(35,15),"closed"])
        self.assertTrue((d/"schedule.json").exists())
        self.assertEqual(load(d/"schedule.json"),link.STEPS)
        self.assertEqual(load(d/"link-config.json")["port"],47805)

    def test_functional_budget(self):
        with self.assertRaisesRegex(ValueError,"integer outside"):
            create(self.root, 26, T, "other", "functional", 2, [], "lifecycle")
        with self.assertRaisesRegex(ValueError,"integer outside"):
            create(self.root, 27, T, "I1-LITE", "functional", 4, [], "lifecycle")

    def test_short_schedule(self):
        plan,pin = create(self.root, 26, T, "I1-LITE", "functional", 2, [], "lifecycle")
        master = read_master(plan,pin)
        self.assertIn("I1_SCOPE_v3_2.md",{Path(k).name for k in master["build"]["inputs"]})
        self.assertEqual(master["t0_us"]-T,20_000_000)
        self.assertEqual(master["limits"]["ready_us"],18_000_000)
        self.assertNotIn("report_masks",decode(plan.documents["shared.json"]))
        ledger = decode(plan.documents["opportunities.json"])
        truth = decode(plan.documents["truth.json"])
        self.assertRaises(ValueError,Journal.from_plan,dict(master,slot="direct"),ledger,truth,{})
        j = Journal.from_plan(master,ledger,truth,{})
        self.assertEqual(j.drain,4000000)
        tick = j.members[j.ticks[0]]
        tick.through = 6000000
        tick.receipts.append((2500000,1))
        row = next(object_rows(j))
        self.assertEqual((row["O"]["received"],row["D"]["received"]),(0,1))
        scores = reduce_viewer(j,0)
        self.assertEqual(scores["O"]["ticks"][0]["received"],0)
        self.assertEqual(scores["D"]["ticks"][0]["received"],1)

    def test_fences(self):
        ctx = Context("lifecycle","direct",RUN,T,self.root/RUN)
        plan,_ = create(self.root, 26, T, "I1-LITE", "functional", 1, [], "lifecycle")
        n = Native(ctx,decode(plan.documents["opportunities.json"]))
        e = LiteEvidence(n,{"hashes":{"v0.json":"hash"}},{"starts":{"v0":1}})
        n.evidence = e
        def add(kind,at,**fields):
            e.take("v0",[1,at,kind,"v0",fields])
        b = dict(start=2,opened=3,read=4,parsed=5,hash="hash",clock="CLOCK_MONOTONIC",workers=2,count=1)
        self.assertRaises(ValueError,add,"bootstrap",6,**dict(b,hash="bad"))
        add("bootstrap",6,**b)
        self.assertRaises(ValueError,add,"bootstrap",6,**b)
        arm = dict(port=47802,buffers=[8388608]*2,requested=4194304,inode=19,drops=0)
        self.assertRaises(ValueError,add,"socket_arm",7,**dict(arm,buffers=[1]*2))
        add("socket_arm",7,**arm)
        self.assertRaises(ValueError,add,"ready",T-1,sessions=1)
        add("ready",8,sessions=1)
        self.assertRaises(ValueError,add,"armed",T,t0=T)
        add("armed",9,t0=T)
        data = dict(port=47800,inode=19,drops=0,truncated=0,errors=0,overflow=False,
                    failed=[0,0],post=[0,0],stopped=False,phase="D",sequence=4)
        self.assertRaises(ValueError,add,"socket_counts",n.end,**dict(data,inode=20))
        self.assertRaises(ValueError,add,"socket_counts",n.end,**dict(data,drops=1))
        add("socket_counts",n.end,**data)
        tag = ("v0",1)
        n.tags[tag] = 5
        n.seals["v0"] = {"through":n.end+10}
        n.credit[tag,0].live.update([0,1])
        n.branches[tag,0] = ("infra",0,0)
        e.closed[tag] = n.end+1
        add("quiescent",n.end+2)
        add("socket_counts",n.end+3,**dict(data,sequence=5,stopped=True,phase="final"))
        with patch.object(Evidence,"audit"):
            e.audit()
        self.assertEqual(n.credit[tag,0].live,{1})
        self.assertEqual(e.socket[tag]["sequence"],5)
        e.counts["v0",47800,"final"]["at"] = n.end+1
        with patch.object(Evidence,"audit"):
            e.audit()
            self.assertNotIn(tag,e.socket)
            e.counts["v0",47800,"final"]["at"]=n.end+3
            e.audit()
        self.assertEqual(len(e.infra),1)
        e.socket[tag].update(sent=[10,2],read=[1,1])
        peer = ("relay",1)
        e.socket[peer] = dict(read=[10,2],unread=[0,0])
        n.samples[tag] = [0]*7+[9,2,1,1]
        e.carrier(tag,peer)
        self.assertIn((tag,"socket versus Quinn final counters"),n.gaps)
        self.assertEqual(e.deltas[0]["socket_minus_quinn_tx"],[1,0])

    def inline(self,root,action,work,*,wall_us,prestart_us=None):
        if prestart_us is None:
            return work()
        start=lite.now()
        return work(lite.guard.Prestart(root/f"guard-{start}.setup",action,start,start+prestart_us))


@unittest.skipUnless(RECORDED,"set I1_LITE_RECORDED to the preserved functional directory")
class Recorded(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        d = Path(RECORDED)
        cls.result, cls.rows = reduce_run(d.parent,d.name)

    def test_replay(self):
        r = self.result
        self.assertEqual(r["slot"],"functional")
        self.assertEqual((r["opportunities"],r["generated"],r["commits"],r["snapshots"],r["replayed"]),
                         (3826,1024,90,90,90))
        self.assertEqual((r["selected"],r["suppressed"]),(779,1753))
        self.assertEqual(r["observations"],{"valid":2073,"unknown":1753})
        self.assertEqual(len(set(row["key"] for row in self.rows)),3826)
        for row in self.rows:
            present = row.get("selected") is not False
            self.assertEqual("handoff" in row,present)
            self.assertEqual("validated" in row,present)
            self.assertEqual(row["D"],"valid" if present else "unknown")
        self.assertEqual([sum(x["receiver"]==v and x["D"]=="valid" for x in self.rows)
                          for v in ("v0","v1","v2")],[268,404,377])
        self.assertEqual(len(r["scores"]),3)
        self.assertEqual([x["D"]["pictures"][0]["viewer"] for x in r["scores"]],[0,1,2])
        self.assertEqual(len(r["delay"]),7)
        self.assertTrue(all(len(x["D"]["pictures"])==30 and len(x["D"]["ticks"])==90 for x in r["scores"]))
        self.assertEqual(r["score_faults"],[])
        self.assertEqual(len(r["startup"]),3)
        self.assertGreater(len(encode(r)),0)

    def test_archived_plan(self):
        d = Path(RECORDED)
        with patch("i1.lite_reduce.opportunities",return_value={"pictures":[]}):
            with self.assertRaisesRegex(ValueError,"pre-run ledger"):
                restore(d.parent,d.name)
        with patch("i1.lite_reduce.truth",return_value=(10,[[7]*420]*3,{})):
            with self.assertRaisesRegex(ValueError,"private truth"):
                restore(d.parent,d.name)

    def test_failure(self):
        r = self.result
        self.assertEqual(r["classification"]["label"],"crashed")
        self.assertIn(("launcher","abnormal exit"),r["gaps"])
        self.assertEqual(Counter(f[-1] for f in r["faults"]),{"integrity error":3,"ownership leak":1})
        self.assertEqual(len(r["unreleased_leases"]),33)
        self.assertEqual(len(r["ready"]),5)
        self.assertEqual(len(r["armed"]),5)
        self.assertFalse(r["seals"] or r["coverage"] or r["cuts"])
        self.assertEqual(len(r["settlement"]),8)
        for _,cut in r["settlement"]:
            self.assertEqual(cut["D"],cut["final"])
            self.assertEqual(cut["D_sample"]["proof"],"all accepted spans retired")
            for record in cut["D"].values():
                self.assertEqual(record["offered"],record["accepted"])

    def test_timing(self):
        timing = self.result["timing"]
        self.assertEqual((len(timing["reports"]),len(timing["pictures"])),(90,90))
        for r in timing["reports"]:
            self.assertTrue(r["paired"])
            self.assertEqual(r["accepted_B"],32)
            self.assertLessEqual(r["send_us"],r["read_us"])
            self.assertLessEqual(r["read_us"],r["commit_us"])
            self.assertIsNone(r["availability_delay_us"])
        for p in timing["pictures"]:
            self.assertEqual(p["decision_offset_us"],p["freeze_us"]-p["scheduled_us"])
            self.assertEqual(p["pts_us"],g(p["i"]))
            self.assertEqual(p["reason"],"uncertain first receipt")
            for lag in p["lags"]:
                self.assertEqual(lag["available"],"N/A" if lag["j"]<0 else "unknown")
                self.assertIsNone(lag["slack_us"])
