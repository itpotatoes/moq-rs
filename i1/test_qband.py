"""Offline v3.3 regression checks. No live generator, proxy, role or series directory."""
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest import TestCase
from unittest.mock import Mock, patch

from i1 import lite, lite_entry as entry, lite_qband as band, lite_reduce
from i1.common import digest, encode
from i1.launch import immutable, load
from i1.test_stage import T, generate

STAGES = ["latency", "saturation", "burst", "high_peak"]
LIMITED = "pass with limitation"
TEXT = "added one-way delay held within 10 ± 2 ms"
HOST = dict(load_milli=[1000,500,250], busy=[dict(pid=2,comm="test",ticks=4)])
PROXY = str(lite.BIN/"a5_ratecap")


class Band(TestCase):
    def setUp(self):
        self.temp = Path(self.enterContext(TemporaryDirectory()))
        _, self.link, original = lite.a6()
        self.suite = SimpleNamespace(**{k:getattr(original,k) for k in
            ("STAGES","RELAY","PROXY","VIEWER","WINDOWS","PEAK")}, stage=self.stage)
        self.enterContext(patch.object(lite,"a6",return_value=(Mock(),self.link,self.suite)))
        self.enterContext(patch.object(lite.subprocess,"Popen",side_effect=AssertionError("live process")))
        self.clear = self.enterContext(patch.object(lite.guard,"clear"))
        self.host = self.enterContext(patch.object(band,"host",return_value=HOST))
        self.old = {"commit":"base","files":{"i1/lite.py":"old","i1/schema.py":"same"}}
        self.build = {"commit":"new","files":{"i1/lite.py":"new","i1/schema.py":"same"}}
        self.identity = digest(encode(self.build))
        self.enterContext(patch.object(lite,"pin",return_value=self.build))
        self.expected = {PROXY:"proxy",str(band.SCOPE):band.SCOPE_SHA,str(lite.REPO/"i1/lite.py"):"new"}
        self.enterContext(patch.object(lite,"suite_pin",return_value=self.expected))
        self.output = self.enterContext(patch("builtins.print"))
        self.verify = getattr(entry,"verify_stage",None)
        self.enterContext(patch.object(entry,"verify_stage",side_effect=self.verify_stage,create=True))
        self.new_series()

    def new_series(self):
        self.root = root = self.temp/str(len(list(self.temp.iterdir())))
        root.mkdir()
        self.path = root/"qualification-3"
        self.calls, self.delays, self.errors = [], (), {}
        self.full = self.loss = False
        self.clear.reset_mock()
        self.host.reset_mock()
        direct = root/band.DIRECT
        direct.mkdir()
        (root/"archive"/band.DIRECT).mkdir(parents=True)
        base = immutable(direct/"build.json",self.old)
        immutable(root/"series.json",dict(root=str(root),series="I1-LITE",identity=base))
        immutable(root/"direct-try-1.json",dict(slot="direct",attempt=1,run=band.DIRECT,pin=base))
        for file in ("manifest.json","classification.json","processes.json"):
            immutable(direct/file,dict(run=band.DIRECT))
        (direct/"go").touch()
        for i in (1,2):
            d = root/f"qualification-{i}"
            d.mkdir()
            pin = {PROXY:"proxy",str(lite.REPO/"i1/lite.py"):"old"}
            protocol = immutable(d/"protocol.json",dict(pin=pin,stages=STAGES))
            immutable(d/"outcome.json",dict(pin=pin,protocol=protocol,passed=False,stages=[]))
        history = entry.register(root,base)
        self.enterContext(patch.object(band,"ROOT",root))
        self.enterContext(patch.object(band,"BASE",base))
        self.enterContext(patch.object(band,"HISTORY",history))
        self.approve("qualify",history)

    def approve(self, action, history=None):
        path = self.temp/("review-"+str(len(list(self.temp.iterdir()))))
        immutable(path,dict(root=str(self.root),identity=self.identity,action=action,
                            register=history or entry.register(self.root,self.identity)))
        self.enterContext(patch.object(entry,"REVIEW",path))

    def stage(self, name):
        """A6-style inputs and first failed assertion. Never call the UDP generator."""
        self.calls.append(name)
        d = self.suite.ROOT/name
        d.mkdir()
        if name in self.errors:
            raise ValueError(self.errors[name])
        if name != "latency" and not self.full:
            for file in entry.ARTIFACTS:
                immutable(d/file,{})
            return
        suite,link = self.suite,self.link
        rate,steps,_,_ = suite.STAGES[name]
        cfg = link.config(T,suite.RELAY,suite.PROXY,suite.VIEWER,rate,steps)
        immutable(d/"manifest.json",dict(config=cfg,argv=link.command(d,cfg),stage=name))
        immutable(d/"schedule.json",steps)
        for file in ("emulator.log","link.ready"):
            (d/file).touch()
        endpoints,events,rows = generate(name,suite,link)
        if name == "latency":
            for index,delay in enumerate(self.delays):
                endpoints["rx"][index][3] = endpoints["tx"][index][3]+delay
            if self.loss:
                del endpoints["rx"][1]
        (d/"endpoints.json").write_bytes(encode(endpoints))
        for file,data in (("link.jsonl",rows),("link.timing.jsonl",events)):
            with (d/file).open("xb") as f:
                for row in data:
                    f.write(encode(row))
        if name == "latency" and any(abs(x-10000)>1000 for x in self.delays):
            raise ValueError("delay tolerance")
        checks,observed = link.verify(d,cfg)
        entry.verify_traffic(name,suite,link,T,endpoints,observed,checks)
        link.save(d/"checks.json",checks)

    def verify_stage(self,path,name,*args,**kwargs):
        if name != "latency" and not self.full:
            return dict(verdict="pass")
        return self.verify(path,name,*args,**kwargs)

    def simulate(self, verdict, delays=()):
        self.delays = delays
        try:
            rc = lite._qualify(self.root)
        except (ValueError, OSError, TypeError, KeyError) as exc:
            self.fail("suite 3 rejected before sealing: "+str(exc))
        self.assertEqual(self.calls,STAGES,"four stage calls")
        self.assertEqual(self.clear.call_count,8,"each stage independently guarded")
        self.assertTrue((self.path/"outcome.json").is_file(),"sealed outcome")
        result = load(self.path/"outcome.json")
        self.assertEqual(result.get("verdict"),verdict,"band verdict")
        self.assertIs(result.get("passed"),verdict!="fail","accepted verdict")
        self.assertEqual(rc,int(verdict=="fail"),"suite exit")
        self.assertEqual(result.get("limitation"),TEXT if verdict==LIMITED else None,"limitation text")
        self.assertIn("after two failed suites",result.get("note",""),"adoption notice")
        self.assertEqual(result.get("stages"),STAGES,"complete stage list")
        self.assertEqual(set(result.get("stage_results",{})),set(STAGES),"four recorded results")
        for stage in STAGES:
            file = self.path/(stage+".result.json")
            self.assertTrue(file.is_file(),"individual stage record")
            self.assertEqual(load(file),result["stage_results"][stage],"matching result")
        protocol = load(self.path/"protocol.json")
        self.assertEqual(protocol.get("host"),HOST,"suite host")
        self.assertEqual(protocol.get("identity"),self.identity,"suite build")
        self.assertEqual(protocol.get("scope"),band.SCOPE_SHA,"scope pin")
        return result

    def test_edges(self):
        for delays, verdict in (((),"pass"),((11000,),"pass"),((11001,),LIMITED),
                                ((12000,),LIMITED),((12001,),"fail"),((11001,12000),LIMITED),
                                ((11001,11001,11001),"fail"),((10000,12001),"fail")):
            with self.subTest(delays=delays):
                self.new_series()
                result = self.simulate(verdict,delays)
                latency = result["stage_results"]["latency"]
                self.assertEqual(latency.get("probes"),60,"both directions")
                self.assertEqual(sorted(latency["above_11000_us"]),sorted(x for x in delays if x>11000),
                                 "combined probe count")

    def test_failures(self):
        for name,reason in zip(STAGES,("socket overflow","delivered rate","unverified preload","peak pressure")):
            with self.subTest(stage=name):
                self.new_series()
                self.errors[name] = reason
                result = self.simulate("fail",(11001,))
                self.assertIn(reason,result["stage_results"][name].get("error",""),"failure reason")
        self.new_series()
        self.loss = True
        result = self.simulate("fail",(11001,))
        self.assertIn("socket egress",result["stage_results"]["latency"]["error"],"other direction replay")

    def test_complete_replay(self):
        self.full = True
        result = self.simulate(LIMITED,(11001,12000))
        self.assertEqual(lite.qualification(self.root,self.expected),0,"verified suite 3")
        self.assertEqual(set(result["artifacts"]),set(STAGES),"all artifacts")
        checks = json.loads((self.path/"latency/checks.json").read_bytes())
        self.assertEqual([checks[k]["endpoint_delay_us"][0] for k in ("down","up")],[11001,12000],
                         "preserved latency values")
        (self.path/"burst/link.ready").write_bytes(b"changed")
        with self.assertRaisesRegex(ValueError,"stage integrity",msg="replay before shaping"):
            lite.qualification(self.root,self.expected)

    def test_budget(self):
        previous = [(self.root/f"qualification-{n}/outcome.json").read_bytes() for n in (1,2)]
        for verdict,delays in (("pass",()),(LIMITED,(11001,)),("fail",(12001,))):
            with self.subTest(verdict=verdict):
                self.new_series()
                self.simulate(verdict,delays)
                self.assertEqual(previous,[(self.root/f"qualification-{n}/outcome.json").read_bytes()
                                          for n in (1,2)],"prior failures immutable")
                with self.assertRaisesRegex(ValueError,"unreviewed register",msg="spent review"):
                    entry.authorize(self.root,"qualify",self.identity)
                self.approve("qualify")
                with self.assertRaisesRegex(ValueError,"exhausted|already qualified",msg="no suite four"):
                    lite._qualify(self.root)
                self.assertEqual(self.calls,STAGES,"no repeat stage")
                fourth = self.root/"qualification-4"
                fourth.mkdir()
                for file in ("protocol.json","outcome.json"):
                    immutable(fourth/file,{})
                with self.assertRaisesRegex(ValueError,"suite register",msg="fourth suite forbidden"):
                    entry.register(self.root,self.identity)

    def test_binding(self):
        try:
            history = entry.register(self.root,self.identity)
        except ValueError as exc:
            self.fail("historical register rejected: "+str(exc))
        self.assertEqual(history,band.HISTORY,"historical register")
        self.assertEqual(lite.qualification(self.root,self.expected),3,"single extension")
        for key in (PROXY,str(band.SCOPE)):
            with self.assertRaisesRegex(ValueError,"v3.3",msg="protocol pin"):
                lite.qualification(self.root,dict(self.expected,**{key:"changed"}))
        with patch.object(band,"ROOT",self.temp):
            with self.assertRaises(ValueError,msg="other root"):
                lite.qualification(self.root,load(self.root/"qualification-1/outcome.json")["pin"])
        self.build["files"]["i1/schema.py"] = "different"
        with self.assertRaisesRegex(ValueError,"changed inputs",msg="frozen workload"):
            band.check_build(self.root,self.build)
        with patch.object(band,"BASE","wrong"):
            with self.assertRaisesRegex(ValueError,"direct build",msg="exact baseline"):
                band.check_build(self.root,self.build)
        (self.root/"qualification-2/protocol.json").rename(self.root/"moved")
        immutable(self.root/"qualification-2/protocol.json",{})
        with self.assertRaisesRegex(ValueError,"two failures",msg="exact prior history"):
            entry.register(self.root,self.identity)

    def test_review(self):
        self.simulate("pass")
        with self.assertRaisesRegex(ValueError,"suite 3 build",msg="same reviewed build"):
            entry.register(self.root,"replacement")
        self.approve("direct")
        with self.assertRaisesRegex(ValueError,"review the v3.3 build",msg="direct stays closed"):
            entry.authorize(self.root,"direct",self.identity)
        self.approve("pressure")
        with self.assertRaisesRegex(ValueError,"reviewed inputs",msg="review is slot specific"):
            entry.authorize(self.root,"step",self.identity)
        self.new_series()
        file = self.root/"qualification-1/outcome.json"
        original = load(file)
        file.rename(self.root/"first")
        immutable(file,dict(original,passed=True))
        with self.assertRaisesRegex(ValueError,"two failed suites",msg="previous failures required"):
            lite.qualification(self.root,self.expected)

    def test_build_gate(self):
        self.build["files"]["i1/schema.py"] = "changed"
        self.identity = digest(encode(self.build))
        self.approve("qualify",band.HISTORY)
        with self.assertRaisesRegex(ValueError,"changed inputs",msg="before suite reservation"):
            lite._qualify(self.root)
        self.assertFalse(self.path.exists(),"no changed-input reservation")
        self.build["files"]["i1/schema.py"] = "same"
        self.identity = digest(encode(self.build))
        self.approve("qualify")
        self.simulate("pass")
        self.approve("step")
        self.build["files"]["i1/schema.py"] = "changed"
        with self.assertRaisesRegex(ValueError,"changed inputs",msg="shape input check"):
            lite._launch(self.root,"step",Mock())

    def test_forged_pass(self):
        result = self.simulate("fail",(12001,))
        file = self.path/"outcome.json"
        file.rename(self.root/"failed")
        immutable(file,dict(result,passed=True,verdict="pass"))
        with self.assertRaisesRegex(ValueError,"suite 3 verdict",msg="failed probes independently block entry"):
            lite.qualification(self.root,self.expected)

    def test_tamper(self):
        result = self.simulate(LIMITED,(12000,))
        file = self.path/"outcome.json"
        for key,value,reason in (("verdict","pass","verdict"),("limitation",None,"verdict"),
                                 ("note","","verdict"),("stage_results",{},"evidence"),
                                 ("pin",{},"exhausted")):
            file.rename(self.root/key)
            immutable(file,dict(result,**{key:value}))
            with self.assertRaisesRegex(ValueError,reason,msg="recomputed "+key):
                lite.qualification(self.root,self.expected)
        file.rename(self.root/"last")
        immutable(file,result)
        stage = self.path/"latency.result.json"
        stage.rename(self.root/"latency")
        immutable(stage,{})
        with self.assertRaisesRegex(ValueError,"evidence",msg="per-stage proof"):
            lite.qualification(self.root,self.expected)

    def test_wall(self):
        with patch.object(lite,"now",side_effect=[1,45_000_001]):
            result = self.simulate("fail")
        self.assertEqual(result.get("error"),"suite wall","45 s stop")

    def test_grades(self):
        for down,up in (([10000]*29,[10000]*31),([10000]*30,[10000]*29)):
            with self.assertRaisesRegex(ValueError,"60 latency probes",msg="30 each way"):
                band.latency(dict(down=dict(endpoint_delay_us=down),up=dict(endpoint_delay_us=up)))
        results = {s:dict(verdict="pass") for s in STAGES}
        del results["high_peak"]
        self.assertFalse(band.decision(results)["passed"],"missing stage")
        results["high_peak"] = dict(verdict=LIMITED)
        self.assertFalse(band.decision(results)["passed"],"only latency can be limited")
        for value,expected in ((8999,"fail"),(9000,"pass")):
            grade = band.latency(dict(down=dict(endpoint_delay_us=[value]*30),
                                      up=dict(endpoint_delay_us=[10000]*30)))
            self.assertEqual(grade["verdict"],expected,"A6 lower bound")

    def test_unclean(self):
        # An unknown child status is a guard failure. Never launch another stage or suite.
        with patch.object(self.suite,"stage",side_effect=ChildProcessError) as stage:
            try:
                with self.assertRaises(ChildProcessError,msg="unknown child escapes"):
                    lite._qualify(self.root)
            except ValueError as exc:
                self.fail("suite 3 not available: "+str(exc))
            self.assertEqual(stage.call_count,1,"stop on lost child")
        self.assertTrue(self.path.is_dir(),"consumed reservation")
        with self.assertRaisesRegex(ValueError,"missing artifact",msg="incomplete suite blocks approval"):
            entry.register(self.root,self.identity)

    def test_isolation(self):
        previous = load(self.root/"qualification-1/outcome.json")["pin"]
        with patch.object(band,"ROOT",self.temp):
            with self.assertRaisesRegex(ValueError,"exhausted",msg="ordinary two-suite limit"):
                lite.qualification(self.root,previous)
            self.path.mkdir()
            with self.assertRaisesRegex(ValueError,"suite register",msg="no suite 3 in any other root"):
                entry.register(self.root,band.BASE)
        self.new_series()
        with patch.object(self.suite,"STAGES",dict.fromkeys(reversed(STAGES))):
            with self.assertRaisesRegex(ValueError,"suite 3 protocol",msg="fixed generator order"):
                lite._qualify(self.root)

    def test_shaped(self):
        class Stub(lite.Children):
            def spawn(self,role,argv,fds=()):
                self.children[role] = SimpleNamespace(pid=35,returncode=0)
                self.commands[role] = list(argv)
            def wait(self,*args):
                pass
            def finish(self,failed):
                pass
        for verdict,delays in (("pass",()),(LIMITED,(12000,)),("fail",(12001,))):
            self.new_series()
            self.simulate(verdict,delays)
            with self.subTest(verdict=verdict):
                for i,slot in enumerate(("pressure","step"),1):
                    self.approve(slot)
                    run = f"{i:016x}"
                    attempt = self.root/(slot+"-try-1.json")
                    with patch.object(lite,"Children",Stub),patch.object(lite.os,"kill"), \
                            patch.object(lite.time,"time_ns",return_value=i),patch.object(lite,"preflight"), \
                            patch("i1.plan.verify",return_value={}):
                        if verdict == "fail":
                            with self.assertRaisesRegex(ValueError,"exhausted",msg="failed gate"):
                                lite._launch(self.root,slot,Mock())
                            self.assertFalse(attempt.exists(),"blocked before reservation")
                            continue
                        self.assertIsNone(lite._launch(self.root,slot,Mock()),"accepted shaped entry")
                        self.assertIn("qualification",load(self.root/run/"manifest.json"),"manifest verdict")
                        self.assertIn("host",load(self.root/run/"manifest.json"),"manifest sample")
                        lite.classify(self.root,run,"ran","stub")
                    d = self.root/run
                    for path in (attempt,d/"manifest.json",d/"processes.json",d/"classification.json"):
                        record = load(path)
                        evidence = record.get("qualification",{})
                        self.assertEqual(evidence.get("verdict"),verdict,"shaped verdict "+path.name)
                        self.assertEqual(evidence.get("limitation"),TEXT if delays else None,"shaped limitation")
                        self.assertIn("after two failed suites",evidence.get("note",""),"shaped scope")
                        self.assertEqual(record.get("host"),HOST,"shaped host "+path.name)
                    with patch("i1.plan.verify",return_value={}):
                        lite_reduce.restore(self.root,run)
                    self.assertEqual(self.host.call_count,i+1,"fresh host sample")
                    self.assertTrue(any(c.args[0]==evidence for c in self.output.call_args_list),
                                    "entry notice")
                    with self.assertRaisesRegex(ValueError,"slot closed",msg="one release"):
                        self.approve(slot)
                        lite.budget(self.root,slot,self.identity)

    @patch("i1.plan.verify",return_value={})
    def test_reduction(self,verify):
        from i1.lite_fixture import fixture, RUN
        root = self.temp/"pressure"
        root.mkdir()
        fixture(root)
        path = root/"qualification-3"
        path.mkdir()
        outcome = immutable(path/"outcome.json",dict(passed=True,verdict=LIMITED,limitation=TEXT,note=band.NOTE))
        with patch.object(band,"ROOT",root):
            fields = dict(qualification=dict(suite=3,scope=band.SCOPE_SHA,outcome=outcome,
                                              verdict=LIMITED,limitation=TEXT,note=band.NOTE))
            for file in (root/"pressure-try-1.json",root/RUN/"manifest.json"):
                data = load(file)
                file.rename(file.with_suffix(".initial"))
                immutable(file,dict(data,host=HOST,**fields))
            try:
                lite_reduce.write_export(root,RUN,root/"replay")
            except ValueError as exc:
                self.fail("shaped replay rejected: "+str(exc))
            result = json.loads((root/"replay/reduction.json").read_bytes())
            self.assertEqual(result.get("qualification"),fields["qualification"],"export qualification")
            self.assertEqual(result.get("host"),HOST,"export load")
            self.assertTrue(any(c.args[0]==fields["qualification"] for c in self.output.call_args_list),
                            "export notice")


class Host(TestCase):
    def test_scope_pin(self):
        with patch.object(entry,"sha",return_value="stub"):
            pins = lite.suite_pin()
        self.assertIn(str(band.SCOPE),pins,"scope in protocol")
        self.assertIn(str(lite.REPO/"i1/lite_qband.py"),pins,"band code in protocol")

    def test_snapshot(self):
        with TemporaryDirectory() as tmp:
            pid = Path(tmp)/"7"
            pid.mkdir()
            fields = [0]*20
            fields[11],fields[12],fields[19] = 3,4,77
            path = pid/"stat"
            path.write_text("7 (other (worker)) "+" ".join(map(str,fields)))
            with patch.object(Path,"glob",return_value=[path,pid/"vanished"]), \
                    patch.object(band.os,"getpid",return_value=9):
                self.assertEqual(band.snapshot(),{(7,77):("other (worker)",7)},"CPU and process identity")
            with patch.object(Path,"glob",return_value=[path]),patch.object(band.os,"getpid",return_value=7):
                self.assertEqual(band.snapshot(),{},"exclude worker")

    def test_sample(self):
        a = {(1,1):("busy",2),(2,2):("idle",1),(3,3):("old",4)}
        b = {(1,1):("busy",8),(2,2):("idle",1),(3,4):("new",8)}
        with patch.object(band,"snapshot",side_effect=[a,b]),patch.object(band.time,"sleep") as wait, \
                patch.object(band.os,"getloadavg",return_value=(1.25,2,3.5)):
            sample = band.host()
        self.assertEqual(sample["busy"],[dict(pid=1,comm="busy",ticks=6)],"positive CPU deltas only")
        self.assertEqual(sample["load_milli"],[1250,2000,3500],"load averages")
        self.assertEqual(wait.call_args.args,(.45,),"sample interval")


class Egress(TestCase):
    def setUp(self):
        _, self.link, self.suite = lite.a6()
        self.endpoints, self.events, _ = generate("latency",self.suite,self.link)

    def check(self):
        checks = dict(down={},up={})
        entry.verify_traffic("latency",self.suite,self.link,T,self.endpoints,self.events,checks,banded=True)
        return checks

    def test_post_send(self):
        # Match the observed downlink inversion and exercise its uplink counterpart.
        for j in (24,25):
            tx = self.endpoints["tx"][j][3]
            self.events[j].update(received_us=tx+(10 if j==24 else 17), service_us=tx+17,
                                  sent_us=tx+10_091)
            self.endpoints["rx"][j][3] = tx+10_084
        try:
            checks = self.check()
        except ValueError as exc:
            self.fail("valid receipt before post-send sample rejected: "+str(exc))
        for side in ("down","up"):
            self.assertEqual(checks[side]["endpoint_delay_us"][12],10_084,"RX minus TX")

    def test_due(self):
        self.events[0]["sent_us"] += 7
        try:
            self.check()
        except ValueError as exc:
            self.fail("receipt at propagation boundary rejected: "+str(exc))

    def test_early(self):
        # Still inside the delay band and after ingress + delay. Only dequeue exposes it.
        self.events[24]["service_us"] += 17
        self.events[24]["sent_us"] += 17
        self.endpoints["rx"][24][3] += 16
        with self.assertRaisesRegex(ValueError,"socket egress",msg="one microsecond early"):
            self.check()

    def test_sequence(self):
        rx = self.endpoints["rx"]
        # Equal timestamps keep the reordered tail monotone and past both due times.
        for row in rx[-3:]:
            row[3] = rx[-1][3]
        self.check()
        for defect,tail in (("missing",rx[-3:-1]),("duplicate",rx[-3:]+[rx[-1]]),
                            ("reordered",rx[-3:][::-1])):
            with self.subTest(defect=defect):
                self.endpoints["rx"] = rx[:-3]+tail
                with self.assertRaisesRegex(ValueError,"socket egress loss or reordering",msg=defect):
                    self.check()

    def test_drop(self):
        endpoints,events,rows = generate("burst",self.suite,self.link)
        checks = dict(down=rows[0]["stats"],edges=[dict(offset_us=500000,backlog=1,first_service_us=1)])
        entry.verify_traffic("burst",self.suite,self.link,T,endpoints,events,checks)
        j = next(i for i,e in enumerate(events) if e["dropped"])
        endpoints["rx"].append([*endpoints["tx"][j][:3],endpoints["rx"][-1][3]])
        with self.assertRaisesRegex(ValueError,"socket egress loss or reordering",msg="received a drop"):
            entry.verify_traffic("burst",self.suite,self.link,T,endpoints,events,checks)
