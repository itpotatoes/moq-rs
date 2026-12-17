"""Native order, not equal clocks, identifies the lifecycle B fence."""
from collections import defaultdict
from dataclasses import replace
from types import SimpleNamespace
from unittest import TestCase
from i2 import schema as c
from i2.entry import witnesses
from i2.tests.entry.test_barrier_evidence import B, CANCEL


def captured(change=""):
    cap = SimpleNamespace(attempt=B, time=SimpleNamespace(drain_us=20),
                          cert=defaultdict(set), rows={"relay": []}, native_ref={}, physical={})
    header = c.Header.for_attempt(B,"relay")
    session = c.Session(B.run, 2, 1, 3)

    def job(key):
        b = c.Incarnation(session,"viewer_to_relay","relay_to_viewer",2*key.tier,
                          2*key.tier,2*key.tier+1,f"pc.t{key.tier//2}.base")
        return c.PhysicalKey(key,b,1,c.Location(key.index,0))

    def put(n, record, producer="W2"):
        seq = len(cap.rows["relay"])+1
        cap.rows["relay"].append(c.Event(header,seq,10,producer,record))
        key = c.Ref("relay",seq)
        cap.native_ref[key] = c.Ref("relay",n)
        return key

    def at(n):
        return c.Order(10,n,"relay")

    target, pending = job(CANCEL), job(replace(CANCEL,tier=11))
    put(1,c.Admission(target,None,None,None,at(1)))
    unopened = put(2,c.Admission(pending,None,None,None,at(2)))
    put(3,c.Charge(pending,"visual",2,"acquire",80,at(3)))
    if change != "no_open":
        put(4,c.Poll(target,"Open",7,at(4),10,0,0,0,"acquired",False,0),"W3")
    put(5,c.Barrier(CANCEL,"open_before_prefix"))
    put(9 if change=="late" else 6,c.Charge(pending,"visual",2,"release",80,at(6)))
    put(7,c.Barrier(pending.logical if change=="foreign" else CANCEL,"cancel_v1"))
    join = put(4 if change=="early" else 8,c.Join(1,5,None,None,"cancelled",at(8),15))
    put(10,c.Join(0,5,None,None,"cancelled",at(10),15))
    if change=="prefix":
        put(11,c.Poll(target,"Prefix",7,at(11),10,0,1,1,"progress",False,0),"W3")
    if change=="work":
        put(11,c.Poll(pending,"Open",None,at(11),10,0,0,0,"pending",False,0),"W3")
    if change=="other_slot":
        cap.attempt = replace(B,slot=replace(B.slot,fixture=c.Fixture.LIFE_A))
    for i,v in enumerate((1,1,0,2)):
        put((6,8,9,10)[i],c.GateInput(replace(pending.logical,viewer=v),c.Ref("relay",1),at(12+i),True))
    if change=="admitted":
        put(14,c.Admission(job(replace(CANCEL,tier=13)),None,None,None,at(14)))
    if change.startswith("reset"):
        work = pending if change == "reset_object" else target
        put(16,c.Poll(work,"Reset",7,at(16),10,0,0,0,"reset",False,0),"W3")
        cap.physical[2,7,0,"relay_to_viewer"] = target
        cap.bindings = {(2,target.binding.alias):target.binding}
        if change == "reset_inc":
            cap.bindings[2,target.binding.alias] = replace(target.binding, incarnation=99)
        sent = dict(stream=7,object=0,cursor=0,code=0x10c,issued=10,reset=True)
        if change == "reset_code":
            sent["code"] = 0x10e
        cap.links = {("relay",2):[(17,10,"reset",sent)]}
        return cap
    witnesses.barriers(cap)
    return cap.cert,join,unopened


class Cancellation(TestCase):
    def test_certified(self):
        cert,join,pending = captured()
        self.assertEqual(cert["join_cancel"],{join})
        self.assertEqual(cert["cancel_before_open"],{pending})

    def test_scope(self):
        for change in ("foreign","no_open","prefix","other_slot"):
            with self.subTest(change=change):
                cert,_,_ = captured(change)
                self.assertFalse(bool(cert["join_cancel"] | cert["cancel_before_open"]))
        for change in ("early","late","work"):
            with self.subTest(change=change):
                cert,join,pending = captured(change)
                self.assertEqual(cert["join_cancel"],set() if change=="early" else {join})
                self.assertEqual(cert["cancel_before_open"],{pending} if change=="early" else set())

    def test_gate_fence(self):
        cert,_,_ = captured()
        self.assertEqual(cert["closed_gate"],{c.Ref("relay",11)})
        self.assertEqual(captured("admitted")[0]["closed_admission"],{c.Ref("relay",14)})
        for change in ("foreign","no_open","prefix","other_slot"):
            self.assertFalse(captured(change)[0]["closed_gate"])

    def test_after_cancel(self):
        from i2.replay.work import Work
        from i2.tests.replay.support import Events, T, RUN, binding
        from i2.replay.choice import g

        def replay(v=1, after=True, admit=False, fixture="barrier"):
            f = Events(fixture)
            i = 4
            k = replace(CANCEL,slot_id=f.slot,viewer=v)
            at = T+g(i)
            def order(n):
                return c.Order(at,n,"relay")
            anchor = f.emit(c.Anchor(v,i,c.Ref("source",1),c.Ref("source",2),order(1)))
            version = c.IntentVersion(RUN,v,i,1,"actual")
            tr = f.emit(c.DecisionTrigger(version,"scheduled",order(2),at,0,c.Use.IGNORE,at,None,None))
            intent = c.Intent(version,tr,None,None,None,16,(9,10),"FULL",order(3),True,False,None)
            dec = f.emit(intent,at)
            join = f.emit(c.Join(v,i,anchor,dec,"activated",order(4),at+150000))
            up = replace(k,viewer=None)
            b = binding(18,"pc.t4.base",18,c.Session(RUN,v+1,1,3))
            work = c.PhysicalKey(k,b,1,c.Location(i,0))
            gate = f.emit(c.GateInput(k,tr,order(5),True))
            cert = {"closed_gate":{gate}} if after else {}
            if admit:
                a = f.emit(c.Admission(work,None,join,tr,order(6)))
                cert["closed_admission"] = {a}
            t = f.trace()
            ns = SimpleNamespace
            decisions = ns(choices={(v,i):(ns(layers=(9,10),shadow_only=False),intent)},
                           records={(v,i):t.by_ref[dec]},anchors={(v,i):t.by_ref[anchor]})
            wire = ns(sub=False,complete=True,bindings={b},installs={},fences={})
            Work(t,{k:64},wire,decisions,ns(positive={up:[(None,tr)]}),cert)
            return {x.witness for x in t.checks}

        self.assertNotIn("first_ready",replay())
        self.assertIn("first_ready",replay(after=False))
        self.assertIn("first_ready",replay(fixture="life"))
        for v in (0,2):
            self.assertIn("first_ready",replay(v))
        self.assertIn("authorized_admission",replay(admit=True))
        self.assertIn("authorized_admission",replay(after=False,admit=True))

    def test_reset_join(self):
        from i2.capture import integrate
        def prove(variant):
            cap = captured(variant)
            if variant=="reset_absent":
                cap.rows["relay"].pop(6)
            if variant=="reset_other":
                cap.attempt = replace(B,slot=replace(B.slot,fixture=c.Fixture.LIFE_A))
            sid = 11 if variant=="reset_stream" else 7
            end = dict(action="abort",cursor=0,result="read_error",actual=9 if variant=="reset_before" else 10)
            span = dict(stream=sid,cursor=0,read_at=end["actual"],reset_code=0x10c,error=True)
            if variant == "reset_read":
                span["reset_code"] = 0x10e
            return integrate.prove_v1_reset(cap,sid,end,[span])
        self.assertEqual(prove("reset"),(7,0,10))
        for variant in ("absent","other","stream","object","inc","code","before","read"):
            with self.subTest(variant=variant), self.assertRaises(ValueError):
                prove("reset_"+variant)

    def test_provisional_receiver(self):
        from i2.capture import integrate, receiver
        from i2.tests.replay.support import attempt
        session = c.Session(B.run,2,1,3)
        way = "relay_to_viewer"
        raw = c.RawStream(session,way,7)

        def errors(which, evidence):
            h = c.Header.for_attempt(attempt(which),"v1")
            events = [c.Event(h,i,10,"W4",c.RawIO(raw,i,a,0,0,None,r))
                      for i,(a,r) in enumerate((("accept","ok"),("abort","read_error")),1)]
            native = tuple((c.Ref("v1",e.seq),e.seq,7,10,e.record.action,0,0,e.record.result) for e in events)
            fence = receiver.Fence(1,20,2,((7,0),),0,0,True,ingress_through=19,
                                   stop_cause="drain",native=native,children_ok=True)
            endpoint = receiver.Endpoint(session,way,20,(),())
            return receiver.Receiver(session,way,h,events,integrate.seal(h,events,20).seal,
                                     fence,(),(),endpoint,endpoint.digest(),v1_resets=evidence).errors

        self.assertFalse(errors("barrier",{(7,0,10)}))
        for which,evidence in (("life",{(7,0,10)}),("barrier",set()),("barrier",{(11,0,10)})):
            self.assertIn("child interrupted",errors(which,evidence))

    def test_receiver_routing(self):
        from i2.capture import integrate, receiver
        cap = object.__new__(integrate.Capture)
        session = c.Session(B.run,2,1,3)
        native = []
        spans = []
        for i,(action,result) in enumerate((("accept","ok"),("abort","read_error")),1):
            native.append((c.Ref("v1",i),i,7,10,action,0,0,result))
            spans.append((i,10,"i2_raw",dict(io_seq=i,stream=7,actual=10,action=action,
                                               result=result,cursor=0,length=0)))
        fence = receiver.Fence(1,20,2,((7,0),),0,0,True,ingress_through=19,
                               stop_cause="drain",native=tuple(native),children_ok=True)
        cap.links = {("v1",2):spans}
        cap.sources = {"v1":SimpleNamespace(seal={"status":"closed"})}
        cap.receiver_fence = lambda role,n: fence
        cap.sessions, cap.headers = {2:session}, {"v1":c.Header.for_attempt(B,"v1")}
        cap.rows, cap.withdrawals, cap.bindings = {"v1":[]}, {("v1",2):set()}, {}
        cap.v1_resets = set()
        endpoint = receiver.Endpoint(session,"relay_to_viewer",20,(),())
        self.assertIn("child interrupted",cap.receiver("v1",2,endpoint,endpoint.digest()).errors)
        sent = captured("reset")
        end = spans[1][3]
        read = dict(stream=7,cursor=0,read_at=10,reset_code=0x10c,error=True)
        cap.v1_resets.add(integrate.prove_v1_reset(sent,7,end,[read]))
        self.assertFalse(cap.receiver("v1",2,endpoint,endpoint.digest()).errors)
