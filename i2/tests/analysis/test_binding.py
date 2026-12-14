"""W7 joins on sealed invented W5 histories. No native treatment claim."""
from dataclasses import replace
import unittest

from i1.common import g, tick_size
from i1.score import UNKNOWN
from i2 import schema as c
from i2.analysis.adapter import normalize, Projection, replay_bound
from i2.analysis.mechanism import publish_observation, timing
from i2.analysis.pairs import Signature
from i2.analysis.score import score_picture
from i2.replay import Inputs, Frame
from i2.replay.choice import choose, track
from i2.replay.evidence import inventory
from i2.replay.sub import binding_digest
from i2.tests.analysis.support import replay, setup
from i2.tests.replay.support import RUN, T, Events, binding, control


def session(e, n):
    s = c.Session(RUN,n,1,n+2)
    names = ["tick", *(track(x) for x in range(1,33))]
    if n:
        names.append(f"view.v{n-1}")
    items = []
    for j, name in enumerate(names):
        b = binding(2*j,name,100+j,s) if n else c.Incarnation(
            s,"relay_to_source","source_to_relay",2*j+1,j,j+1,name)
        items.append(b)
        e.emit(control(b,0,"publish" if name.startswith("view.") else "add","allocate",c.Order(T-100,j+1,"viewer")))
        e.emit(control(b,0,"ok","response",c.Order(T-1,100+j,"viewer")))
    for side in ("client","relay"):
        e.emit(c.SessionReadback(s,side,8192,8192,*([16384]*4),int(n==0),33,
                                 int(n!=0),binding_digest(items)),T-1)
    return items


def receive(e, key, b, stream, size, at):
    location = c.Location(key.index,0) if key.media=="visual" else c.Location(0,key.index)
    raw = c.RawStream(b.session,b.data_direction,stream)
    work = c.PhysicalKey(key,b,1,location)
    e.emit(c.RawIO(raw,1,"accept",0,0,None,"ok"),at-1)
    # One coalesced FIFO read must account for the entire prefix through 3i.
    prefix = range(key.index) if key.media == "tick" else ()
    total = size + sum(tick_size(j) for j in prefix)
    read = e.emit(c.RawIO(raw,2,"payload",0,total,b,"ok"),at)
    for j in prefix:
        loc = c.Location(0,j)
        earlier = c.PhysicalKey(replace(key,index=j),b,1,loc)
        obj = e.emit(c.ReceiveComplete(raw,loc,read,at,tick_size(j)),at)
        e.emit(c.Validation(c.ReceiptRef(earlier,stream,obj,at),True,"ok",at+1),at+1)
    obj = e.emit(c.ReceiveComplete(raw,location,read,at,size),at)
    rr = c.ReceiptRef(work,stream,obj,at)
    validation = e.emit(c.Validation(rr,True,"ok",at+1),at+1)
    return rr, validation


def sealed(arm):
    e = Events(arm)
    first = Frame({1:64,2:64},{0:1})
    frames = [first]*420
    frames[96] = Frame(dict.fromkeys([*range(1,9),17,18],64),dict.fromkeys([0,1,2,3,8],1))
    truth = {v:tuple(0x700 if i==96 else 7 for i in range(420)) for v in range(3)}
    inputs = Inputs(e.attempt,e.time,("fixture",),tuple(frames),truth)
    up, down = session(e,0), session(e,1)
    for i in range(420):
        due = T+g(i)
        for v in range(3):
            key = c.OpportunityKey(e.slot,v,"report",i)
            s = c.Schedule(key,T,g(i),due,i+1,due+150000)
            gen = e.emit(c.Generation(s,due+1,"generated"),due+1)
            sample = e.emit(c.ReportSample(v,i,truth[v][i],gen,True,"terminal"),due+2)
            e.emit(c.ReportFailure(v,i,"enqueue","terminal",sample),due+3)
    i = 96 if arm == c.Arm.FRESH else 15
    due = T+g(i)
    bound = due+150000
    at = bound+1 if arm == c.Arm.FRESH else due+20000
    source = c.OpportunityKey(e.slot,None,"tick",3*i)
    tick, validated = receive(e,source,up[0],4,tick_size(3*i),at-2)
    anchor = c.Order(at,201,"relay")
    ref = e.emit(c.Anchor(0,i,tick.complete,validated,anchor))
    choice = choose(arm,0,i,T,frames[i],{"relay":[]},anchor,no_anchor=at>bound,truth=truth[0][i])
    v = c.IntentVersion(RUN,0,i,1,"no_anchor" if choice.shadow_only else "actual")
    stamp = at+1 if choice.shadow_only else due+5
    trigger = e.emit(c.DecisionTrigger(v,choice.site,c.Order(stamp,202 if choice.shadow_only else 199,"relay"),
                     due,i,choice.cutoff,choice.cutoff_us,None,choice.history))
    decision = None if choice.shadow_only else c.Order(stamp+1,200,"relay")
    intent = e.emit(c.Intent(v,trigger,None,None,None,frames[i].occupied,choice.layers,choice.reason,
                             decision,bool(decision),choice.shadow_only,None),stamp+1)
    join = e.emit(c.Join(0,i,ref if decision else None,intent if decision else None,
                        "activated" if decision else "missed_J",c.Order(at+3,203,"relay"),bound))
    tier = 17 if i==96 else 1
    key = c.OpportunityKey(e.slot,0,"visual",i,tier)
    _, val = receive(e,replace(key,viewer=None),up[tier],8,64,due+30000)
    if decision:
        e.emit(c.GateInput(key,val,c.Order(due+30002,204,"relay"),True))
        rr, _ = receive(e,key,down[tier],12,64,due+130000)
        e.emit(c.Admission(rr.work,None,join,val,c.Order(due+30003,205,"relay")))
        e.emit(c.Charge(rr.work,"writer",1,"acquire",64,c.Order(due+30004,206,"relay")))
        for j,stage in enumerate(("Open","Prefix","Framing","Application")):
            time = due+31000+j
            amount = (0,4,8,64)[j]
            e.emit(c.Poll(rr.work,stage,12,c.Order(time,207+j,"relay"),time,0,amount,amount,
                          "progress" if j else "acquired",False,0),time)
        e.emit(c.Charge(rr.work,"writer",1,"release",64,c.Order(due+32000,211,"relay")))
    rows = [event for event in e.rows if getattr(event.record,"raw",None) and
            event.record.raw.session==down[0].session]
    raw = [event for event in rows if isinstance(event.record,c.RawIO)]
    obj = [event for event in rows if isinstance(event.record,c.ReceiveComplete)]
    valid = [event for event in e.rows if isinstance(event.record,c.Validation)
             and event.record.receipt.work.binding.session==down[0].session]
    d = e.time.drain_us
    e.emit(c.Coverage(down[0].session,"v0","D",T-1,d,len(raw),len(raw),
                      inventory(raw),inventory(obj),inventory(valid),None,None,True,True,False),d+1)
    return inputs, replay(inputs, {"fixture":e.journal()}), key


class BindingTest(unittest.TestCase):
    def test_projection(self):
        for arm in (c.Arm.ALLBASE, c.Arm.FULL):
            led, _ = setup(arm, tiles=(0,))
            inputs = led.inputs
            pin = Projection.capture(inputs)
            result = replay_bound(inputs, {}, projection_sha256=pin.sha256)
            ledger = normalize(inputs,result,14)
            self.assertEqual(Signature.from_ledger(ledger).masks, pin.masks)
            other = replace(inputs, truth={**inputs.truth, 0:(7,)*96+(112,)+(7,)*323})
            with self.assertRaisesRegex(ValueError,"manifest projection"):
                replay_bound(other, {}, projection_sha256=pin.sha256)
            with self.assertRaisesRegex(ValueError,"unbound replay"):
                normalize(other,result,14)
            inputs.frames[0].points[0] += 1
            with self.assertRaisesRegex(ValueError,"unbound replay"):
                normalize(inputs,result,14)
            self.assertEqual(ledger.inputs.frames[0].points[0], 1)

    def test_late_anchor(self):
        inputs, result, key = sealed(c.Arm.FRESH)
        ledger = normalize(inputs,result,14)
        p = next(p for p in ledger.journal.pictures if (p.viewer,p.index)==(0,96))
        self.assertTrue(result.decisions.known_history)
        self.assertNotIn("b8",p.selected)
        self.assertFalse(result.work.polls[key])
        for h in ("deadline","O","D"):
            row = score_picture(ledger,p,h)
            self.assertEqual((row["shadow_only"],row["executed"],row["received"],row["obstruction"]),
                             (True,False,0,"join"))
            self.assertNotIn("selection",row["flags"])
        self.assertEqual(timing(ledger,0)["pictures"][96]["lags"][0]["reason"], "late_anchor")

    def test_publish(self):
        e = Events(c.Arm.L1)
        down = session(e,1)
        key = c.OpportunityKey(e.slot,0,"report",0)
        rr, val = receive(e,key,down[-1],7,32,T+11000)
        ledger, _ = setup(c.Arm.L1, tiles=(0,))
        result = replay(ledger.inputs, {"fixture":e.journal()})
        self.assertEqual(publish_observation(result,0,0),rr)
        first = timing(normalize(ledger.inputs,result,14),0)["reports"][0]
        self.assertEqual((first["expected_report_id"],first["report_id"]),(66,66))
        self.assertEqual(first["report_receipt"].stream,7)
        obj = result.trace.by_ref[rr.complete]
        read = result.trace.by_ref[obj.record.last_read]
        result.trace.by_ref[obj.record.last_read] = replace(read,record=replace(read.record,
                                                      binding=replace(down[-1],alias=80)))
        self.assertIsNone(publish_observation(result,0,0))
        result.trace.by_ref[obj.record.last_read] = read
        result.trace.by_ref[rr.complete] = replace(obj,record=replace(obj.record,location=c.Location(0,1)))
        self.assertIsNone(publish_observation(result,0,0))
        result.trace.by_ref[rr.complete] = obj
        last = result.trace[c.SessionReadback].pop()
        self.assertIsNone(publish_observation(result,0,0))
        result.trace[c.SessionReadback].append(last)
        result.wire.sessions[1] = replace(down[0].session, client_session=4)
        self.assertIsNone(publish_observation(result,0,0))
        result.wire.sessions[1] = down[0].session
        result.work.rx.positive[key] = [(replace(rr,stream=8),val)]
        self.assertIsNone(publish_observation(result,0,0))
        # Same numeric request, distinct incarnation and alias.
        foreign = replace(down[-1],alias=77,incarnation=400)
        result.wire.bindings.add(foreign)
        result.work.rx.positive[key] = [(replace(rr,work=replace(rr.work,binding=foreign)),val)]
        self.assertIsNone(publish_observation(result,0,0))
        result.work.rx.positive[key] = [(rr,val)]
        result.wire.bindings.remove(down[-1])
        self.assertIsNone(publish_observation(result,0,0))
