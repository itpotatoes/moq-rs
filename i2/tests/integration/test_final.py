"""Small deterministic witnesses for the final integration reproductions."""
from dataclasses import replace
from types import SimpleNamespace as NS
from unittest import TestCase

from i2 import integration as api
from i2.replay import Frame, Work
from i2.replay.choice import cyclic, choose, track
from i2.replay.timing import check_order
from i2.replay.sub import Interval
from i2.tests.replay.support import Events, RUN, SESSION, HASH
from i2.validity import scope, EntryFacts, reduce_attempt, first_entries, Boundary, FINAL
from i2.capture.integrate import Capture,subscription,seal
from i2 import schema as c
from i2.tests.replay.support import T,attempt,binding
from i2.tests.analysis.support import setup
from i2.replay.evidence import Trace
from i2.analysis.cost import costs,Accounting
def example(first,finished,terminal=False):
    a=attempt()
    cap=Capture.__new__(Capture)
    cap.attempt=a
    b=binding(20,"pc.t0.base",20)
    cap.controls,cap.requests,cap.teardown,cap.issues={},{},set(),[]
    cap.sessions,cap.bindings={1:b.session},{(1,20):b}
    cap.headers={r:c.Header.for_attempt(a,r) for r in ("v0","relay")}
    cap.rows,cap.native_ref={r:[] for r in cap.headers},{}
    raw=subscription(a.run,20,b.track,"LargestObject",96)
    n=len(bytes.fromhex(raw))
    base=T+3200000
    def op(i,where,stage):
        return dict(name="Subscribe",stage=stage,request=20,hex=raw,order=dict(at_us=base+where,seq=i))
    data=[
        (1,T-9,"control_offer",dict(cursor=0,wire="00",length=1)),
        (2,T-8,"control_progress",dict(cursor=0,offered=1,accepted=1)),
        (3,base-13,"sub_request",dict(id=20,action="add",target=96,tier=1,start="LargestObject",order=dict(at_us=base-12,seq=2))),
        (4,base-13,"allocate",dict(id=20,order=dict(at_us=base-13,seq=1))),
        (5,base-12,"control",op(2,-12,"enqueue")),
        (6,base-11,"control",op(3,-11,"dequeue")),
        (7,base-10,"control_offer",dict(cursor=1,wire=raw,length=n)),
        (8,base+first,"control_progress",dict(cursor=1,offered=n,accepted=9))]
    if finished:data.append((9,base+2,"control_progress",dict(cursor=10,offered=n-9,accepted=n-9)))
    data.append((len(data)+1,base+4,"control",op(4,4,"encoded" if finished else "encode_failed")))
    cap.links={("v0",1):data,("relay",1):[(1,base+10010,"control",op(1,10010,"decoded"))] if finished else []}
    if terminal:
        data.extend([(10,base+5,"revoke",dict(cause="encode_failed")),
                     (11,base+8,"connection_end",dict(closed=True))])
        cap.links["relay",1].extend([(1,base+6,"control_terminal",dict(prefix=raw[:18],incomplete=True)),
                                      (2,base+8,"connection_end",dict(closed=True))])
    cap.control_plane()
    ledger,p=setup(c.Arm.SUB,i=96)
    ledger.replay.trace=Trace(a,ledger.inputs.timeline,tuple(cap.headers),{r:seal(h,cap.rows[r],T+18000000) for r,h in cap.headers.items()})
    co=costs(ledger,Accounting(frozenset({"reverse0"}),accepted_controls=tuple(cap.accepted.items())))
    return cap.issues, [(r["bucket"],r["B"]) for r in co["actual"] if r["stage"]=="accepted_add"]


def check(order):
    ev=Events()
    def at(n):return c.Order(T+10,n,"relay")
    def ref(x):return ev.emit(x)
    layers=cyclic(0,(13,14))
    positive,planned,by_layer,intervals,bindings,installs,gates,offers,works,fences={},{},{},{},{},{},{},{},{},{}
    for j,tier in enumerate(layers):
        b=binding(20+2*j,track(tier),20+2*j)
        bindings[tier]=b
        k=c.OpportunityKey(ev.slot,0,"visual",0,tier)
        up=replace(k,viewer=None)
        sender=c.Incarnation(c.Session(RUN,0,2,3),"relay_to_source","source_to_relay",27+2*j,66+j,1,b.track)
        w=c.PhysicalKey(k,b,1,c.Location(0,0))
        rr=c.ReceiptRef(replace(w,logical=up,binding=sender),8+4*j,c.Ref("source",3+j),T+3)
        proof=ev.emit(c.Validation(rr,True,"ok",T+4),T+4)
        positive[up]=[(rr,proof)]
        planned[k]=64
        gates[tier]=proof
        addr=ref(c.Install(b,0,proof,"LargestObject",None,w.location,1,at(1+j*2),proof))
        installs[b]=addr
        ref(c.GateInput(k,proof,at(2+j*2),True))
        iv=Interval(b,addr,w.location,(T+10,1+j*2),(T+10,20+j*2))
        intervals[b]=iv
        by_layer[tier]=[iv]
        works[tier]=w
    anchor=ref(c.Anchor(0,0,proof,proof,at(5)))
    cat=ref(c.CatalogueCommit(0,T,64,at(6)))
    join=ref(c.Join(0,0,anchor,cat,"activated",at(7),T+150000))
    for j,tier in enumerate(order):
        b=bindings[tier]
        w=replace(works[tier],attempt_seq=j+1)
        works[tier]=w
        a=8+4*j
        offers[b]=[ref(c.GroupOffer(b,0,"eligible","serving",at(a))),ref(c.GroupOffer(b,0,"offered","serving",at(a+1)))]
        ref(c.Admission(w,installs[b],join,gates[tier],at(a+2)))
        ref(c.Charge(w,"sub_job",tier,"acquire",64,at(a+3)))
    for j,tier in enumerate(layers):
        b=bindings[tier]
        fences[b]=ref(c.Fence(b,"removal",proof,at(20+2*j),2))
        ref(c.Charge(works[tier],"sub_job",tier,"release",64,at(21+2*j)))
    t=ev.trace()
    check_order(t)
    wire=NS(sub=True,complete=True,bindings=set(bindings.values()),by_layer=by_layer,intervals=intervals,
        installs={b:t.by_ref[r] for b,r in installs.items()},fences={b:t.by_ref[r] for b,r in fences.items()},
        offers={b:[t.by_ref[r] for r in rows] for b,rows in offers.items()})
    decisions=NS(anchors={(0,0):t.by_ref[anchor]},choices={})
    work=Work(t,planned,wire,decisions,NS(positive=positive))
    return [x.witness for x in t.checks]


def negative(case):
    f = Events(c.Arm.FULL)
    k = c.OpportunityKey(f.slot, 0, "visual", 0, 13)
    b = binding(26)
    frame = Frame({13:64,14:64},{6:1})
    expected = choose(c.Arm.FULL,0,0,T,frame,{})
    version = c.IntentVersion(RUN,0,0,1,"actual")
    def order(n):return c.Order(T+n,n,"relay")
    a = f.emit(c.Anchor(0,0,c.Ref("source",1),c.Ref("source",2),order(1)))
    tr = f.emit(c.DecisionTrigger(version,"scheduled",order(2),T,0,c.Use.IGNORE,T,None,None))
    intent = c.Intent(version,tr,None,None,None,64,expected.layers,"FULL",order(3),True,False,None)
    decision = f.emit(intent,T+3)
    joined = f.emit(c.Join(0,0,a,decision,"activated",order(4),T+150000))
    raw = c.RawStream(c.Session(RUN,0,1,9),"source_to_relay",7)
    f.emit(c.RawIO(raw,1,"header",0,8,None,"ok"),T+5)
    f.emit(c.RawIO(raw,2,"payload",8,1,None,"ok"),T+6)
    evidence = f.emit(c.RawIO(raw,3,"reset",9,0,None,"drain"),f.time.drain_us+1)
    if case!="absent":
        f.emit(c.GateInput(k,evidence,c.Order(f.time.drain_us+2,5,"relay"),case=="forged"))
    t=f.trace()
    wire=NS(sub=False,complete=True,bindings={b},installs={},fences={})
    d=NS(choices={(0,0):(expected,intent)},records={(0,0):t.by_ref[decision]},anchors={(0,0):t.by_ref[a]})
    rx=NS(positive={},lookup=lambda *args:("missing",None,None,evidence))
    w=Work(t,{k:64},wire,d,rx)
    return [x.witness for x in t.checks]


class Final(TestCase):
    def test_control_bins(self):
        self.assertEqual(example(-1,True), ([], [(31,9),(32,42)]))
        self.assertEqual(example(1,True), ([], [(32,51)]))
        self.assertEqual(example(-1,False,True), ([], [(31,9)]))
        self.assertEqual(example(-1,False)[0][0][2], "control_unknown")

    def test_reverse(self):
        self.assertEqual(check((13,14)), [])
        self.assertIn("authorized_admission",check((14,13)))

    def test_reset(self):
        self.assertEqual(negative("reset"), [])
        self.assertIn("validated_gate", negative("forged"))

    def test_history(self):
        a = attempt()
        for i in (1,2,3):
            b = replace(a,run="0000000000000002",number=i)
            picked, deviations = first_entries([(a,EntryFacts("yes")),(b,EntryFacts("yes",repeated=True))])
            self.assertEqual(picked[a.slot], a)
            self.assertEqual(deviations, (b,))
        ambiguous, _ = first_entries([(a,EntryFacts("yes")),(replace(b,number=1),EntryFacts("yes"))])
        self.assertIsNone(ambiguous[a.slot])

    def test_tail(self):
        from i2.replay.link import timer_checks
        f = Events()
        rows = []
        for i in range(100):
            at = T + i*10000
            slip = 6000 if not i else 0
            r = c.Timer(f.attempt.slot.profile, "media", "down", "propagation", "active",
                        at, at+slip, None, 0, i+1)
            rows.append((slip,f.emit(r,at+slip)))
        trace = f.trace()
        timer_checks(trace,"propagation",rows)
        self.assertEqual(len(trace.checks),1)
        names = {n:c.Ref("proof",i+1) for i,n in enumerate(sorted(FINAL))}
        def verdict(when):
            b = Boundary(when,names)
            d = reduce_attempt(f.attempt,EntryFacts("yes"),{c.Ref("audit",1):trace.checks[0]},
                {scope():"valid"},boundaries={rows[0][1]:b},certified={(n,r):when for n,r in names.items()})
            return d[scope()].verdict
        self.assertEqual((verdict(T-1),verdict(T+1),verdict(T+990000)), ("CLEAN","FAULT","CLEAN"))

    def test_closing(self):
        from i2.replay.meter import Closing, MeterBin, paired_seconds
        f = Events(None)
        evidence, bins, journals = [], [], {}
        for role in ("v0","relay"):
            h = c.Header.for_attempt(f.attempt, role)
            events = []
            for i in range(100):
                at = T+2000000+i*10000
                native = c.Ref(role,i+1000)
                batch = c.Sample("transport",at,1,True,HASH,native)
                row = c.Sample("writer",at,1,True,HASH,native)
                writer = c.Ref(role,len(events)+1)
                events.append(c.Event(h,writer.seq,at,"W4",row))
                evidence.append(Closing(SESSION,writer,batch,at,HASH,True))
                if role=="relay":
                    marker = replace(batch,evidence=writer)
                    events.append(c.Event(h,len(events)+1,at,"W4",marker))
                    bins.append(MeterBin(c.Ref(role,len(events)),10,(),True))
            journals[role] = seal(h,events,at+1)
        t = Trace(f.attempt,f.time,tuple(journals),journals)
        def covered(rows):
            return paired_seconds(t,SESSION,bins,rows,{2})
        self.assertEqual(covered(evidence),{2})
        self.assertFalse(covered(evidence[1:]))
        self.assertFalse(covered(evidence[:-1]))
        first = evidence[0]
        evidence[0] = replace(first,native=replace(first.native,evidence=c.Ref("missing",1)))
        self.assertFalse(covered(evidence))
        # A writer and a substituted batch can agree on a foreign address.
        events = list(journals["v0"].rows)
        events[0] = replace(events[0],record=replace(events[0].record,evidence=c.Ref("missing",1)))
        journals["v0"] = seal(events[0].header,events,at+1)
        t = Trace(f.attempt,f.time,tuple(journals),journals)
        self.assertFalse(covered(evidence))

    def test_wait(self):
        def run(size):
            f = Events(c.Arm.FULL)
            b = binding(26)
            k = c.OpportunityKey(f.slot, 0, "visual", 0, 13)
            w = c.PhysicalKey(k,b,1,c.Location(0,0))
            f.emit(c.Charge(w,"waiting",1,"acquire",size,c.Order(T+1,1,"relay")))
            f.emit(c.Join(0,0,None,None,"missed_J",c.Order(T+150001,2,"relay"),T+150000))
            f.emit(c.Charge(w,"waiting",1,"release",size,c.Order(T+150001,3,"relay")))
            t = f.trace()
            wire = NS(sub=False, complete=True, bindings={b}, installs={}, fences={})
            Work(t,{k:64},wire,NS(anchors={},records={},choices={}),NS(positive={}))
            return [x.witness for x in t.checks]
        self.assertEqual(run(64), [])
        self.assertIn("unbalanced_release", run(63))

    def test_join_reason(self):
        from i2.replay.sub import add_results
        from i2.tests.replay.support import control
        f = Events()
        b = binding(20)
        k = c.OpportunityKey(f.slot,0,"visual",5,13)
        ref = f.emit(control(b,5,"add","allocate",c.Order(T,1,"viewer"),"LargestObject"))
        t = f.trace()
        iv = Interval(b,ref,c.Location(4,1),(T,2),None)
        wire = NS(trace=t,controls={b:[t.by_ref[ref]]},intervals={b:iv},complete=True,offers={b:[]})
        receiver = NS(positive={},lookup=lambda *args:("missing",None,None,ref))
        work = NS(physical={k:{}},opens={k:[]},ingress={k:NS(at_us=T+167000)},
                  ends={(0,5):NS(at_us=T+320000)},joined={(0,5):None})
        def reasons():
            return [r.reason for r in add_results(wire,{},receiver,work)]
        self.assertEqual(reasons(), ["join"]*3)
        work.ingress.clear()
        self.assertEqual(reasons(), ["unavailable"]*3)
