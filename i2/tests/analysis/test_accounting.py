"""Observed costs, including unresolved and cancelled work."""
import unittest
from dataclasses import replace

from i1.common import g
from i1.score import UNKNOWN
from i1.journal import Evidence
from i2 import schema as c
from i2.analysis.audit import physical as audit
from i2.analysis.cost import costs, Reading, Accounting, sample_digest
from i2.analysis.mechanism import startup
from i2.analysis.pairs import Measure
from i2.analysis.report import metric_run
from i2.analysis.score import WINDOWS
from i2.replay.sub import Interval
from i2.tests.analysis.support import setup, physical
from i2.tests.replay.support import T, RUN, Events, binding, control


class AccountingTest(unittest.TestCase):
    def test_open(self):
        ledger, p = setup(c.Arm.SUB)
        r = ledger.replay
        k = ledger.keys[p.member("b0")]
        work = physical(k,20)
        b = work.binding
        r.wire.bindings, r.wire.complete, r.checks = {b}, True, ()
        d = ledger.inputs.timeline.drain_us
        r.wire.intervals[b] = Interval(b,c.Ref("fixture",1),c.Location(15,0),(T,1),None)
        def observe(*actions, end=d-4):
            e = Events()
            e.emit(c.Charge(work,"job",1,"acquire",64,c.Order(d-6,2,"relay")))
            e.emit(c.Poll(work,"Open",None,c.Order(d-5,3,"relay"),end,0,0,0,"pending",end>d,0),end)
            for row in actions:
                e.emit(row, row.end_us if isinstance(row, c.Poll) else None)
            r.trace = e.trace()
            return audit(ledger, {"down0"})["observed_by_path"]["down0"]
        fence = c.Fence(b,"removal",c.Ref("fixture",1),c.Order(d,5,"relay"),2)
        release = c.Charge(work,"job",1,"release",64,c.Order(d,6,"relay"))
        abandon = c.RangeDelta(work,c.Order(d,1,"transport"),None,0,64,"abandon",None)
        self.assertEqual(observe()["outstanding_open_D"], 1)
        for event in (fence, release, abandon):
            self.assertEqual(observe(event)["outstanding_open_D"], 0)
            later = replace(event, order=replace(event.order, at_us=d+1))
            self.assertEqual(observe(later)["outstanding_open_D"], 1)
        self.assertEqual(observe(replace(release,charge_id=2))["outstanding_open_D"],1)
        self.assertEqual(observe(replace(abandon,start_B=1))["outstanding_open_D"],1)
        cancelled = c.Poll(work,"Open",None,c.Order(d-1,4,"relay"),d,0,0,0,"cancelled",False,0)
        self.assertEqual(observe(cancelled)["outstanding_open_D"], 0)
        acquired = observe(replace(cancelled, result="acquired", stream=3))
        self.assertEqual((acquired["outstanding_open_D"], acquired["opens"]), (0, 1))
        self.assertEqual(observe(replace(fence,binding=physical(k,22).binding))["outstanding_open_D"],1)
        self.assertEqual(observe(fence,release,abandon)["opens"], 0)
        self.assertEqual(observe(end=d+1)["crossing_open_D"], 1)
        self.assertEqual(observe(end=d+1)["outstanding_open_D"], 0)
        r.wire.complete = False
        self.assertEqual(observe()["unknown_permission_polls"], 1)
        self.assertEqual(audit(ledger,set())["attempts"][0]["unauthorized"], UNKNOWN)
        rr = c.ReceiptRef(work,3,c.Ref("fixture",10),T+g(15)+20000)
        r.work.rx.positive[k] = [(rr,c.Ref("fixture",11)), (replace(rr,stream=4),c.Ref("fixture",12))]
        self.assertEqual(audit(ledger,set())["duplicate_receipts"], 1)

    def test_paths(self):
        ledger, p = setup(c.Arm.FRESH, shadow=True)
        r = ledger.replay
        e = Events(c.Arm.FRESH)
        k = replace(ledger.keys[p.member("b0")], viewer=None)
        b = c.Incarnation(c.Session(RUN,0,1,2),"relay_to_source","source_to_relay",3,1,1,"pc.t0.base")
        work = c.PhysicalKey(k,b,1,c.Location(15,0))
        report = c.OpportunityKey(e.slot,0,"report",15)
        for key, size in ((k,64),(report,32)):
            ledger.ages[key] = Evidence()
            r.planned[key] = size
        due = T+g(15)
        for key, attempt, domain, size in (
                (k,work,"transport",64),
                (report,c.PhysicalKey(report,binding(66,"view.v0"),1,c.Location(0,15)),"viewer",32)):
            e.emit(c.Poll(attempt,"Application",3,c.Order(due+100,1,domain),due+101,0,size,size,
                          "progress",False,0),due+101)
            r.work.polls[key].append(e.rows[-1])
        r.trace = e.trace()
        table = costs(ledger)
        def amounts(stage):
            return [(x["path"],x["B"]) for x in table["scheduled"]
                    if x["bucket"] == ("post_warm","O") and x["stage"] == stage]
        self.assertEqual(amounts("accepted"), [("reverse0",32),("upload",64)])
        self.assertEqual(sum(n for hop,n in amounts("shadow") if hop=="down0"),128)

    def test_control_targets(self):
        ledger, p = setup(c.Arm.SUB, i=96)
        e = Events()
        b = physical(ledger.keys[p.member("b0")],20).binding
        def send(i, action, at):
            return e.emit(control(b,i,action,"encoded",c.Order(at,len(e.rows)+1,"viewer")))
        send(0,"add",T-1)
        send(2,"remove",T+g(3)+1)
        send(89,"add",T+g(90)+1)
        send(96,"add",T+g(96)+150000)
        send(97,"remove",T+g(97)+150001)
        send(269,"add",T+g(270)+10)
        send(419,"remove",T+g(420)+1)
        closing = send(419,"remove",T+g(420)+10)
        ledger.replay.trace = e.trace()
        accounts = Accounting(frozenset({"reverse0"}),teardown_controls=frozenset({closing}))
        table = costs(ledger, accounts)
        def rows(window, h="D"):
            return [(x["target"],x["path"],x["stage"],x["objects"],x["B"]) for x in table["scheduled"]
                    if x["kind"]=="control" and x["bucket"]==(window,h)]
        middle = [(96,"reverse0","add",1,16),(97,"reverse0","remove",1,16),(269,"reverse0","add",1,16)]
        self.assertEqual(rows("middle"), middle)
        self.assertEqual(rows("middle","deadline"), middle[::2])
        self.assertEqual(rows("middle","O"), middle)
        self.assertEqual([x[0] for x in rows("first")], [2,89])
        self.assertEqual([x[0] for x in rows("last")], [419])
        self.assertEqual([x[0] for x in rows("setup")], [0])
        self.assertEqual([x[0] for x in rows("teardown")], [419])
        self.assertEqual(sum(x["objects"] for x in table["actual"] if x["kind"]=="control"),8)
        early = next(x for x in table["startup"] if x["path"]=="reverse0" and x["i"]==2)
        self.assertEqual((early.get("control_remove_objects"),early.get("control_remove_B")),(1,16))
        report = dict(cost=table, attempt=e.attempt, signature=None, timeline=e.time, balance={},
                      diagnostic={"subscription":{"branch":"AbsoluteStart"}})
        def level(action, field, unit):
            m = Measure("reverse.control."+action+"."+field,unit,"middle","O")
            return metric_run(report,m,RUN,()).levels
        self.assertEqual(level("add","B","B"),(32,UNKNOWN,UNKNOWN))
        self.assertEqual(level("remove","objects","count"),(1,UNKNOWN,UNKNOWN))
        self.assertEqual(level("cancel","objects","count"),(0,UNKNOWN,UNKNOWN))
        with self.assertRaisesRegex(ValueError,"cost stage"):
            level("typo","objects","count")
        message = c.Control(None, None, None, "setup", "encoded", c.Order(T-1, 10, "viewer"),
                          11, None, None, None, None, None, None,
                          c.ControlRef(b.session, b.initiator, None, b.initiator, 1))
        e.emit(message)
        e.emit(replace(message, stage="dequeue"))
        ledger.replay.trace = e.trace()
        table = costs(ledger, accounts)
        self.assertEqual(rows("setup")[-1], (None,"reverse0","setup",1,11))
        self.assertEqual([x[0] for x in rows("setup", "deadline")], [0])
        split = costs(ledger, replace(accounts, accepted_controls=((closing, 9),)))
        actual = {r["stage"]: r["B"] for r in split["actual"] if r["kind"] == "control"}
        self.assertEqual((actual["accepted_remove"], actual["unsent_remove"]), (9, 7))

    def test_startup_native(self):
        ledger, _ = setup()
        e = Events(c.Arm.L1)
        reading = Reading(c.Ref("fixture",1), T+6, "down0","loss","packets",11)
        e.emit(c.Sample("transport",T,1,True,sample_digest([reading]),None),T+6)
        ledger.replay.trace = e.trace()
        groups = dict.fromkeys(WINDOWS,{})
        history = dict(groups=groups,pictures=[dict(choice=None)]*420,
                       reports=[dict(domain="relay",j=i) for i in range(30)])
        scores = {h:dict(pictures=[{}]*30,ticks=[{}]*90,groups=groups) for h in ("deadline","O","D")}
        key = "down0.loss.packets"
        def project(**args):
            table = costs(ledger,Accounting(readings=(reading,),**args))
            return startup(ledger,0,scores,history,table)
        partial = project()
        expected = dict(observed=11, complete=False, value=UNKNOWN)
        self.assertEqual(partial["rows"][0]["telemetry"][key], expected)
        self.assertEqual(partial["groups"]["startup"]["telemetry"][key], expected)
        interval = ("down0","loss","packets",T,T+g(1))
        local = project(complete_intervals=frozenset([interval]))
        self.assertEqual(local["rows"][0]["telemetry"][key]["value"], 11)
        self.assertFalse(local["groups"]["startup"]["telemetry"][key]["complete"])
