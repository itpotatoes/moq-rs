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
                self.assertFalse(cert["join_cancel"] | cert["cancel_before_open"])
        for change in ("early","late","work"):
            with self.subTest(change=change):
                cert,join,pending = captured(change)
                self.assertEqual(cert["join_cancel"],set() if change=="early" else {join})
                self.assertEqual(cert["cancel_before_open"],{pending} if change=="early" else set())
