"""Synthetic native S3 journals. No role binaries or historical evidence."""
from collections import Counter, defaultdict
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace as NS
import unittest

from i1.common import decode, digest, encode
from i2 import pins, schema as c
from i2.capture import storage
from i2.capture.control_peak import replay
from i2.capture.integrate import Capture, Native
from i2.entry import witnesses

RUN = "0000000000000001"
T, D = 20_000_000, 37_000_000
IO = ("control_in", "control_out", "uni", "datagrams", "timeouts")
TIME = c.Timeline(c.Fixture.CONCURRENT, 0, T, T+14_700_000, D)


def rows(peak, rollover=False):
    owner = 0
    result = []

    def put(at, kind, **x):
        result.append((at, kind, x))

    for n in range(4):
        def event(at, kind, **x):
            put(at, kind, connection=n, session=n+1, peer=9000+n, **x)

        event(1, "connection")
        event(1, "limits", local=8192, peer_limit=8192)
        for stage in ("encode_start", "encoded", "decoded"):
            event(1, "setup", stage=stage, side="client" if stage == "decoded" else "server",
                  limit=8192, priority=2147483647)
        names = ["session","monitor","meter",*IO]
        names += ["serve"]*33+["reports","pump","relay_clock"] if n else ["upload"]*33+["anchor"]*3
        for i, name in enumerate(names, 1):
            event(2, "sub_task", id=i, work=name, uni=False, action="birth", count=i)
            if name in ("serve","reports","pump","upload"):
                owner += 1
                put(2, "task_start", id=owner, work=name)
            if name in IO:
                event(2, "io_start", work=name)
        event(3, "i2_monitor_start", established=1)
        if n:
            event(4, "production_start", owner="relay_clock")
            for i in range(2,66,2):
                event(4, "PersistentInstall", id=i)
        event(4, "sub_task", id=45, work="writer", uni=True, action="birth", count=1)
        if not n:
            if rollover:
                while len(result) < 65534:
                    put(5, "padding")
            for i in range(peak-44):
                event(T+2_999_999, "header", alias=3, stream=4*i+2, object=0, group=i)
                event(T+2_999_999, "sub_task", id=46+i, work="visual", uni=False, action="birth", count=45+i)
            for i in range(peak-44):
                event(D, "sub_task", id=46+i, uni=False, action="free", count=peak-1-i)
        event(D+1, "sub_task", id=45, uni=True, action="free", count=0)
        for name in IO:
            event(D+1, "io_end", work=name)
            event(D+1, "io_join", work=name)
        event(D+1, "observer_join", active=0, failed=False)
        event(D+1, "io_stopped", active=0)
        event(D+1, "receiver_inventory", through=D+1, clock="CLOCK_MONOTONIC", reads=0,
              attested=0, readers=0, aliases=0, validations=0)
        event(D+2, "connection_end", terminal=D+2, closed=True, close=dict(accepted=True))
        event(D+3, "i2_monitor_end", terminal=D+2)
        for i in range(44,0,-1):
            event(D+4, "sub_task", id=i, uni=False, action="free", count=i-1)
        put(D+4, "socket_counts", phase="final", port=9000+n)
    for i in range(1,owner+1):
        put(D+4, "task_end", id=i, result="completed")
    put(D+4, "owner_join", failed=False, cancelled=False, timeout=False, panic=False, active=0, leases=0)
    return result


def write(path, records, status="closed"):
    identity = ["mv.i2.native.1", RUN, "relay"]
    chain = digest(encode(identity))
    counts, size = Counter(), 0
    for index, start in enumerate(range(0,len(records),65536)):
        part = records[start:start+65536]
        data = bytearray(encode(identity+[index,start+1,chain]))
        for seq,(at,k,x) in enumerate(part,start+1):
            line = encode([seq,at,k,"relay",x])
            counts[k] += 1
            size += len(line)
            data.extend(line)
        trailer = encode(["end",start+1,seq,part[0][0],at,digest(data)])
        chain = digest(trailer)
        (path/f"{index:05}.i1").write_bytes(data+trailer)
    fields = dict(id=identity, chain=chain, last=len(records), shards=index+1, through=D+5,
                  attempted=counts, persisted=counts, cap=2097152, queue=32768, slot_B=1792,
                  shard=65536, high=1, bytes_high=512, encoded_B=size, reserved_B=64<<20,
                  lost=0, first_loss=None, error=None, status=status, queued_B=size, drained_B=size)
    seal = encode([fields,digest(encode(fields))])
    (path/"seal").write_bytes(seal)
    return digest(seal)


class ControlPeak(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.path = Path(tmp.name)
        self.master = self.path/"master.json"
        raw = encode(dict(inputs=pins.inputs(), timeline=TIME.as_dict(), limits=dict(control_tasks=1024),
                          run=RUN, slot=dict(arm="FULL"), ports=dict(relay=47800)))
        self.master.write_bytes(raw)
        self.pin = digest(raw)

    def read(self, records, status="closed"):
        self.seal = write(self.path, records, status)
        return replay(self.path, "relay", self.seal, self.master, self.pin)

    def test_threshold(self):
        for peak in (257,768,769,1024):
            result = self.read(rows(peak))
            self.assertEqual(result["status"], "complete", result)
            self.assertEqual(len(result["pools"]), 4)
            p = result["pools"][0]
            self.assertEqual((p["peak"]["count"],p["final"],p["writer_final"]), (peak,0,0))
            self.assertEqual(p["above_768"], peak > 768)
            self.assertEqual(p["peak"]["work"]["visual"], peak-44)
            self.assertEqual(p["peak"]["offset_us"], 2999999)
            self.assertEqual(p["dwell_us"], {str(k): 14000001*int(peak>k) for k in (256,512,768)})
            self.assertEqual([w["carry"] for w in p["windows"]], [0,44,peak,peak,peak,peak,44])
            self.assertEqual(result["pools"][1]["peak"]["count"],44)

    def test_unknown(self):
        self.assertEqual(self.read(rows(1025))["status"], "unknown")
        self.assertEqual(self.read(rows(257),"failed")["status"], "unknown")
        for kind, bad in (("sub_task",dict(count=99999)), ("sub_task",dict(id=2)),
                          ("sub_task",dict(uni=True)), ("sub_task",dict(session=7)),
                          ("io_join",None), ("task_end",dict(result="aborted")), ("owner_join",dict(timeout=True)),
                          ("i2_monitor_end",None), ("connection_end",dict(closed=False))):
            data = rows(257)
            i = next(i for i,(_,k,_) in enumerate(data) if k == kind)
            if bad is None:
                data.pop(i)
            else:
                data[i][2].update(bad)
            self.assertEqual(self.read(data)["status"],"unknown", (kind,bad))
        data = rows(257)
        i = max(i for i,(_,k,_) in enumerate(data) if k == "sub_task")
        data.pop(i)
        self.assertEqual(self.read(data)["status"], "unknown")
        data = rows(257)
        data[i] = (0,*data[i][1:])
        self.assertEqual(self.read(data)["status"], "unknown")
        self.read(rows(257))
        (self.path/"00000.i1").write_bytes(b"[]\n")
        self.assertEqual(replay(self.path,"relay",self.seal,self.master,self.pin)["pools"], [])
        self.assertEqual(replay(self.path/"missing","relay",self.seal,self.master,self.pin)["status"], "unknown")

    def inventory(self, source):
        # Isolate the production owner and permit inventory from the independent
        # wire audit. These fixtures intentionally contain no transport payload.
        cap = Capture.__new__(Capture)
        cap.sources, cap.bindings, cap.lifecycle = {"relay":source}, {}, {}
        cap.links = defaultdict(list)
        cap.attempt = NS(slot=NS(arm=c.Arm.FULL, fixture=c.Fixture.CONCURRENT))
        cap.check_readers = lambda *args: None
        for row in source.rows:
            if "connection" in row[3]:
                cap.links["relay", row[3]["connection"]].append(row)
        cap._inventory(cap.sources, cap.links)
        return cap

    def test_native_limit(self):
        for peak in (257,1024,1025):
            data = rows(peak)
            source = Native(tuple((i,*r) for i,r in enumerate(data,1)), {}, "")
            if peak == 1025:
                with self.assertRaisesRegex(ValueError, "task count"):
                    self.inventory(source)
            else:
                self.assertEqual(self.inventory(source).lifecycle["relay",0]["control_peak"], peak)

    def test_rollover(self):
        data = rows(769,True)
        result = self.read(data)
        self.assertEqual(result["status"], "complete", result)
        src = Native.load(self.path,NS(run=RUN),"relay",self.seal)
        self.assertEqual(src.seal["shards"],2)
        cap = self.inventory(src)
        cap.rows, cap.issues, cap.cert = {}, [], defaultdict(set)
        samples = []
        def put(role,seq,at,sample,producer):
            samples.append(sample)
            return c.Ref(role,len(samples))
        cap.put = put
        meters = witnesses.meters(cap,{("relay",n):9000+n for n in range(4)},None,True)
        for item in result["pools"]:
            key = ("relay",item["connection"])
            self.assertEqual(cap.lifecycle[key]["control_peak"],item["peak"]["count"])
            self.assertEqual(meters[key]["balances"]["live_permits"],item["final"])
        self.assertGreater(result["pools"][0]["peak"]["seq"],65536)
        first = self.path/"00000.i1"
        first.write_bytes(first.read_bytes()[:-1])
        self.assertEqual(replay(self.path,"relay",self.seal,self.master,self.pin)["status"],"unknown")

    def test_independent_charges(self):
        from dataclasses import replace
        from i2.tests.capture.test_capture import SESSION, work
        a = work()
        second = replace(SESSION, client_session=13, relay_session=15)
        b = replace(a, binding=replace(a.binding, session=second))
        events, expected = [], {}
        for action in ("acquire", "release"):
            for i in range(1,1025):
                for w in (a,b):
                    events.append(c.Charge(w, "control", i, action, 1, c.Order(1, len(events)+1, "relay")))
                    expected[w, "control", i] = 1
        peaks = storage.charges(events, expected)
        for session in (SESSION,second):
            self.assertEqual(peaks[("control", session), "count"], 1024)
        with self.assertRaisesRegex(ValueError, "charge order"):
            storage.charges([events[2],*events[:2],*events[3:]], expected)

    def test_bad_order(self):
        data = rows(257)
        i, j = [i for i,(_,k,x) in enumerate(data) if k == "sub_task"][:2]
        # Keep each category balance exact while swapping two serials.
        data[i][2]["id"], data[j][2]["id"] = 2, 1
        self.assertEqual(self.read(data)["status"], "unknown")
        data = rows(257)
        i = next(i for i,(_,k,x) in enumerate(data) if k == "sub_task" and x["action"] == "free")
        data[i][2]["uni"] = True
        self.assertEqual(self.read(data)["status"], "unknown")

    def test_failure_evidence(self):
        data = rows(257)
        next(x for _,k,x in data if k == "owner_join")["timeout"] = True
        self.assertEqual(self.read(data)["status"], "unknown")
        self.assertEqual(self.read(rows(257), "reset")["status"], "unknown")
        self.assertEqual(replay(self.path, "relay", "f"*64, self.master, self.pin)["pools"], [])
        doc = decode(self.master.read_bytes())
        doc["limits"]["control_tasks"] = 256
        self.master.write_bytes(encode(doc))
        self.pin = digest(self.master.read_bytes())
        self.assertEqual(self.read(rows(257))["status"], "unknown")
