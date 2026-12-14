"""Replay a single direct W3 control link. No projection to a comparison slot."""
from collections import Counter, defaultdict
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace
import sys

from i1.common import digest, encode
from i2.capture.integrate import Capture, Native, c
from i2.replay import Trace
from i2.replay.evidence import ref
from i2.replay.meter import settlement, _settle_directions
from i2.replay.work import account_charges, repeated, Work
from i2.replay.sub import Wire
from i2.analysis.cost import progress, states
from i2.tests.replay.support import attempt

T, G, D = 1_000_000, 5_900_000, 18_000_000
CASES = {"received": 45, "flight": 45, "acquired": 0, "prefix": 3, "framing": 12, "partial": 19}


class LinkCapture(Capture):
    """Test-only subset with the actual publication and latch ordinals.
    No W2 decisions, proxy or other sessions exist in this unit fixture.
    """
    def __init__(self, directory):
        self.attempt = replace(attempt(), run="0000000000000005")
        self.time = SimpleNamespace(t0_us=T, drain_us=D, fixture=self.attempt.slot.fixture)
        self.spec = c.expectations(self.time.fixture, self.attempt.slot.arm)
        self.connections = (1,)
        self.losses, self.issues, self.dispatch = (), [], []
        self.teardown, self.projected = set(), set()
        self.links, self.withdrawals = defaultdict(list), defaultdict(set)
        self.certified = defaultdict(set)
        for name in ("sources rows headers sessions addresses bindings gates joins controls requests "
                     "installs native_ref jobs receipts work physical complete meters fifo").split():
            setattr(self, name, {})
        for role in ("v0", "relay"):
            path = directory/role
            src = Native.load(path, self.attempt, role, digest((path/"seal").read_bytes()))
            assert src.seal["lost"] == 0
            self.sources[role] = src
            self.rows[role] = []
            self.headers[role] = c.Header.for_attempt(self.attempt, role)
            for seq, at, k, x in src.rows:
                if "connection" in x:
                    assert x["connection"] == 1
                    self.links[role, 1].append((seq, at, k, x))
                if k == "sub_join" and x["latched"]:
                    self.joins[0,x["group"]] = c.Ref("raw.relay",seq)
                if k == "sub_publication" and x["stage"] == "validated":
                    self.gates[0,*x["key"]] = c.Ref("raw.relay",seq)
        self.pair_links()
        self.control_plane()
        assert not self.issues, self.issues
        self.serving()
        self.writers()
        self.readers()
        for role, src in self.sources.items():
            kinds = defaultdict(list)
            for i,t,k,x in src.rows:
                kinds[k].append((i,t,x))
            self.check_readers(role, 1, kinds)
            def items(k):
                return [x for _,_,x in kinds[k]]
            def counts(k, key):
                return Counter(x[key] for x in items(k))
            assert counts("producer_close","id") == counts("join","id") == counts("retire","id")
            assert counts("io_start","work") == counts("io_end","work") == counts("io_join","work")
            assert items("io_stopped")[0]["active"] == items("observer_join")[0]["active"] == 0
            assert not items("observer_join")[0]["failed"]
            owners = set()
            for x in items("sub_task"):
                if x["action"] == "birth":
                    assert x["id"] not in owners
                    owners.add(x["id"])
                else:
                    owners.remove(x["id"])
            assert not owners
            inv, = items("receiver_inventory")
            assert inv["aliases"] == inv["readers"] == inv["validations"] == 0
            assert inv["reads"] == inv["attested"]
            fence, = items("socket_cut")
            assert fence["sent"] == fence["read"]+fence["unread"] and fence["packets"] == fence["received"]
            assert counts("open","stream") == counts("fin","stream")+counts("reset","stream")
            assert counts("fin","stream") == counts("handoff","stream")
            witnesses = {}
            for name,kind in [("socket_fence","socket_cut"),("terminal_fence","connection_end"),
                              ("producer_close","producer_close"),("child_joins","io_stopped"),
                              ("releases","receiver_inventory")]:
                i,t,x = kinds[kind][-1]
                row = c.Sample("resource",t,1,True,digest(encode(kinds[kind])),c.Ref(role,i))
                addr = self.put(role,i,t,row,producer="W4")
                self.certified[name].add(addr)
                witnesses[name] = addr
            balances = dict.fromkeys(("live_tasks","live_bindings","live_writers","live_permits","live_leases"),0)
            log, inv, grid, result = self.meter(role,1,T-1,D+1, witnesses=witnesses,
                balances=balances, proxied=False, infrastructure=(3,) if role=="relay" else (0,2,4))
            assert result["status"] == "settled" and result["pending_D_B"] == 0, result
            assert len(grid["valid"]) == 1701 and not grid["missing"]
            self.certified["transport_disposal"].add(self.rows[role][-1].record.transport_disposal)


def check(path, branch, case):
    cap = LinkCapture(path)
    t = Trace(cap.attempt,cap.time,tuple(cap.sources),cap.journals())
    assert not t.checks
    wire = Wire.__new__(Wire)
    wire.trace,wire.branch,wire.bindings = t,branch,set(cap.bindings.values())
    wire.installs,wire.fences,wire.intervals = {},{},{}
    wire.setup,wire.by_layer = defaultdict(list),defaultdict(list)
    wire._intervals()
    peaks = account_charges(t)
    assert not t.checks, t.checks
    assert len(wire.intervals) == len(wire.fences) == 18
    ads = [e for e in t[c.Admission] if e.record.work.logical.index==147]
    polls = [e for e in t[c.Poll] if e.record.work.logical.index==147]
    k = ads[0].record.work.logical
    replay = SimpleNamespace(trace=t,wire=wire,opens=defaultdict(list),streams={})
    Work._polls(replay,k,polls,ads,G,33,True)
    replaced = branch=="AbsoluteStart"
    expected = ["full_copy"] if replaced and CASES[case]>12 else []
    assert [x.witness for x in t.checks]==expected, t.checks
    baseline=len(t.checks)
    assert repeated(ads,polls)==replaced
    assert [e.record.work.binding.request for e in ads]==([20,36] if replaced else [20])
    assert (k.index,k.tier)==(147,13)
    install = wire.installs[cap.bindings[1,36]].record
    assert install.lower==c.Location(147,int(not replaced))
    assert wire.fences[cap.bindings[1,20]].at_us==G+22000
    assert install.order.at_us==G+23000
    assert len(t[c.Charge])==4*(2+replaced)
    assert all(v==33 or replaced and v==66 for v in peaks.values())
    responses = Counter()
    for e in t[c.Control]:
        r=e.record
        if r.stage=="encoded" and r.action!="setup":
            assert sum(x[2] for x in cap.accepted[ref(e)])==r.wire_B>0
            responses[r.action]+=r.wire_B
    # Entire directed link through teardown, excluding SETUP. Start
    # parameters include the target varint on the AbsoluteStart path.
    assert responses == Counter(add=994 if replaced else 948, remove=76,
                                ok=126, done=373, publish=45), responses
    positive=defaultdict(list)
    for e in t[c.Validation]:
        assert e.record.valid
        rr=e.record.receipt
        assert rr==cap.receipts[rr.complete]
        positive[rr.work.logical].append((rr,ref(e)))
    assert any(key.index==148 and key.tier==14 and rr[0][0].work.binding.request==38
               for key,rr in positive.items())
    old=CASES[case]
    if old==45:
        rr, = positive[k]
        assert rr[0].work.binding.request==20 and rr[0].complete_us==G+(18000 if case=="received" else 24000)
    else:
        assert len(cap.withdrawals["v0",1])==1
        assert next(iter(cap.withdrawals["v0",1]))[1]==old
        assert all(rr.work.binding.request==36 for rr,_ in positive[k])
    # After complete framing, even the abandoned old reader has claimed
    # the object identity. A new handoff is then a duplicate, not a receipt.
    duplicate = replaced and old >= 12
    assert sum(kind=="sub_duplicate" and row["key"]==[147,13]
               for _,_,kind,row in cap.sources["v0"].rows) == int(duplicate)
    assert len(positive[k]) == int(old==45 or replaced and old<12)
    assert sum(row["alias"] in (20,36) for _,_,kind,row in cap.sources["relay"].rows
               if kind=="open") == 1+replaced
    work=SimpleNamespace(admissions={k:ads},polls={k:polls},rx=SimpleNamespace(positive=positive))
    abandoned=[e for e in t[c.RangeDelta] if e.record.action=="abandon" and e.record.work.logical==k]
    costs=Counter()
    for _,stage,_,n,_ in states(progress(SimpleNamespace(replay=SimpleNamespace(work=work)),k,33,abandoned),33,D):
        costs[stage]+=n
    assert costs["admitted"] == costs["opened"] == 33*(1+replaced)
    assert costs["partial"] == (7 if case=="partial" else 0)
    assert costs["accepted"]==max(0,old-12)+33*replaced
    assert costs["handed_off"]==33*((old==45)+replaced)
    assert costs["abandoned"]==33-max(0,old-12)
    assert costs["WT"]==min(3,old)+3*replaced
    assert costs["MoQT"]==min(9,max(0,old-3))+9*replaced
    assert costs["validated"]==33*len(positive[k])
    planned={e.record.work.logical:33 for e in t[c.Admission]}
    # Check the two direct directions with exactly the actual witnesses.
    closed = _settle_directions(t,cap.sessions,planned,cap.certified,wire.bindings,False)
    assert closed == {ref(e) for e in t[c.Settlement]} and len(closed)==2, t.checks
    assert not t.checks[baseline:], t.checks
    settlement(t,cap.sessions,planned,cap.certified,wire.bindings)
    # An actual comparison also requires the absent proxy witness.
    assert Counter(x.witness for x in t.checks[baseline:])==Counter(disposal=2,final_directions=1), t.checks[:5]
    print(branch,case,"repeat",replaced,"control",dict(responses),"B",dict(costs),
          "D settled both ways, 1701/1701 per direction")


if __name__ == "__main__":
    for branch in ("LargestObject","AbsoluteStart"):
        for case in CASES:
            check(Path(sys.argv[1])/(branch+"-"+case),branch,case)
