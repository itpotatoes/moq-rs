"""Exercise Rust handlers by virtual clock and compare raw inputs with independent replay."""
import copy
import subprocess
import unittest
from pathlib import Path

from i1.common import D, decode, encode, g, layers, occupancy
from i1.oracle import compare, csv_rows, json_cases
from i1.pins import REPO
from i1.plan import opportunities, read_table, truth
from i1.schema import Context
from i1.replay import (ages, audit_catalogue, audit_gates, audit_snapshots, clone_flags, history,
                       reconstruct, reconcile, report_rows, snapshot_flags)
from i1.terminal import expand, terminal

T0, RUN = 20_000_000, 42
DRIVER = REPO/"target/debug/examples/i1_driver"


def run(script):
    # Coverage and immutable evidence belong exclusively to the offline checker.
    script = {k:v for k,v in script.items() if k not in ("scope", "binding")}
    return decode(subprocess.run([DRIVER], input=encode(script), stdout=subprocess.PIPE,
                                 check=True, timeout=10).stdout)


def mask(tiles):
    return sum(1 << int(t, 16) for t in tiles if t != "-")


def tiers(tokens):
    return [2*int(s[1],16)+(1 if s[0]=="b" else 2) for s in tokens.split() if s != "-"]


def tokens(layers):
    return " ".join(("b" if k%2 else "e")+format((k-1)//2, "x") for k in layers) or "-"


def report(v, j, raw, read, commit):
    return dict(at=commit, report=dict(run=RUN, viewer=v, j=j, mask=raw,
                sample_us=T0+g(j), generation_us=T0+g(j), read_us=read))


def decisions(v, i, occupied, reports, freeze=5):
    v, i = int(v), int(i)
    events, rows = [], [0]*420
    rows[i] = mask(occupied)
    for record in reports.split():
        if record == "-":
            continue
        j, raw, read, commit = record.split(":")
        events.append(report(v, int(j), mask(raw), T0+g(i)+int(read), T0+g(i)+int(commit)))
    events.append(dict(at=T0+g(i)+freeze))
    events.sort(key=lambda e:e["at"])
    return dict(mode="Decisions", run=RUN, viewer=v, t0=T0, rows=rows, events=events,
                scope=dict(kind="fixture", count=i+1, covered=True))


def rebuild(script, i):
    first, _ = history(script["events"], RUN, script["viewer"], T0, 420)
    return reconstruct(T0, script["viewer"], i, script["rows"][i], first), first


def add(origin, value):
    return None if value=="-" else origin+int(value)


def gates(catalogue, events):
    return dict(mode="Gates", run=RUN, t0=T0, drain=T0+D, catalogue=catalogue,
                events=sorted(events, key=lambda e:e["at"]))


def event(at, key, op, v=0, **kw):
    return dict(at=at, key=key, v=v, op=op, **kw)


def gate_inputs(i, selected, freeze, anchor, visual, cancel, open_ready, write_ready,
                v=0, write_first=False, attach=False, cleanup=True):
    i = int(i)
    key, origin = (i,1), T0+g(i)
    def at(offset, op, **kw):
        return event(origin+int(offset), key, op, v, **kw)
    data = [at(freeze,"freeze",layers=[1] if selected=="1" else [])]
    if anchor != "-":
        data.append(at(anchor,"anchor"))
    if visual == "partial":
        data.extend([at(1,"partial"),at(2,"reset")])
    else:
        data.append(at(visual,"attach" if attach else "visual"))
    if cleanup:
        data.append(at(150001,"timer"))
    if cancel != "-" and not write_first:
        data.insert(0,at(cancel,"cancel"))
    # Ask the gate for a nonblocking poll at each input and each readiness
    # wake. Before admission, the gate must not invoke the writer at all.
    wake = {e["at"]-origin for e in data if e["op"] not in ("timer","cancel")}
    wake.update(int(val) for val in (open_ready,write_ready) if val!="now")
    for offset in sorted(wake):
        data.extend([at(offset,"open",n=int(open_ready=="now" or offset>=int(open_ready))),
                     at(offset,"write",n=int(write_ready=="now" or offset>=int(write_ready)))])
    if cancel != "-" and write_first:
        data.append(at(cancel,"cancel"))
    data.append(event(T0+D+1,key,"timer",v))
    return (v,key,10071), data


def project_gate(row, origin):
    c = row["state"]
    return dict(result=row["result"], earliest_admit=None if c["earliest"] is None
                else c["earliest"]-origin, opens=int(c["open"] is not None),
                positive=int(c["first"] is not None))


DECISION = ("v","i","occupied","reports")
GATE = ("i","selected","freeze","anchor","visual","cancel","open_ready","write_ready")


def inputs(row, names):
    return {name:row[name] for name in names}


def catalogue(table, phase, masks):
    rows = [table[(phase+i)%15] for i in range(420)]
    offers = [[(1+2*t+int(layer=="enh"),size+32)
               for t,layer,size,_ in layers(i,row)] for i,row in enumerate(rows)]
    reports = [[report(v,j,bits,T0+g(j)+1,T0+g(j)+2)["report"]
                for j,bits in enumerate(raw)] for v,raw in enumerate(masks)]
    return dict(mode="Catalogue", run=RUN, t0=T0, rows=list(map(occupancy, rows)),
                offers=offers, reports=reports, scope=dict(kind="episode", covered=True))


class Dispatch(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.dec = {row["case"]:inputs(row,DECISION) for row in csv_rows("decisions")}
        cls.gate = {row["case"]:inputs(row,GATE) for row in csv_rows("gate")}
        cls.replay = json_cases("replay")

    def test_decisions(self):
        count = 0
        for row in csv_rows("decisions"):
            script = decisions(**inputs(row,DECISION))
            result = run(script)
            self.assertFalse(result["errors"])
            snap = result["snapshots"][-1]
            flags = audit_snapshots(script, result["snapshots"])
            self.assertEqual(flags, ["duplicate_report"]*result["duplicates"])
            count += compare(row, dict(winner=snap["winner"], reason=snap["reason"],
                ordered_selection=tokens(snap["layers"]), duplicate_reports=result["duplicates"]),
                {"case",*DECISION})
        self.assertEqual(count,76)
        print("decisions.csv 19/19 76/76 fields", flush=True)

    def test_ages(self):
        count = 0
        for row in csv_rows("ages"):
            j, i = int(row["j"]), add(0,row["i"])
            origin = T0+g(j)
            use = T0+g(i or 0)
            values = ages(T0,420,j,*(add(origin,row[k]) for k in ("gen","read","commit")),
                          i, add(use,row["freeze"]), add(use,row["activation"]))
            count += compare(row, {k:values[k] for k in
                ("lag","first_due","miss","frames","freeze_age","activation_age")},
                {"case","j","i","gen","read","commit","freeze","activation"})
        self.assertEqual(count,48)
        self.assertEqual(ages(T0,420,5,None,None,None,covered=False)["miss"],"unknown")
        self.assertIsNone(ages(T0,120,117,None,None,None)["miss"])
        print("ages.csv 8/8 48/48 fields", flush=True)

    def test_cutoff_and_rejections(self):
        script = decisions(**self.dec["cut_equal"])
        cutoff = T0+g(15)
        script["events"].insert(-2,dict(at=cutoff))
        # Wake at exact equality cannot freeze i15, even before the tied commit.
        actual = run(script)["snapshots"]
        self.assertEqual((actual[-1]["freeze"],actual[-1]["winner"]),(cutoff+5,12))
        self.assertEqual(audit_snapshots(script,actual),[])
        bad = copy.deepcopy(actual)
        bad[-1]["cutoff"] += 1
        self.assertIn("cutoff",audit_snapshots(script,bad))
        self.assertIn("snapshot_inventory",audit_snapshots(script,bad[:-1]))
        script = decisions(**self.dec["cut_minus"])
        r = script["events"][-2]
        for field, value in (("run",43),("viewer",2),("mask",1),("sample_us",5),
                             ("generation_us",cutoff+1),("read_us",cutoff+10),("j",420)):
            broken = copy.deepcopy(script)
            broken["events"][-2]["report"][field] = value
            got = run(broken)
            self.assertEqual(got["errors"],["invalid report" if field != "read_us"
                                              else "commit precedes read"])
            self.assertEqual(got["snapshots"][-1]["winner"],11)
        script["events"].insert(-1,dict(at=cutoff,report={**r["report"],"mask":7}))
        got = run(script)
        self.assertEqual((got["duplicates"],got["conflicts"]),(1,1))
        self.assertEqual(got["snapshots"][-1]["candidate"]["record"],r["report"])

    def test_all_clocks_and_isolation(self):
        phase, masks, _ = truth()
        rows = read_table()
        occ = [sum(1<<t for t,p in enumerate(rows[(phase+i)%15]) if p[0]) for i in range(420)]
        def exercise(v, raw, substitutions=0):
            events = [report(v,j,b,T0+g(j)+1,T0+g(j)+2) for j,b in enumerate(raw)]
            events.append(dict(at=T0+g(419)+150001))
            script = dict(mode="Decisions",run=RUN,viewer=v,t0=T0,rows=occ,events=events,
                          scope=dict(kind="episode", covered=True))
            result = run(script)["snapshots"]
            self.assertEqual(len(result),420)
            self.assertEqual(audit_snapshots(script,result), ["report_truth"]*substitutions)
            return result
        slow = exercise(0,masks[0])
        for v in (1, 2):
            exercise(v, masks[v])
        permuted = masks[0][:80]+masks[0][80:][::-1]
        changed = exercise(0, permuted, sum(a != b for a,b in zip(masks[0], permuted)))
        self.assertEqual(slow[:83],changed[:83])
        self.assertNotEqual(slow[83:],changed[83:])
        # C03 changes only v0's suffix in a shared three-viewer run.
        original = run(catalogue(rows, phase, masks))["viewers"]
        alternate = [permuted, masks[1], masks[2]]
        other = run(catalogue(rows, phase, alternate))["viewers"]
        self.assertEqual(len(original), 3)
        self.assertEqual(sum(len(log["snapshots"]) for log in original[1:]), 840)
        self.assertTrue(original[1:] == other[1:], "fast evidence changed with slow reports")
        self.assertEqual(original[0]["snapshots"][:83], other[0]["snapshots"][:83])
        self.assertNotEqual(original[0]["snapshots"][83:], other[0]["snapshots"][83:])
        self.assertIn(7,slow[3]["layers"])
        missing = exercise(0,[])
        self.assertEqual(missing[419]["reason"],"missing")

    def checked_gates(self, script):
        script["scope"] = dict(kind="gate_fixture", covered=True)
        result = run(script)
        self.assertEqual(audit_gates(script,result),[])
        return result

    def test_gate(self):
        fields = 0
        for row in csv_rows("gate"):
            item, events = gate_inputs(**inputs(row,GATE))
            script = gates([item],events)
            output = self.checked_gates(script)
            final = output["final"][0]
            observed = final
            positives = [s for s in output["steps"] if s["state"]["first"] is not None]
            # Snapshot the first positive byte. Never stop before a cancellation.
            if positives and all(e["op"]!="cancel" for e in events):
                observed = positives[0]
                self.assertEqual(observed["state"]["prefix"],1)
                self.assertEqual(final["result"],"drain_stop")
            self.assertEqual(final["state"]["prefix"],int(bool(positives)))
            origin = T0+g(item[1][0])
            fields += compare(row,project_gate(observed,origin),{"case",*GATE})
            if observed["state"]["first"] == T0+D:
                self.assertEqual(project_gate(final,origin),
                    dict(result="drain_stop",earliest_admit=3033334,opens=1,positive=1))
        self.assertEqual(fields,96)
        print("gate.csv 24/24 96/96 fields, D admission and D+1 stop", flush=True)

    def test_joined(self):
        for name in ("after_missing","after_closure"):
            a, first = gate_inputs(**self.gate["missing_anchor"])
            b, second = gate_inputs(**self.gate[name])
            script = gates([a,b],first+second)
            out = self.checked_gates(script)
            i15, i16 = out["final"]
            self.assertEqual((i15["result"],i15["state"]["open"],i15["state"]["first"]),
                             ("anchor_missing",None,None))
            self.assertEqual(i16["state"]["admit"],T0+(533348 if name=="after_missing" else 650002))
            balances = out["logs"][0]["charges"]
            self.assertEqual([e["refs"] for e in balances],[1,2,1,0])
            self.assertEqual([e["bytes"] for e in balances],[10071,20142,10071,0])
            expected = [16,15] if name=="after_missing" else [15,16]
            self.assertEqual([e["key"][0] for e in balances[2:]],expected)
            self.assertEqual(i16["state"]["charge"],balances[1]["seq"])
            self.assertEqual([e["seq"] for e in balances if e["key"][0]==16 and not e["add"]],
                             [i16["state"]["release"]])
            if name=="after_closure":
                at_close = next(s for e,s in zip(script["events"],out["steps"])
                                if e["at"]==T0+650001 and e["op"]=="timer")
                self.assertEqual(at_close["waiting"],[1,10071])
                self.assertEqual(at_close["jobs"],0)
                broken=copy.deepcopy(out)
                broken["logs"][0]["charges"][2]["key"]=[16,1]
                self.assertIn("reference_lifetime",audit_gates(script,broken))

    def test_shared_cancel_ties_and_delay(self):
        a,first = gate_inputs(**self.gate["cancel_clone"])
        b,second = gate_inputs(**self.gate["surviving_clone"],v=1,attach=True)
        out = self.checked_gates(gates([a,b],first+second))
        self.assertEqual(out["stores"],1)
        self.assertEqual([r["state"]["prefix"]>0 for r in out["final"]],[False,True])
        for write_first, label, n in ((False,"cancel_write",0),(True,"cancel_partial",1)):
            key, events = gate_inputs(**self.gate["first_tie"],write_first=write_first)
            out = self.checked_gates(gates([key],events))
            final = out["final"][0]
            self.assertEqual(project_gate(final,T0+g(15)),
                             dict(result=label,earliest_admit=20,opens=1,positive=n))
            self.assertEqual(final["state"]["job_releases"],1)
        key, events = gate_inputs(**self.gate["anchor_equal"],cleanup=False)
        out = self.checked_gates(gates([key],events))
        self.assertEqual(out["final"][0]["join"]["activation"], T0+650000)

    def test_snapshot_negatives(self):
        checks = 0
        for case in self.replay["snapshot_cases"]:
            script = decisions(**self.dec[case["decision"]],freeze=case["freeze"])
            i = int(self.dec[case["decision"]]["i"])
            expected, first = rebuild(script, i)
            logged = dict(winner=case["logged_winner"],layers=tiers(case["logged_selection"]))
            flags = snapshot_flags(expected, first, logged)
            self.assertEqual(case["expected"],"FAULT" if flags else "CLEAN")
            self.assertEqual(case.get("required_flag"),flags[0] if flags else None)
            checks += 1+int(bool(flags))
        self.assertEqual(checks,9)
        print("replay.json snapshots 5/5 9/9 fields", flush=True)

    def test_clone_negatives(self):
        checks = 0
        for case in self.replay["clone_cases"]:
            errors = [] if case["source_copies"]==1 else ["copies"]
            catalogue, events, decisions_to_bind = [], [], []
            complete, valid = case["ingress_complete"],case["ingress_valid"]
            for v, name in enumerate(("slow","fast")):
                if name not in case:
                    continue
                logged = case[name]
                inp = dict(self.dec[logged.get("decision",case["decision"])])
                if "fast" in case:
                    inp["occupied"] = "ef01234"
                i, tier = int(inp["i"]), tiers(case["tile_layer"])[0]
                key, origin = (i,tier), T0+g(i)
                script = decisions(**inp)
                expected, _ = rebuild(script,i)
                snaps = run(script)["snapshots"]
                decisions_to_bind.append((script, snaps))
                layers = snaps[-1]["layers"]
                self.assertEqual(expected["layers"],layers)
                selected = tier in expected["layers"]
                errors += clone_flags(selected,5,case["anchor"],complete,valid,logged,D-g(i))
                catalogue.append((v,key,10071))
                def action(t, op, **kw):
                    events.append(event(origin+t,key,op,v,**kw))
                action(5,"freeze",layers=layers)
                action(case["anchor"],"anchor")
                if v==0:
                    action(complete,"complete")
                action(valid,"attach" if v else "validate")
                if "open" in logged:
                    action(logged["open"],"open",n=1)
                    action(logged["first_byte"],"write",n=1)
                action(D-g(i)+1,"timer")
            joined = gates(catalogue, events)
            ledger = dict(run=RUN, t0=T0, clones=tuple(catalogue), occupied={i:mask(inp["occupied"])})
            out = self.checked_binding(joined, ledger, decisions_to_bind)
            self.assertEqual(out["stores"],1)
            self.assertIsNone(out["final"][0]["state"]["open"])
            if "fast" in case:
                self.assertEqual(out["final"][1]["state"]["first"],origin+67)
            self.assertEqual(case["expected"],"FAULT" if errors else "CLEAN")
            self.assertEqual(case.get("required_flag"),errors[0] if errors else None)
            checks += 1+int(bool(errors))
        self.assertEqual(checks,7)
        print("replay.json clones 4/4 7/7 fields", flush=True)

    def test_terminal_replay(self):
        checks = 0
        for c in self.replay["terminal_cases"]:
            events = expand(c["events"])
            verdict, faults, validated = terminal(c["route"],events)
            self.assertEqual((verdict,validated),(c["expected"],c["validated"]),c["name"])
            self.assertEqual(c.get("required_flag"),faults[0] if faults else None)
            checks += 2+int(bool(faults))
            if "unsubscribe" in events and "done(1)" in events:
                self.assertEqual(events[3:6],["done(1)","D","close"])
                early = terminal(c["route"],[e for e in events if e!="D"])
                self.assertEqual((early[0],early[1][0],early[2]),("FAULT","premature_retirement",0))
        self.assertEqual(checks,38)
        print("replay.json terminal 17/17 38/38 fields and early retirement fault", flush=True)

    def test_reverse_lookup(self):
        self.assertEqual(reconcile([1,2],[dict(key=1,selected=False,admit=None,open=None)],
                         [(1,"write"),(3,"receive")]),dict(unexpected=1,unexplained=1,missing=1))

    def checked_binding(self, joined, ledger, decisions_to_bind):
        joined["binding"] = ledger, decisions_to_bind
        out = self.checked_gates(joined)
        # Keep legal gate inputs and output fixed. Only the independent
        # occupancy changes, so this must fail inside linked replay.
        changed = dict(ledger, occupied={i:0 for i in ledger["occupied"]})
        inconsistent = dict(joined, binding=(changed, decisions_to_bind))
        self.assertIn("occupancy", audit_gates(inconsistent, out))
        return out

    def test_catalogue(self):
        phase, masks, _ = truth()
        table = read_table()
        script = catalogue(table, phase, masks)
        run_id = f"{RUN:016x}"
        ctx = Context("smoke", "direct", run_id, T0, Path("/offline")/run_id)
        ledger = opportunities(ctx, table, phase)
        result = run(script)
        self.assertEqual(audit_catalogue(ledger, table, phase, script, result), [])
        self.assertEqual(result["sources"],11816)
        self.assertEqual(len(result["viewers"]),3)
        offers, occupied = script["offers"], script["rows"]
        for v, log in enumerate(result["viewers"]):
            self.assertEqual((log["jobs"],log["waiting"],log["inversions"]), (0,[0,0],0))
            planned, wanted_polls = [], []
            events = [dict(report=r, at=T0+g(i)+2) for i,r in enumerate(script["reports"][v])]
            first, _ = history(events,RUN,v,T0,420)
            reports = {j:(rec["report"]["generation_us"], rec["report"]["generation_us"],
                          rec["report"]["read_us"], rec["at"]) for j, rec in first.items()}
            active = {row["key"][0]:row["join"]["activation"] for row in log["inventory"]}
            samples = list(report_rows(T0,420,reports,log["snapshots"],active))
            self.assertEqual(sum(r["miss"] is not None for r in samples),417)
            self.assertEqual([r["j"] for r in samples if r["non_use"]],[417,418,419])
            self.assertEqual(samples[0]["uses"][0]["activation_age"],100020)
            for i, picture in enumerate(offers):
                wanted = reconstruct(T0,v,i,occupied[i],first)["layers"]
                origin = T0+g(i)
                for tier, size in picture:
                    chosen = tier in wanted
                    when = origin+21 if chosen else None
                    planned.append([i,tier,chosen,origin+10,origin+20,origin+20 if chosen else None,
                                    when,when,size if chosen else 0,int(chosen)])
                    if chosen:
                        wanted_polls.extend([[[i,tier],kind,n] for kind,n in
                                            (("Open",1),("Prefix",1),("Framing",4),("Application",size))])
            actual = []
            for row in log["inventory"]:
                c = row["state"]
                actual.append([*row["key"], c["selected"], c["valid"], row["join"]["activation"],
                               c["admit"], c["open"], c["first"], c["application"], c["job_releases"]])
            self.assertTrue(actual == planned)
            self.assertTrue([[p["key"], p["kind"], p["accepted"]] for p in log["polls"]] == wanted_polls)
        print("11816 shared visuals, 35448 clone records, 1260 snapshots independently checked",flush=True)
        # Deleting the same entry from the script and output cannot shrink the ledger.
        slow = result["viewers"][0]
        script["offers"][-1].pop()
        slow["inventory"].pop()
        rejected = next(r for r in slow["inventory"] if not r["state"]["selected"])
        rejected["state"].update(selected=True, open=T0+D)
        rejected["join"]["version"][1] = 2
        slow["snapshots"][0]["high_water"] += 1
        slow["snapshots"].pop()
        slow["polls"].append(copy.deepcopy(slow["polls"][-1]))
        flags = audit_catalogue(ledger, table, phase, script, result)
        for fault in ("source_inventory", "clone_inventory", "unintended_forward", "version_join",
                      "high_water", "skipped_freeze", "raw_poll_inventory", "unexplained"):
            self.assertIn(fault, flags)

    def test_crossing_poll(self):
        key, drain = (419,1), T0+D
        events = [event(T0+g(419)+1,key,"freeze",layers=[1]),
                  event(T0+g(419)+2,key,"anchor"),event(drain-2,key,"visual")]
        events.extend([event(drain-1,key,"open",n=1),event(drain,key,"write",n=1,end=drain+1),
                       event(drain+1,key,"application",n=5),event(drain+2,key,"timer")])
        output = self.checked_gates(gates([(0,key,10071)],events))
        self.assertEqual(output["final"][0]["state"]["first"],drain+1)
        self.assertEqual(output["final"][0]["state"]["application"],0)
        self.assertTrue(output["logs"][0]["polls"][-1]["crossing"])

    def test_terminal_timestamps(self):
        tokens = ["forward(1)", "forward(2)", "fin(1)", "fin(2)", "done(2)", "close", "join", "retire"]
        audit = {}
        self.assertEqual(terminal("visual", tokens, timestamps=[D, D+1]+[D+2]*6, audit=audit),
                         ("OUTCOME", [], 1))
        self.assertEqual(audit["reads"], {1:(D, 0, True), 2:(D+1, 1, False)})
        self.assertEqual(audit["settlements"][2], ("fin", (D+2, 3, False)))
        self.assertEqual(audit["validated"], {1, 2})
        tokens = ["stream(0)", "report(0..5)", "D", "report(6..419)", "fin(0)", "done(1)",
                  "close", "join", "retire"]
        self.assertEqual(terminal("report", tokens), ("OUTCOME", [], 6))
