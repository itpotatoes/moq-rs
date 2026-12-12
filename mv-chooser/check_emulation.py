"""Independent, verification-only recount for the shipped one-hop script.

Also recomputes the documented decision state with exact Fractions and checks
(a) every batch's `changed` flag against the last parked state and (b) every
1 ms grid slot without a batch: the decision state there must equal the last
parked one, so no prediction flipped without a wake."""
from collections import Counter
from fractions import Fraction
from hashlib import sha256
from itertools import combinations
import json
from pathlib import Path
import sys

LABELS = dict(mode="verification", service="synthetic_timer", network_result=False,
              score_eligible=False, label="EMULATION ONLY")
ARMS = ("PR","B2","GS","GI","N2","SN")


def rate(r):
    return Fraction(r["num"],r["den"])


def passes(t, p, rates, downstream, edge, forecast):
    up = rate(rates["p0"])
    if not up or not downstream:
        return False
    return (t+forecast+100000*p["y"]/up+100000*p["w"]/downstream)<=edge


def check_choice(arm, row, parts, opening, snap, pool, rates, t, forecast):
    def passes_here(p, downstream, edge):
        return passes(t, p, rates, downstream, edge, forecast)

    def fit(p):
        return pool["objects"]>0 and pool["streams"]>0 and pool["bytes"]>=p["w"]

    ranked = []
    assert [c["part"] for c in row["candidates"]]==parts
    for c in row["candidates"]:
        p = c["part"]
        assert p["ready"] and p["r"]<=t<=p["expiry"] and c["fit"]==fit(p)
        n = None
        if snap is not None and arm not in ("PR","B2"):
            n = sum(passes_here(p, Fraction(opening[k] if arm=="GS" else lane["rate8"],8),
                                p["r"]+1000*lane["z"]) for k,lane in enumerate(snap))
        if n is not None and arm!="SN":
            gate = n>0
        else:
            gate = passes_here(p, rate(rates["fast"]), p["r"]+250000)
        assert c["matched"]==n and c["eligible"]==gate
        g = 3-p["layer"] if arm in ("B2","N2") else n
        score = Fraction((g or 0)*p["n"],p["M_i"]*p["y"])
        if gate:
            ranked.append(((-score,-p["i"],p["layer"],p["q"]),p["id"],fit(p)))
    ranked.sort()
    assert row["choice"]["unconstrained"]==(ranked[0][1] if ranked else None)
    fitting = [(key,oid) for key,oid,ok in ranked if ok]
    order = [oid for _,oid in fitting]
    tied = len(order)>1 and arm!="PR" and (arm in ("B2","N2") or snap is not None)
    tied = tied and fitting[0][0][0]==fitting[1][0][0]
    assert row["choice"]["order"]==order and row["choice"]["tied"]==tied
    assert row["choice"]["chosen"]==(order[0] if order else None)
    return order, tied


def count_pair(counts, left, right, fit):
    (a,x),(b,y) = left,right
    counts["denominator"]+=1
    counts["two_fitting"]+=fit>=2
    counts["both_idle"]+=not a and not b
    counts["same_nonnull"]+=bool(a and a[:1]==b[:1])
    counts["left_only"]+=bool(a and not b)
    counts["right_only"]+=bool(b and not a)
    counts["different_nonnull"]+=bool(a and b and a[0]!=b[0])
    counts["different"]+=a[:1]!=b[:1]
    counts["ties"]+=x or y
    counts["left_ties"]+=x
    counts["right_ties"]+=y
    counts["eligible_sets_differ"]+=set(a)!=set(b)
    ca = [i for i in a if i in b]
    cb = [i for i in b if i in a]
    counts["two_common"]+=len(ca)>=2
    counts["rank_flips"]+=ca!=cb
    counts["common_winner_changes"]+=ca[:1]!=cb[:1]
    counts["inverted_pairs"]+=sum(cb.index(i)>cb.index(j) for i,j in combinations(ca,2))


def cls(p):
    return 0 if p["layer"]<0 else 1 if p["layer"]==0 else 2


class Sigma:
    """The decision state as documented in src/engine.rs, rebuilt from the log."""
    def __init__(self, header):
        prof = header["profile"]
        self.plan = {o["part"]["id"]:o["part"] for o in header["plan"]["objects"]}
        self.ready = {i:p["ready"] for i,p in self.plan.items()}
        self.pools, self.opening = prof["pools"], prof["opening8"]
        self.forecast = prof["declared"]["forecast_us"]
        self.rates, self.snap, self.closing = prof["initial"], None, False
        self.queued, self.charges = set(), {}

    def balances(self):
        out = [dict(p) for p in self.pools]
        for c,w in self.charges.values():
            out[c]["bytes"]-=w; out[c]["objects"]-=1; out[c]["streams"]-=1
        return out

    def at(self, t):
        bal = self.balances()
        preds = {}
        if not self.closing and not any(self.plan[i]["layer"]<=0 for i in self.queued):
            o = bal[2]
            free = o["bytes"] if o["objects"]>0 and o["streams"]>0 else 0
            for i in self.queued:
                p = self.plan[i]
                if not self.ready[i] or p["w"]>free:
                    continue
                preds[(i,"S")] = passes(t,p,self.rates,rate(self.rates["fast"]),p["deadline"],self.forecast)
                for k,lane in enumerate(self.snap or ()):
                    edge = p["r"]+1000*lane["z"]
                    preds[(i,"L",k)] = passes(t,p,self.rates,Fraction(lane["rate8"],8),edge,self.forecast)
                    preds[(i,"O",k)] = passes(t,p,self.rates,Fraction(self.opening[k],8),edge,self.forecast)
        cols = None if self.snap is None else tuple((l["rate8"],l["z"]) for l in self.snap)
        return (self.closing, tuple(sorted((i,self.ready[i]) for i in self.queued)),
                tuple(tuple(sorted(b.items())) for b in bal),
                (rate(self.rates["p0"]),rate(self.rates["fast"])), cols, tuple(sorted(preds.items())))


def check(path):
    counters = {pair:Counter() for pair in combinations(ARMS,2)}
    sigma = parked = prev_t = None
    prev_active = False
    slots_checked = batches_compared = time_only = 0
    prefix = sha256()
    full = sha256()
    retired, pending, settled, queued, opportunities = set(), {}, set(), set(), set()
    snap = summary = None
    decisions = optional = both = 0
    with path.open("rb") as f:
        for i,raw in enumerate(f):
            line = json.loads(raw)
            assert summary is None and line["row"]==i and LABELS.items()<=line.items()
            full.update(raw)
            kind, x = line["kind"],line["payload"]
            if kind=="summary":
                summary = x
                assert summary["replay_sha256"]==prefix.hexdigest()
                continue
            prefix.update(raw)
            if kind=="header":
                assert i==0
                plan = {o["part"]["id"]:o["part"] for o in x["plan"]["objects"]}
                opening = x["profile"]["opening8"]
                rates = x["profile"]["initial"]
                forecast = x["profile"]["declared"]["forecast_us"]
                driver = x["driver"]
                sigma = Sigma(x)
                parked = sigma.at(0)
            if kind=="batch":
                t_b = x["input"]["now_us"]
                if prev_t is not None:
                    if prev_active:
                        parked = sigma.at(prev_t)
                    for slot in range(prev_t//1000*1000+1000, t_b, 1000):
                        assert sigma.at(slot)==parked, ("unhandled boundary", slot)
                        slots_checked += 1
                events = x["input"]["events"]
                for action in x["transition"]["actions"]:
                    if "InstallRates" in action:
                        rates = [e["Rates"] for e in events if "Rates" in e
                                 and e["Rates"]["sample_us"]==action["InstallRates"]][-1]
                        sigma.rates = rates
                    if "InstallReport" in action:
                        report = [e["Report"] for e in events if "Report" in e
                                  and e["Report"]["seq"]==action["InstallReport"]][-1]
                        snap = sorted(report["lanes"],key=lambda lane:lane["slot"])
                        sigma.snap = snap
                    if "Ready" in action:
                        sigma.ready[action["Ready"]] = True
                if "Shutdown" in events:
                    sigma.closing = True
                for action in x["transition"]["actions"]:
                    if "Enqueue" in action:
                        oid = action["Enqueue"]
                        assert oid in plan and oid not in queued and oid not in retired
                        queued.add(oid)
                        sigma.queued.add(oid)
                    if "Retire" in action:
                        oid = action["Retire"][0]
                        assert oid in plan and oid not in retired
                        retired.add(oid)
                        queued.discard(oid)
                        sigma.queued.discard(oid)
                    if "CreditReturn" in action:
                        key = action["CreditReturn"][0]
                        assert pending.pop(key["serial"])==key
                        settled.add(key["serial"])
                        del sigma.charges[key["serial"]]
                now = sigma.at(t_b)
                changed = x["transition"]["changed"]
                assert changed==(now!=parked), ("changed flag", t_b)
                batches_compared += 1
                quiet = not events and not any(k in a for a in x["transition"]["actions"]
                                                for k in ("Release","Retire","CreditReturn"))
                time_only += changed and quiet
                prev_active = changed and not sigma.closing
                if not prev_active:
                    parked = now
                prev_t = t_b
            if kind!="decision":
                continue
            decisions+=1
            d = x["step"]["decision"]
            arms = x["arms"]
            assert tuple(role["arm"] for role in arms)==ARMS
            assert [r["arm"] for r in arms if r["role"]=="driver"]==[driver]
            assert all(r["permit"] is None for r in arms if r["arm"]!=driver)
            ev = d["evaluations"]
            if ev:
                optional+=1
                assert tuple(e["arm"] for e in ev)==ARMS and d["rates"]==rates
                parts = [plan[i] for i in sorted(queued)]
                assert all(p["layer"]>0 for p in parts)
                values = {e["arm"]:check_choice(e["arm"],e,parts,opening,snap,
                                                  d["before"][2],rates,d["t_us"],forecast) for e in ev}
                fit = sum(c["fit"] for c in ev[0]["candidates"])
                assert bool(fit)==d["opportunity"]
                for role in arms:
                    assert role["chosen"]==next(iter(values[role["arm"]][0]),None)
                if fit:
                    key = (d["batch"],d["ordinal"])
                    assert key not in opportunities
                    opportunities.add(key)
                    both+=all(not order for order,_ in values.values())
                    for (a,b),counts in counters.items():
                        count_pair(counts,values[a],values[b],fit)
            else:
                assert not d["opportunity"]
            if d["recommended"]:
                key = d["recommended"]["token"]
                assert key["serial"] not in pending and key["serial"] not in settled
                queued.remove(key["id"])
                pending[key["serial"]]=key
                sigma.queued.discard(key["id"])
                sigma.charges[key["serial"]] = (cls(plan[key["id"]]),plan[key["id"]]["w"])
            assert len(pending)==x["step"]["outstanding"]
    assert not queued and not pending and retired==set(plan)
    assert len(settled)==sum(summary["admitted"])==summary["timer"]["returns"]
    assert summary["timer"]["completed_bytes"]==summary["timer"]["debited"]
    census = summary["census"]
    assert len(opportunities)==census["opportunities"] and both==census["all_masked"]
    for item in census["pairs"]:
        counted = counters.pop((item["left"],item["right"]))
        assert all(item["counts"][k]==v for k,v in counted.items())
    assert not counters and decisions==summary["decisions"]
    return dict(**LABELS, log_sha256=full.hexdigest(), rows=i+1, decisions=decisions,
                checked_arm_evaluations=optional*6, retired=len(retired), settled=len(settled),
                outstanding=len(pending), opportunities=len(opportunities), checked_pairs=15,
                batches_compared=batches_compared, quiet_slots_checked=slots_checked,
                time_only_changes=time_only)


if __name__=="__main__":
    assert __debug__
    print(json.dumps(check(Path(sys.argv[1])),separators=(",",":")))
