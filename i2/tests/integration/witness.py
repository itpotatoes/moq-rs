"""Offline engineering assertions only. Never export the W7 metric tables."""
from collections import Counter
from dataclasses import replace

from i1.common import digest, encode, require
from i2 import schema as c
from i2.replay.choice import g
from i2.replay.evidence import ref
from i2.replay.work import repeated
from i2.tests.integration.joined import EXPECT


def q5(cap, replay, rx, name, case):
    admissions, obj = EXPECT[name]
    wire, work = replay.wire, replay.work
    due = cap.time.t0_us + g(147)
    key = c.OpportunityKey(cap.attempt.slot.stable_id, 0, "visual", 147, 13)
    ads, polls = work.admissions[key], work.polls[key]
    ids = [e.record.work.binding.request for e in ads]
    opens = [e.record.work.binding.request for e in polls if e.record.result == "acquired"]
    require(ids == opens == admissions and repeated(ads, polls) == (obj == 0), "Q5 dispatch")
    require(len(work.catalogue) == 420 and work.joined[0,147] and key in work.ingress, "W2 gates")
    old, new = (cap.bindings[1,i] for i in (20,36))
    fence, install = wire.fences[old], wire.installs[new]
    require((fence.at_us, install.at_us) == (due+22000, due+23000), "replacement time")
    require(install.record.lower == c.Location(147,obj), "frozen lower bound")
    require(wire.intervals[new].reaches(147,due,cap.time.drain_us) == (obj == 0), "range")
    (receipt, validation), = work.rx.positive[key]
    read = due+(18000 if case=="received" else 24000)
    require(receipt.work.binding == old and receipt.complete_us == read, "old reader")
    require(any(r.work.binding.request == 38 for r,_ in
                work.rx.positive[replace(key,index=148,tier=14)]), "later sibling")
    (_, width, _), = cap.withdrawals["v0",1]
    require(width == (19 if case=="received" else 3), "partial withdrawal")
    require(rx[2,"relay_to_viewer"].irreversible and
            rx[2,"relay_to_viewer"].fence.irreversible_us < cap.time.drain_us, "early close")
    control = Counter()
    for event in replay.trace[c.Control]:
        r = event.record
        if r.stage == "encoded" and r.action != "setup" and ref(event) in cap.accepted:
            require(sum(z[2] for z in cap.accepted[ref(event)]) == r.wire_B > 0, "control bytes")
            control[r.action] += r.wire_B
    require(all(control[k] for k in ("add","ok","remove","done")), "response coverage")
    rows = cap.links["v0",1]
    fifo = [seq for seq,_,k,x in rows if k == "sub_fifo"]
    sent = [seq for seq,_,k,x in rows if k == "handoff"]
    require(len(fifo) == len(sent) == 420 and fifo[418] < fifo[419] < sent[418] < sent[419], "FIFO suffix")
    require(all(x["received"] == x["expected"] == 420 for _,_,k,x in cap.sources["relay"].rows
                if k == "report_suffix"), "report suffix")
    answers = [(seq,at,x) for seq,at,k,x in rows if k=="sub_response" and x["id"]==20]
    ok, done = answers
    require(ok[2]["ok"] and done[2]["done"] and ok[0] < done[0], "response order")
    return dict(verdict="fail" if obj == 0 else "pass", viewer=0, picture=147, tier=13,
                admissions=ids, acquired=opens, lower=[147,obj], old_complete_us=read,
                validation=validation.as_dict(), fence_us=fence.at_us, install_us=install.at_us,
                partial_cursor_B=width, fifo_and_handoffs=fifo[-2:]+sent[-2:],
                response_us=[ok[1],done[1]], encoded_B=dict(control), sibling_request=38,
                early_terminal_us=rx[2,"relay_to_viewer"].fence.irreversible_us)


def arm(replay, inp, name):
    dec, work = replay.decisions, replay.work
    choice = lambda v,i: dec.choices[v,i][0]
    require(all(ch and actual for ch,actual in dec.choices.values()), "unresolved decision")
    if name == "Full":
        for i,f in enumerate(inp.frames):
            require(set(choice(0,i).layers) == set(f.sizes), "FULL occupancy")
            for tier in f.sizes:
                k = c.OpportunityKey(inp.attempt.slot.stable_id,0,"visual",i,tier)
                require(work.opens[k] and work.joined[0,i] and work.ingress[k], "FULL opens")
    if name == "AllBase":
        require(set(choice(0,3).layers) == {1,2,3,5,6,7}, "ALLBASE equality and skip")
    if name == "Blind":
        require(set(choice(0,3).layers) == {3,4,5,6,7,8} and
                all(choice(0,i).history is None for i in range(420)), "BLIND rank")
    if name in ("L1","L6","L30"):
        interval = int(name[1:])
        for i in range(3,420):
            r = i-(i-3)%interval
            ch = choice(0,i)
            require(ch.refresh == r and ch.mask == inp.truth[0][r-3], "refresh history")
        require(any(choice(0,i).reason == "first_base" for i in range(420)), "vacancy")
        if interval > 1:
            require(not work.joined[0,33] and work.joined[0,38] and
                    choice(0,38).refresh==33, "hold recovery")
    if name in ("Fresh","Relay"):
        for v in range(3):
            missed, actual = dec.choices[v,96]
            require(missed.shadow_only and actual.shadow_only and not actual.executed and
                    not work.joined[v,96] and work.joined[v,97], "late shadow")
            for i in (6,7,8):
                require(dec.anchors[v,i].at_us==inp.timeline.t0_us+g(i)+10001+v, "staggered A")
            for i in (3,4,5,417,418,419):
                a = dec.anchors[v,i].record.order
                h = dec.shadows[v,i]
                r,f = h["R_shadow"],h["F_shadow"]
                require(r.winner.index == i-3 and f.winner.index == i-int(i%3 == v), "R/F stagger")
                require(choice(v,i) == (f if name=="Fresh" else r), "selector")
                now = next(x.commit.order for x in dec.histories[v]["relay"] if x.commit.index == i)
                require(a.at_us == now.at_us and (a.seq < now.seq) == (i%3==v), "anchor tie")


def verify(cap,inp,schedule,pins,results,name,case):
    replay,table,rx = results
    counts = Counter(x.witness for x in replay.checks)
    require(len(cap.lifecycle)==len(cap.meters)==8 and len(rx)==7, "owner paths")
    require(len(replay.decisions.records)==len(replay.decisions.anchors)==1260, "decision count")
    require(sum(k.media=="tick" and k.viewer is None for k in replay.work.rx.positive)==1260, "ticks")
    require(table["attempt"]==inp.attempt and len(table["score"]["viewers"])==3, "W7 roster")
    require(len(replay.proofs)==3*sum(e.record.schedule.key.media!="picture" for e in schedule.rows),
            "proof denominator")
    require(replay.wire.complete, "incomplete wire")
    unknown = [p for p in replay.proofs if p.presence=="unknown"]
    if name=="AbsoluteStart":
        require(len(unknown)==3261 and counts == Counter(reentry_work=2, full_copy=2, capture=2, unknown_endpoint=len(unknown))
                and {x[2] for x in cap.issues}=={"sub_duplicate"} and
                all(p.key.viewer==0 and p.key.media in ("visual","tick") for p in unknown),
                "unexpected adverse evidence")
    else:
        require(not table["cost"]["unknown"], "W7 gaps")
        require(not counts and not unknown and not cap.issues and not any(r.errors for r in rx.values()),
                "unexpected replay gap")
    meters = {}
    for (role,n),(log,inv,grid,result) in cap.meters.items():
        require(not grid["missing"] and len(grid["valid"])>=1701, "grid")
        if result:
            require(result["status"]=="settled" and result["pending_D_B"]==0, "disposal")
        meters[f"{role}.{n}"] = dict(grid=len(grid["valid"]), settled=bool(result))
    require(sum(m["settled"] for m in meters.values())==7, "directed meters")
    arm(replay,inp,name)
    chosen=[replay.decisions.choices[0,i][0].layers for i in range(420)]
    return dict(viewer0_layers_sha256=digest(encode(chosen)),version="mv.i2.offline.4", test_only=True, lock=False, name=name, case=case,
                profile=inp.attempt.slot.profile.value, decisions=1260, ticks=1260, pictures=420,
                viewers=3, checks=dict(counts), meters=meters, proofs=len(replay.proofs),
                stubs=["endpoint pin authority","host","W8","W6 media","proxy drain"],
                pins={str(k):v for k,v in pins[1].items()}, projection=table["projection"].sha256,
                native={role:s.pin for role,s in cap.sources.items()},
                q5=q5(cap,replay,rx,name,case) if name in EXPECT else None)
