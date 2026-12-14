"""Rebuild the viewer timeline from input events, never from a claimed activation."""
from collections import defaultdict
from i1.common import encode,g,integer,require
from i1.replay import expected_snapshot

BAD = (KeyError,TypeError,IndexError,ValueError,OverflowError)


def gates(n):
    evidence=n.evidence
    timeline=defaultdict(dict)
    def sequence(v,seq,at,what):
        seq=integer(seq,1)
        if seq in timeline[v]:
            n.faults.append(("relay",what,"sequence reuse"))
        timeline[v][seq]=integer(at)
    for v,events in n.history.items():
        for j,event in events.items():
            sequence(v,event["seq"],event["at"],("report",j))
    for (v,key),(at,seq) in evidence.inputs.items():
        sequence(v,seq,at,key)
    for v,seq,at,kind in evidence.gate_sequence:
        try:
            sequence(v,seq,at,kind)
        except BAD:
            n.gaps.append((v,"gate sequence"))
    for v in range(3):
        if v not in evidence.balances:
            n.gaps.append((v,"gate resources"))
    prior={}
    for (v,i),occupied in sorted(n.occupied.items()):
        ident=v,i
        try:
            snap=n.snapshots[ident]
            freeze=integer(snap["freeze"])
            seq=integer(snap["seq"],1)
            sequence(v,seq,freeze,ident)
            if seq<=prior.get(v,0):
                n.faults.append(("relay",ident,"freeze order"))
            prior[v]=seq
            history={j:r for j,r in n.history[v].items() if r["at"]<freeze or
                     r["at"]==freeze and r["seq"]<seq}
            seqs={j:r["seq"] for j,r in history.items()}
            expected=expected_snapshot(n.ctx.t0_us,int(n.ctx.run,16),v,i,occupied,history,
                                       seqs,freeze,seq,max(seqs.values(),default=0))
            if freeze<=n.ctx.t0_us+g(i) or encode(expected)!=encode(snap):
                n.faults.append(("relay",ident,"snapshot mismatch"))
            else:
                n.selection[ident]=tuple(("b" if t%2 else "e")+format((t-1)//2,"x") for t in expected["layers"])
        except BAD:
            n.gaps.append((ident,"snapshot"))
            continue
        due=n.ctx.t0_us+g(i)+150000
        anchor=n.marks.get((0,1,0,3*i),{})
        anchor_at=evidence.inputs.get((v,(3*i,0)),(None,None))[0]
        if anchor_at is not None and ("validated" not in anchor or anchor_at<anchor["validated"]):
            n.faults.append(("relay",ident,"unvalidated anchor"))
            anchor_at=None
        if "validated" in anchor and anchor_at is None:
            n.gaps.append((ident,"anchor input"))
        active=max(freeze,anchor_at) if anchor_at is not None and max(freeze,anchor_at)<=due else None
        join=n.joins.get(ident)
        if not isinstance(join,dict):
            n.gaps.append((ident,"join"))
        elif (join.get("activation")!=active or join.get("anchor")!=anchor_at or
              join.get("version_seq")!=seq or join.get("freeze")!=freeze or join.get("closed") is not (active is None)):
            n.faults.append(("relay",ident,"join latch"))
        if freeze>due:
            n.terminal.append(("relay",freeze,"missed_decision"))
        for t in range(1,33):
            if not occupied>>((t-1)//2)&1:
                continue
            key=v+1,2*t,i,0
            selected=t in expected["layers"]
            m=n.marks[key]
            m["selected"]=selected
            if not selected and (any(k in m for k in ("offered","opened","read","header","committed")) or
                                 evidence.physical.get(key)):
                n.faults.append(("relay",key,"suppression leak"))
            try:
                clone(n,v,i,t,selected,freeze,active,due,m,key)
            except (TypeError,KeyError,IndexError):
                n.gaps.append((key,"clone state"))
            except ValueError as exc:
                n.faults.append(("relay",key,str(exc)))
    for v,events in timeline.items():
        ordered=[events[k] for k in sorted(events)]
        if ordered!=sorted(ordered):
            n.faults.append(("relay",v,"nonmonotonic commits"))


def clone(n,v,i,t,selected,freeze,active,due,m,key):
    e=n.evidence
    state=n.dispositions[key]
    upload=n.marks.get((0,2*t+1,i,0),{})
    visual=e.inputs.get((v,(i,t)),(None,None))[0]
    m.update(ingress=upload.get("read"),join=active)
    if visual is not None:
        require("validated" in upload and upload["validated"]<=visual,"before validation")
    elif "validated" in upload:
        n.gaps.append((key,"visual input"))
    cancel=e.cancel.get((v,(i,t)),e.disconnect.get(v))
    if "cancel" in state and not state.get("handoff") and not state.get("stopped"):
        require(state["cancel"]==cancel,"cancellation")
    if "failed_at" in state:
        require((state["failed_at"] is not None)==((v,(i,t)) in e.failed_inputs),"failed ingress history")
    if "valid" in state:
        require(state["valid"]==visual and state["complete"]==upload.get("read"),"ingress history")
    first=max(active,visual) if selected and active is not None and visual is not None else None
    if first is not None and (first>n.end or cancel is not None and cancel<first):
        first=None
    require(state["selected"] is selected and state["admit"]==state["earliest"]==first,"admission")
    m.update(admit=first,eligible=first)
    require(state.get("job_releases")==int(first is not None),"job balance")
    if first is not None:
        require(first<=state["job_release_at"] and (state["job_release_at"] in (cancel,state.get("handoff"))
                or state["job_release_at"]>n.end),"job release timing")
    charged=e.charges.get((v,(i,t),True))
    released=e.charges.get((v,(i,t),False))
    wait=max(freeze,visual) if visual is not None and selected else None
    # At a timestamp tie the viewer mutex orders ingress, freeze and anchor.
    join_seq=max(n.snapshots[v,i]["seq"],e.inputs.get((v,(3*i,0)),(None,0))[1])
    wait_seq=max(n.snapshots[v,i]["seq"],e.inputs.get((v,(i,t)),(None,0))[1])
    should_wait=(wait is not None and wait<=due and (active is None or wait_seq<join_seq) and
                 (cancel is None or wait<cancel))
    require(bool(charged)==bool(released) and bool(charged)==should_wait,"missing charge")
    require(state.get("charge")== (charged and charged["seq"]) and
            state.get("release")== (released and released["seq"]),"charge ledger")
    if charged:
        require(charged["at"]==wait and charged["seq"]==wait_seq and released["seq"]>charged["seq"] and
                (released["at"] in (active,cancel) or active is None and released["at"]>due),"charge timing")
    polls=e.physical.get(key,[])
    require(polls==e.gate_polls.get(key,[]),"gate poll inventory")
    if first is None:
        require(not polls and "offered" not in m and "opened" not in m,"dispatch without admission")
    else:
        require(all(first<=p[1]<=n.end and (cancel is None or p[1]<=cancel) for p in polls),"poll after cancellation")
    require(state.get("open")==next((b for stage,_,b,_,k in polls if k and stage=="Open"),None),"open stamp")
    for stage in ("Prefix","Framing","Application"):
        require(state.get(stage.lower(),0)==sum(k for name,_,_,_,k in polls if name==stage),"gate bytes")
    if "handoff" in state:
        app=[b for name,_,b,_,k in polls if k and name=="Application"]
        transferred=sum(k for name,_,_,_,k in polls if name=="Application")
        finish=app[-1] if app and transferred==n.objects[key]["app_B"] else None
        require(state["handoff"]==finish and state["first_app"]==(app[0] if app else None),"handoff history")
    if state.get("at_d") is None:
        n.gaps.append((key,"D inventory"))
    else:
        cut=state["at_d"]
        require(cut["cursor"]==sum(k for name,_,end,_,k in polls if name!="Open" and end<=n.end)
                and cut["opened"] is any(name=="Open" and k and end<=n.end for name,_,end,_,k in polls),"D cursor")
