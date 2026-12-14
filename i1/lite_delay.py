"""Private I1 descriptive delays. Every subtraction is end minus start, in µs."""
from collections import Counter, defaultdict

from i1.common import g, require
from i1.reductions import tails
from i1.schema import limits
from i1.timing import common, report_row, sender_problem

EVENTS = {
    "schedule":"scheduled g(j) for reports or u(j) for ticks",
    "generation":"generation stamp in the record",
    "offer":"FIFO admission at this sender",
    "send":"end of first positive Application poll",
    "read":"attested application last-byte read at this receiver",
    "commit":"first valid report commit",
    "previous_read":"attested read of the preceding scheduled index on this hop",
}
PAIRS=(("schedule","read"),("send","read"),("generation","send"),("offer","send"),
       ("previous_read","read"))
REPORT=(("schedule","commit"),("send","commit"),("read","commit"))


def point(n,master,row,report):
    c,_,_,j=row["key"]
    # Packet timing and the validation log's append time are never operands.
    stamp=dict(schedule=row["schedule"],generation=row.get("generation",row.get("gen")),
               offer=row.get("offered"),send=row.get("first_app"),read=row.get("read"),
               commit=row.get("commit"))
    join=report if report is not None else common(n,master,c-1 if c else None,row)
    sender={key:sender_problem(n,row,key) for key in ("generation","offer")}
    reason=None
    if not join["paired"]:
        reason="unpaired binding"
    elif not join["coverage"]:
        reason="uncertain first receipt"
    elif not row.get("validated") or row.get("bytes")!=row["size"] or stamp["read"] is None:
        reason="no attested read"
    elif row.get("attested_read",stamp["read"])!=stamp["read"]:
        reason="conflicting read"
    elif stamp["read"]<stamp["schedule"] or stamp["read"]>row["validated"]:
        reason="impossible order"
    commit=reason
    if not commit and stamp["commit"] is not None and not stamp["read"]<=stamp["commit"]<=row["validated"]:
        commit="impossible commit order"
    send=sender["offer"]
    if not reason and not send:
        if row.get("accepted")!=row["size"]:
            send="incomplete sender"
        elif stamp["read"]<row["last_positive"][0]:
            send="impossible order"
        elif stamp["read"]<row["last_positive"][1]:
            send="overlapping poll/read"
    return dict(j=j,stamp=stamp,reason=commit,read_reason=reason,send_reason=send,
                sender=sender,O=row["O"],D=row["D"])


def cohort(data,indices,cut,report):
    ids=sorted(indices)
    members=set(ids)
    summary={}
    for start,end in PAIRS+(REPORT if report else ()):
        samples=[]
        missing=Counter()
        late=[]
        for j in ids:
            x=data[j]
            if start=="previous_read" and j-1 not in members:
                missing["no adjacent scheduled predecessor"]+=1
                continue
            previous=data[j-1] if start=="previous_read" else x
            a=previous["stamp"]["read" if start=="previous_read" else start]
            b=x["stamp"][end]
            if end=="send":
                reason=x["sender"][start]
            elif start=="previous_read":
                reason=x["read_reason"] or previous["read_reason"]
                if not reason and a>b:
                    reason="reversed read order"
            else:
                reason=x["read_reason"] if end=="read" else x["reason"]
                if start=="send":
                    reason=reason or x["send_reason"]
            if reason:
                missing[reason]+=1
            elif a is None or b is None:
                missing["missing "+(start if a is None else end)]+=1
            elif max(a,b)>cut:
                missing["after cutoff"]+=1
                late.append(dict(index=j,start_us=a,end_us=b,delta_us=b-a))
            else:
                samples.append(b-a)
        summary[start+"_to_"+end+"_us"]=dict(start=start,end=end,**tails(samples,len(ids)),
                                                unknown=dict(missing),late_audit=late)
    return dict(indices=ids,cut_us=cut,metrics=summary,
                observations={h:dict(Counter(data[j][h] for j in ids)) for h in ("O","D")})


def delays(n,master,rows,result):
    t=n.ctx.t0_us
    pressure=n.ctx.kind=="pressure"
    if pressure:
        result["timing"]=dict(reports=[report_row(n,master,0,r["key"][3],r)
                                       for r in rows if r["key"][1]==66])
    result["timing"]["events_us"]=dict(EVENTS,anchor="viewer gate registration of validated tick 3i",
        freeze="snapshot freeze",tick_read="shared tick last-byte read")
    result["timing"]["differences_us"]={
        "availability_delay_us":["send","commit"],"read_delay_us":["send","read"],
        "commit_offset_us":["schedule","commit"],"queue_us":["generation","send"],
        "tick_offset_us":["schedule","tick_read"],"anchor_offset_us":["schedule","anchor"],
        "decision_offset_us":["schedule","freeze"],"slack_us":["commit","anchor"],
        "read_slack_us":["commit","tick_read"],"report_age_us":["schedule","read"]}
    reports={(r["viewer"],r["j"]):r for r in result["timing"]["reports"]}
    groups=defaultdict(dict)
    for row in rows:
        c,alias,_,j=row["key"]
        if alias in (0,1,66):
            report=reports[c-1,j] if alias==66 else None
            groups[c,alias][j]=point(n,master,row,report)
    cuts={"O":t+limits(n.ctx.kind)["O_us"],"D":n.end}
    result_rows=[]
    count=len(n.ledger["reports"])//(1 if pressure else 3)
    for (c,alias),data in sorted(groups.items()):
        report=alias==66
        require(set(data)==set(range(count if report else count*3)),"scheduled coverage")
        def both(ids):
            return {label:cohort(data,ids,cut,report) for label,cut in cuts.items()}
        def scheduled(a,b):
            return [j for j,x in data.items() if a<=x["stamp"]["schedule"]-t<b]
        kind="report" if report else "tick"
        track=dict(viewer=c-1 if c else None,kind=kind,hop="viewer to relay" if report else
                   "relay to viewer" if c else "shared to relay",setting=n.ctx.profile,
                   scheduled=both(data),phases=[])
        if report:
            reasons=Counter()
            for j,x in data.items():
                if j+3>=count:
                    reasons["N/A"]+=1
                    continue
                due=t+g(j+3)
                commit=x["stamp"]["commit"]
                read=x["stamp"]["read"]
                if x["reason"] or commit is None:
                    reasons[x["reason"] or "missing first commit"]+=1
                elif commit<=due:
                    reasons["available"]+=1
                else:
                    reasons["validation after cutoff" if read<=due else "read after cutoff"]+=1
            track["commit_by_g_j_plus_3"]=dict(reasons)
        if pressure:
            for sec,window in result["windows"].items():
                a=sec*1000000
                b=a+1000000
                w=window[kind]
                require(w["scheduled"]==scheduled(a,b),"pressure identities")
                w["delays"]={k:both(w[key]) for k,key in (("scheduled","scheduled"),("active","work"),("carried","carry"))}
                w["deferred"]=[j for j in w["scheduled"] if (data[j]["stamp"]["send"] or t+b)>=t+b]
                w["later_reads"]=[j for j in sorted(set(w["scheduled"]+w["work"]))
                                  if (data[j]["stamp"]["read"] or 0)>=t+b]
        else:
            for a,b in ((0,3),(3,9),(9,14)) if count==420 else ((0,1),):
                track["phases"].append(dict(start_s=a,end_s=b,
                    scheduled=both(scheduled(a*1000000,b*1000000))))
        result_rows.append(((c,alias),track))
    return result_rows
