"""Private, descriptive I1 v3.1 timing joins. Never imported by the live controller."""
from collections import Counter
from i1.common import CLOCK, g, require
from i1.schema import limits


def difference(end,start):
    return None if end is None or start is None else end-start


def lag(k,anchor,report):
    """Only commits and gate inputs share a viewer sequence. A raw read has none."""
    j=anchor["i"]-k
    out=dict(k=k,j=j,anchor_us=anchor["anchor_us"],anchor_seq=anchor["anchor_seq"],
             tick_read_us=anchor["tick_read_us"],commit_us=None,commit_seq=None,slack_us=None,
             read_slack_us=None,available="unknown",at_read="unknown",reason=None,read_reason=None)
    if j<0:
        return dict(out,available="N/A",at_read="N/A",reason="startup",read_reason="startup")
    require(report["viewer"]==anchor["viewer"] and report["j"]==j,"lag identity")
    t,s=report["commit_us"],report["commit_seq"]
    out.update(commit_us=t,commit_seq=s,report_status=report["D"],anchor_status=anchor["D"])
    for source in (report,anchor):
        if not source.get("paired",True) or not source.get("coverage",True) or source.get("reason") in (
                "impossible report order","impossible anchor order"):
            reason=source.get("reason") or "uncertain binding or coverage"
            return dict(out,reason=reason,read_reason=reason)
    if t is None or s is None:
        return dict(out,reason="missing first commit",read_reason="missing first commit")
    raw=out["tick_read_us"]
    if raw is not None:
        out["read_slack_us"]=raw-t
        if t==raw:
            out["read_reason"]="unordered equal microsecond"
        else:
            out["at_read"]="yes" if t<raw else "no"
    else:
        out["read_reason"]="missing attested tick"
    a,b=out["anchor_us"],out["anchor_seq"]
    if a is None or b is None:
        out["reason"]="missing gate input"
    elif s==b or (t<a and s>b) or (t>a and s<b):
        out["reason"]="contradictory viewer order"
    else:
        out["slack_us"]=a-t
        out["available"]="yes" if (t,s)<(a,b) else "no"
    return out


def common(n,master,v,row):
    c,alias,group,obj=row["key"]
    sender,receiver=row["sender"],row["receiver"]
    tx,rx=(sender,c),(receiver,c)
    stream=n.evidence.bound.get((tx,(c,alias,group)))
    peer=n.evidence.bound.get((rx,(c,alias,group)))
    paired=(stream is not None and stream==peer and all(t in n.tags and (t,alias) in n.bindings for t in (tx,rx)))
    return dict(schema="mv.i1.timing.3.1",series=master["series"],slot=master["slot"],
                attempt=master["attempt"],profile=n.ctx.profile,run=n.ctx.run,viewer=v,clock=CLOCK,
                t0_us=n.ctx.t0_us,O_us=n.ctx.t0_us+limits(n.ctx.kind)["O_us"],D_us=n.end,
                sender=sender,receiver=receiver,connection=c,sessions=[n.tags.get(t) for t in (tx,rx)],
                request=alias,alias=alias,incarnations=[n.bindings.get((t,alias)) for t in (tx,rx)],
                stream=stream,peer_stream=peer,group=group,subgroup=0,object=obj,paired=paired,
                refs={k:value for k,value in row.items() if k.endswith("_ref")},
                integrity="fault" if n.faults else "incomplete" if n.gaps else "checked",
                coverage=rx in n.coverage,deadline=row["deadline"],O=row["O"],D=row["D"])


def sender_problem(n,row,start):
    """Validate the local first positive poll independently of RX survival."""
    c,alias,group,j=key=row["key"]
    role=row["sender"]
    tag=role,c
    sid=n.evidence.bound.get((tag,key[:3]))
    if (role!=n.sender(key) or sid is None or tag not in n.tags or (tag,alias) not in n.bindings
            or n.writers.get((tag,sid),key[:3])!=key[:3] or row.get("ordinal",j)!=j):
        return "unpaired binding"
    if key in n.evidence.bad_jobs or key in n.evidence.totals:
        return "unproved poll sequence"
    sent=row.get("first_app")
    last=row.get("last_positive")
    if role in n.loaded and (role not in n.seals or sent is not None and n.seals[role]["through"]<sent):
        return "unsealed sender"
    if sent is None or not last or not 0<row.get("accepted",0)<=row["size"] or sent>last[1]:
        return "no positive application poll"
    scheduled=n.objects[key]["schedule_us"]
    offer=row.get("offered")
    if row["schedule"]!=scheduled or sent<scheduled or offer is not None and not scheduled<=offer<=sent:
        return "invalid FIFO order"
    if start=="offer":
        return None if offer is not None else "missing offer"
    gen=row.get("generation",row.get("gen"))
    if role in n.loaded and (alias==66 and "sample_ref" not in row or alias!=66 and "generation_ref" not in row):
        return "missing sender generation"
    if gen is None:
        return "missing generation"
    if not scheduled<=gen<=(offer if offer is not None else sent):
        return "invalid generation order"


def report_row(n,master,v,j,row):
    out=common(n,master,v,row)
    scheduled=n.ctx.t0_us+g(j)
    read=row.get("read") if "validated" in row and row.get("bytes")==32 else None
    sent=row.get("first_app")
    commit=row.get("commit") if read is not None else None
    gen=row.get("generation")
    offer=row.get("offered")
    valid_commit=commit is not None and read<=commit<=row["validated"]
    reason=None
    last=row.get("last_positive")
    require(row["key"]==(v+1,66,0,j),"report identity")
    if not out["paired"]:
        reason="unpaired binding"
    elif sent is None or last is None:
        reason="no positive application poll"
    elif read is None:
        reason="no attested report"
    elif (read<last[0] or gen is not None and (gen<scheduled or gen>(offer if offer is not None else sent))
          or offer is not None and offer>sent or commit is not None and not valid_commit):
        n.faults.append(("relay",(v,j),"report causality"))
        reason="impossible report order"
    elif read<last[1]:
        reason="overlapping poll/read"
    elif not out["coverage"]:
        reason="uncertain first receipt"
    elif commit is None:
        reason="missing first commit"
    ordered=(read is not None and out["paired"] and out["coverage"] and last and
             last[1]<=read<=row["validated"] and row.get("attested_read",read)==read and
             row.get("accepted")==32 and sender_problem(n,row,"offer") is None)
    queue=sender_problem(n,row,"generation")
    out.update(j=j,ordinal=row.get("ordinal"),scheduled_us=scheduled,sample_us=row.get("sample"),
               generation_us=gen,offer_us=row.get("offered"),first_poll=row.get("first_poll"),
               send_us=sent,handoff_us=row.get("handoff"),accepted_B=row.get("accepted",0),
               read_us=read,validation=row["D"] if read is None else "valid",
               validation_event_us=row.get("validated"),commit_us=commit,commit_seq=row.get("commit_seq"),
               availability_delay_us=difference(commit,sent) if ordered and valid_commit else None,
               read_delay_us=difference(read,sent) if ordered else None,
               commit_offset_us=difference(commit,scheduled) if valid_commit else None,
               queue_us=difference(sent,gen) if not queue else None,reason=reason)
    return out


def anchor_row(n,master,v,i,row):
    out=common(n,master,v,row)
    k=(0,1,0,3*i)
    obj=n.objects[k]
    scheduled=n.ctx.t0_us+g(i)
    require(row["key"]==k and obj["pts_us"]==g(i) and obj["event"]==i+1,"snapped anchor")
    attested=("validated" in row and row.get("read") is not None and
              row.get("attested_read")==row["read"] and row.get("bytes")==row["size"])
    tick=row.get("read") if attested else None
    valid=row.get("validated") if attested else None
    at,seq=n.evidence.inputs.get((v,(3*i,0)),(None,None))
    reason=None
    if not attested:
        reason="no attested tick"
        at=seq=None
    elif at is None:
        reason="missing gate input"
    elif not scheduled<=tick<=valid<=at:
        reason="impossible anchor order"
        n.faults.append(("relay",(v,i),reason))
        at=seq=None
    elif not out["paired"]:
        reason="unpaired binding"
    elif not out["coverage"]:
        reason="uncertain first receipt"
    snap=n.snapshots.get((v,i),{})
    join=n.joins.get((v,i),{})
    due=scheduled+150000
    out.update(i=i,pts_us=g(i),event=i+1,scheduled_us=scheduled,tick_read_us=tick,tick_valid_us=valid,
               anchor_us=at,anchor_seq=seq,anchor_ref=n.evidence.input_refs.get((v,(3*i,0))),
               tick_offset_us=difference(tick,scheduled),anchor_offset_us=difference(at,scheduled),
               cutoff_us=scheduled,snapshot_id=[n.ctx.run,v,i] if snap else None,
               freeze_us=snap.get("freeze"),decision_offset_us=difference(snap.get("freeze"),scheduled),
               freeze_seq=snap.get("seq"),winner=snap.get("winner"),
               snapshot_ref=n.snapshot_refs.get((v,i)),join_ref=n.join_refs.get((v,i)),
               activation_us=join.get("activation"),J_us=due,late=at>due if at is not None else None,
               cancellation_us=n.evidence.disconnect.get(v),closed=join.get("closed"),reason=reason)
    return out


def derive(n,master,rows):
    short = master.get("slot")=="functional" and master.get("series")=="I1-LITE"
    require(n.ctx.kind==("lifecycle" if short else "smoke") and master["run"]==n.ctx.run,"smoke identity")
    count = 30 if short else 420
    lookup={}
    for row in rows:
        if row["key"][1] in (1,66):
            require(row["key"] not in lookup,"duplicate timing identity")
            lookup[row["key"]]=row
    reports,pictures,counts=[],[],[]
    for v in range(3):
        history=[]
        totals={k:Counter() for k in (1,2)}
        for i in range(count):
            report=report_row(n,master,v,i,lookup[v+1,66,0,i])
            reports.append(report)
            history.append(report)
            a=anchor_row(n,master,v,i,lookup[0,1,0,3*i])
            a["lags"]=[]
            for k in totals:
                item=lag(k,a,history[i-k] if i>=k else None)
                if item["reason"]=="contradictory viewer order":
                    n.faults.append(("relay",(v,i),"lag order"))
                a["lags"].append(item)
                totals[k][item["available"]]+=1
            pictures.append(a)
        counts.append(dict(viewer=v,profile=n.ctx.profile,
                           lag={k:dict(totals[k]) for k in totals},
                           joined=sum(r["reason"] is None for r in history),
                           compared=sum(a["reason"] is None and any(x["available"] in ("yes","no")
                                        for x in a["lags"]) for a in pictures[-count:])))
    return dict(reports=reports,pictures=pictures,counts=counts)


def startup(n,v,link):
    tag="relay",v+1
    records=n.evidence.settlement.history[tag]
    table={}
    for i in range(30):
        a,b=g(i),g(i+1)
        batch=[s for s in records if not s.get("invalid") and a<=s["actual"]-n.ctx.t0_us<b]
        report=n.marks.get((v+1,66,0,i),{})
        queue=[size for t,size in link.get("queue",()) if a<=t<b] if not v else []
        drops=[size for t,size in link.get("drops",()) if a<=t<b] if not v else []
        table[i]=dict(samples=len(batch),cwnd_B=[s["cwnd"] for s in batch] or None,
                      flight_B=[s["flight"] for s in batch] or None,
                      pending_peak_B=max((s["pending"][0][3] for s in batch),default=None),
                      proxy_peak_B=max(queue,default=None),drop_B=sum(drops) if link and not v else None,
                      report_age_us=difference(report.get("read"),n.ctx.t0_us+a),
                      report_commit_us=report.get("commit"))
    return table
