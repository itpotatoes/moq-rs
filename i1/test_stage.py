"""Synthetic files for the saved A6 verifier. No socket or process creation."""
from collections import Counter,deque
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
from unittest import TestCase

from i1 import lite,lite_entry as entry
from i1.common import encode
from i1.launch import immutable

T=30000000


def generate(name,suite,link):
    """Construct an ideal, integer-clock journal using the exact pinned offers."""
    initial,steps,_,plan=suite.STAGES[name]
    tx=[[i,side,size,T+offset] for i,(offset,side,size) in enumerate(plan)]
    pending=deque()
    credit=link.BUCKET*8000000
    cursor=T
    rate=initial
    events=[]
    queued=0
    edges=[]
    def serve(until):
        nonlocal credit,cursor,queued
        while pending:
            event=pending[0]
            cost=event["bytes"]*8000000
            when=cursor+max(0,(cost-credit+rate-1)//rate)
            if when>until:
                break
            credit=min(link.BUCKET*8000000,credit+(when-cursor)*rate)-cost
            cursor=when
            event.update(service_us=when,sent_us=when+link.DELAY)
            queued-=event["bytes"]
            pending.popleft()
        credit=min(link.BUCKET*8000000,credit+(until-cursor)*rate)
        cursor=until
    for _,side,size,at in tx:
        if len(edges)<len(steps) and at>=T+steps[len(edges)][0]:
            offset,new=steps[len(edges)]
            serve(T+offset)
            rate=new
            edges.append([cursor,cursor,rate,queued])
        serve(at)
        dropped=not side and queued+size>link.LIMIT
        e=dict(down=not side,bytes=size,received_us=at,queue_before=0 if side else queued,
               service_us=None,sent_us=None,dropped=dropped)
        events.append(e)
        if side:
            e.update(service_us=at,sent_us=at+link.DELAY)
        elif not dropped:
            queued+=size
            pending.append(e)
    for offset,new in steps[len(edges):]:
        serve(T+offset)
        rate=new
        edges.append([cursor,cursor,rate,queued])
    serve(T+8000000)
    rx=[[*tx[i][:3],e["sent_us"]] for i,e in enumerate(events) if not e["dropped"]]
    rows=[]
    for down in (True,False):
        subset=[e for e in events if e["down"]==down]
        wire=[e for e in subset if not e["dropped"]]
        stats={}
        for label,part in (("in",subset),("out",wire),("queue_dropped",[e for e in subset if e["dropped"]])):
            stats[label+"_bytes"]=sum(e["bytes"] for e in part)
            stats[label+"_datagrams"]=len(part)
        bins=Counter()
        previous=gap=0
        for e in wire:
            bins[str((e["sent_us"]-T)//100000)]+=e["bytes"]
            gap=max(gap,e["service_us"]-max(previous,e["received_us"]))
            previous=e["service_us"]
        stats.update(sent_bytes_per_100ms=bins,max_datagram=max((e["bytes"] for e in subset),default=0),
                     max_queue_bytes=max((e["queue_before"]+e["bytes"] for e in wire),default=0) if down else 0,
                     max_busy_gap_us=gap)
        rows.append(dict(direction="down" if down else "up",start_us=T-100,end_us=cursor,t0_us=T,
                         receive_requested=4194304,receive_readback=8388608,delay_us=link.DELAY,
                         queue_bound=link.LIMIT,bucket_bytes=link.BUCKET,initial_bps=initial,
                         steps_planned_applied_bps_backlog=edges if down else [],stats=stats))
    return dict(tx=tx,rx=rx),events,rows


class Saved(TestCase):
    def test_files(self):
        _,link,suite=lite.a6()
        for empty in (True,False):
            with TemporaryDirectory() as tmp:
                path=Path(tmp)
                stages=list(entry.STAGES)
                expected=dict(offline=True)
                protocol=immutable(path/"protocol.json",dict(pin=expected,root=tmp,stages=stages,
                                   python=str(Path(sys.executable).resolve())))
                for stage in stages:
                    d=path/stage
                    d.mkdir()
                    initial,steps,_,plan=suite.STAGES[stage]
                    cfg=link.config(T,suite.RELAY,suite.PROXY,suite.VIEWER,initial,steps)
                    immutable(d/"manifest.json",dict(stage=stage,config=cfg,argv=link.command(d,cfg)))
                    immutable(d/"schedule.json",steps)
                    if empty:
                        endpoints=dict(tx=[None]*len(plan),rx=[None])
                        events=[]
                        rows=[]
                        for side in ("down","up"):
                            stats={k+v:0 for k in ("in_","out_","queue_dropped_") for v in ("bytes","datagrams")}
                            stats.update(sent_bytes_per_100ms={},max_datagram=0,max_queue_bytes=0,max_busy_gap_us=0)
                            rows.append(dict(direction=side,start_us=T-1,t0_us=T,receive_requested=4194304,
                                receive_readback=8388608,delay_us=link.DELAY,queue_bound=link.LIMIT,
                                bucket_bytes=link.BUCKET,initial_bps=initial,stats=stats,
                                steps_planned_applied_bps_backlog=[[T+t,T+t,r,0] for t,r in steps] if side=="down" else []))
                    else:
                        endpoints,events,rows=generate(stage,suite,link)
                    (d/"endpoints.json").write_bytes(encode(endpoints))
                    for filename,records in (("link.jsonl",rows),("link.timing.jsonl",events)):
                        with (d/filename).open("xb") as f:
                            for row in records:
                                f.write(encode(row))
                    for file in ("emulator.log","link.ready"):
                        (d/file).touch()
                    checks,observed=link.verify(d,cfg)
                    if not empty:
                        entry.verify_traffic(stage,suite,link,T,endpoints,observed,checks)
                    immutable(d/"checks.json",checks)
                outcome=dict(protocol=protocol,artifacts=entry.artifacts(path,stages),stages=stages,wall_us=20000000)
                if empty:
                    with self.assertRaisesRegex(ValueError,"socket ingress loss",msg="no empty pass"):
                        entry.verify_stages(path,outcome,expected,suite,link)
                else:
                    entry.verify_stages(path,outcome,expected,suite,link)
                    with self.assertRaisesRegex(ValueError,"suite wall",msg="saved suite deadline"):
                        entry.verify_stages(path,dict(outcome,wall_us=45000001),expected,suite,link)
                    d=path/"latency"
                    checks=entry.load(d/"checks.json")
                    checks["down"]["endpoint_delay_us"]=[0]*30
                    (d/"checks.json").rename(d/"original.json")
                    immutable(d/"checks.json",checks)
                    outcome.update(artifacts=entry.artifacts(path,stages))
                    with self.assertRaisesRegex(ValueError,"stage predicates",msg="derived checks"):
                        entry.verify_stages(path,outcome,expected,suite,link)

    def test_endpoints(self):
        _,link,suite=lite.a6()
        endpoints,events,_=generate("latency",suite,link)
        def check():
            checks=dict(up={},down={})
            entry.verify_traffic("latency",suite,link,T,endpoints,events,checks)
            for side in ("down","up"):
                self.assertEqual(checks[side].get("endpoint_delay_us"),[10000]*30,"endpoint delays")
        check()
        for field,index,value,reason in (("tx",2,95,"TX plan"),("tx",3,T-1,"TX plan"),
                                          ("rx",1,1,"RX identity"),("rx",3,T+9999,"socket egress"),
                                          ("rx",3,T+11001,"delay tolerance")):
            row=endpoints[field][0]
            old=row[index]
            row[index]=value
            with self.assertRaisesRegex(ValueError,reason,msg="endpoint check "+reason):
                check()
            row[index]=old
        events[0]["bytes"]=95
        with self.assertRaisesRegex(ValueError,"ingress identity",msg="packet size"):
            check()
        events[0]["bytes"]=96
        events[0]["received_us"]=T-1
        with self.assertRaisesRegex(ValueError,"ingress identity",msg="arrival precedes send"):
            check()
        events[0]["received_us"]=T
        del endpoints["rx"][0]
        with self.assertRaisesRegex(ValueError,"socket egress",msg="retained sequence"):
            check()

    def test_predicates(self):
        _,link,suite=lite.a6()
        for stage,reason in (("saturation","edge saturation"),("burst","burst byte boundary"),
                             ("high_peak","peak pressure")):
            endpoints,events,rows=generate(stage,suite,link)
            edges=[dict(offset_us=t,first_service_us=1,backlog=1) for t,_ in suite.STAGES[stage][1]]
            stats=rows[0]["stats"]
            def check():
                entry.verify_traffic(stage,suite,link,T,endpoints,events,dict(down=stats,edges=edges))
            check()
            if stage=="high_peak":
                observed=dict(down=stats)
                entry.verify_traffic(stage,suite,link,T,endpoints,events,observed)
                self.assertEqual(observed.get("peak_profile"),suite.PEAK,"saved peak profile")
            stats["queue_dropped_datagrams"]=0
            with self.assertRaisesRegex(ValueError,reason,msg="required drops "+stage):
                check()
            stats["queue_dropped_datagrams"]=1
            if stage=="burst":
                stats["max_queue_bytes"]-=1
                with self.assertRaisesRegex(ValueError,"burst byte boundary",msg="byte cap"):
                    check()
                stats["max_queue_bytes"]+=1
                edges[0]["first_service_us"]=20001
                with self.assertRaisesRegex(ValueError,"unverified preload",msg="rise delay"):
                    check()
            if stage=="saturation":
                edges[0]["backlog"]=0
                with self.assertRaisesRegex(ValueError,"edge saturation",msg="both edges"):
                    check()
                edges[0]["backlog"]=1
                for r in endpoints["rx"]:
                    r[3]=T+7100000
                with self.assertRaisesRegex(ValueError,"delivered rate",msg="window service"):
                    check()
