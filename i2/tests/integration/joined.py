"""Offline integration driver. No release entry and no live evidence."""
from dataclasses import replace
from collections import Counter, defaultdict
from pathlib import Path
import os
import subprocess
import sys
from i1.common import digest, encode, require
from i2 import integration as api, plan, schema as c
from i2.analysis.adapter import Projection
from i2.analysis.cost import Accounting, PATHS
from i2.capture.integrate import Capture, Native, seal
from i2.replay.evidence import ref
from i2.replay import Frame, Inputs
from i2.tests.integration.test_join import Events, CASES, ROLES, PHASE, pin_endpoints

# Frozen expectations before any producer runs. Neither start is authorized.
EXPECT = {"LargestObject": ([20], 1), "AbsoluteStart": ([20, 36], 0)}
def inputs(name,case="slot"):
    f = Events(CASES[name])
    rows = [[[0, 0] for t in range(16)] for j in range(15)]
    for i in range(15):
        row = rows[(PHASE+i)%15]
        tiles = range(4) if i in (0, 1, 2, 3) else (6,7,8,10) if i in (10,11,12,13) else (i%3,)
        for t in tiles:
            row[t] = [2, t+1]
        if i == 3:
            row[0][0] = 2*(8192-33-32)
            row[1][0] = 4
    frames = []
    for i in range(420):
        row = rows[(PHASE+i)%15]
        sizes = {2*t+k: size//2+32 for t,(size,_) in enumerate(row) if size for k in (1,2)}
        frames.append(Frame(sizes, {t:p for t,(_,p) in enumerate(row) if p}))
    truth = {v: [7 if (j+v)%2==0 else 14 for j in range(420)] for v in range(3)}
    if name == "Blind" and case=="private":
        truth[0] = [m ^ 9 for m in truth[0]]
    if name in EXPECT:
        truth[0] = [7]*420
        truth[0][142:146] = [1216,1408,448,448]
    data = Inputs(f.attempt,f.time,ROLES+("schedule",),tuple(frames),
                  {v:tuple(m) for v,m in truth.items()},name if name in EXPECT else None)
    return data,rows

def generate(directory,name,case):
    directory.mkdir()
    inp, rows = inputs(name,case)
    ctx = plan.Context(inp.attempt.slot,inp.attempt.run,0,directory/inp.attempt.run)
    (directory/"case").write_text(case)
    (directory/"branch").write_text(inp.branch or "")
    (directory/"slot").write_text(inp.attempt.slot.stable_id)
    for role in ROLES:
        series = list(inp.truth[int(role[1])]) if role.startswith("v") else None
        raw = plan.projection(ctx, role, rows, PHASE, series)
        doc, masks = plan.parse_role(raw, ctx, role, digest(raw))
        (directory/(role+".json")).write_bytes(encode(doc))
        if series:
            (directory/(role+".masks")).write_bytes(encode(list(masks.masks)))
    subprocess.run([os.environ["I2_ROLE_TEST"],"integrated::tests::joined::production_slot","--exact","--nocapture"],
        env=dict(os.environ, I2_JOINED=str(directory)), check=True,timeout=150)

def normalize(directory,name):
    inp, rows = inputs(name,(directory/"case").read_text())
    src = {}
    for role in ROLES:
        d = directory/role
        src[role] = Native.load(d,inp.attempt,role,digest((d/"seal").read_bytes()))
        print(role,len(src[role].rows),flush=True)
    cap = Observed(inp.attempt,inp.timeline,src)
    print("capture",cap.issues,flush=True)
    return cap,inp,api.schedule(inp.attempt,inp.timeline,rows,PHASE)



class Observed(Capture):
    def meter(self, role, n, **kwargs):
        print("meter",role,n,flush=True)
        log,inv,grid,result = super().meter(role,n,**kwargs)
        if result:
            print(result,len(grid["valid"]),len(grid["missing"]), flush=True)
            require(result["status"]=="settled", "unsettled")
            s=self.rows[role][-1].record
            require(self.native_ref[s.transport_disposal]==log.disposal.ref,"disposal")
            self.cert["transport_disposal"].add(s.transport_disposal)
        return log,inv,grid,result

def external(cap,inp,schedule):
    """Fixture-only W8 and virtual carrier. No authorization or live observations."""
    cert=cap.cert=defaultdict(set)
    meters={}
    stubs={}
    for (role,n),rows in cap.links.items():
        by=defaultdict(list)
        for seq,at,k,x in rows:
            by[k].append((seq,at,x))
        peer=by["connection"][0][2]["peer"]
        other="relay" if role!="relay" else ("shared" if not n else "v"+str(n-1))
        remote=cap.links[other,n][0][3]["peer"]
        def cuts(src,port):
            cut,=[(seq,at,x) for seq,at,k,x in cap.sources[src].rows if k=="socket_cut" and x["peer"]==port]
            return cut
        cut=cuts(role,peer)
        back=cuts(other,remote)
        require(cut[2]["sent"]==back[2]["read"]+back[2]["unread"] and cut[2]["packets"]==back[2]["received"],"socket balance")
        by["socket_cut"]=[cut]
        witnesses={}
        for name,kind in [("terminal_fence","connection_end"),("socket_fence","socket_cut"),
                          ("producer_close","producer_close"),("child_joins","io_stopped"),
                          ("releases","receiver_inventory")]:
            items=by[kind]
            if kind=="producer_close" and not items:
                items=by["io_stopped"]
            seq,at,x=items[-1]
            evidence=c.Sample("resource",at,n,True,digest(encode(items)),c.Ref(role,seq))
            addr=cap.put(role,seq,at,evidence,producer="W4")
            witnesses[name]=addr
            cert[name].add(addr)
        if n==1:
            # No proxy in this unit test. Mark the only substitute distinctly.
            seq,at,_=cut
            stub=c.Sample("resource",at,n,True,digest(encode(["OFFLINE_PROXY_STUB",cut,back])),c.Ref(role,seq))
            addr=cap.put(role,seq,at,stub,producer="W4")
            witnesses["proxy_drain"]=addr
            cert["proxy_drain"].add(addr)
        def balance(k,field,birth):
            return sum(1 if x[field]==birth else -1 for _,_,x in by[k])
        inv,=by["receiver_inventory"]
        balances=dict(live_tasks=len(by["io_start"])-len(by["io_join"]),
            live_bindings=inv[2]["aliases"],live_writers=len(by["open"])-len(by["fin"])-len(by["reset"]),
            live_permits=balance("sub_task","action","birth"),live_leases=balance("lease","add",True))
        meters[role,n]=dict(established=by["i2_monitor_start"][0][2]["established"],
            terminal=by["connection_end"][0][2]["terminal"],infrastructure=(3,) if role=="relay" else (0,2,4),
            witnesses=witnesses,balances=balances,proxied=n==1)
    profile=inp.attempt.slot.profile
    service=next(s for s in c.SERVICES if s.profile==profile)
    t0=inp.timeline.t0_us
    end=inp.timeline.drain_us
    link=c.Header.for_attempt(inp.attempt,"link.media")
    marks=[]
    for edge in service.edges:
        at=t0+edge.offset_us
        j=len(marks)+1
        marks.append(c.Event(link,j,at,"W6",c.Timer(profile,"media","down","edge","active",at,at,edge.rate_bps,0,j)))
    for direction in ("up","down"):
        for op in (("input","debit","send") if direction=="down" else ("input","send")):
            j=len(marks)+1
            at=t0+10000*int(op=="send")
            marks.append(c.Event(link,j,at,"W6",c.Datagram(profile,"media",direction,1,op,100,0,0,None,None,None,j)))
    for grade in api.grades(dict(faults=[],pending=[],through=end,offline_stub=True)):
        marks.append(c.Event(link,len(marks)+1,end,"W6",grade))
    stubs["link.media"]=seal(link,marks,end)
    header=c.Header.for_attempt(inp.attempt,"offline")
    entries=[]
    for name in ("pins","safety","tasks","clock","priority","socket","resource","capture",
                 "generation","terminal","isolation","control","transport","link"):
        src=marks[-1] if name=="link" else schedule.rows[0]
        stamp=digest(encode([name,inp.attempt.run,[digest(src.compact())]]))
        ev=c.Entry("observe",name,0,stamp,(ref(src),))
        entries.append(c.Event(header,len(entries)+1,end,"W8",ev))
        cert[name].add(ref(entries[-1]))
    stubs["offline"]=seal(header,entries,end)
    return meters,stubs

def replay_slot(d,name):
    cap,inp,schedule=normalize(d,name)
    meters,extra=external(cap,inp,schedule)
    inp=replace(inp,roles=inp.roles+tuple(extra),certified=cap.cert)
    pins=pin_endpoints(cap,schedule)
    hosts=[]
    for role,src in cap.sources.items():
        seq,at,_,_=src.rows[-1]
        hosts.append((c.Ref(role,seq),at,[("host","offline_stub_"+role,"count",1,True)],True))
    require(not cap.incomplete and not cap.losses and len(cap.lifecycle)==8,"native lifecycle")
    # Every physical path must have its writer inventory, poll joins and
    # settlement. Observed.meter fails before analysis on an open balance.
    accounts=Accounting(complete_paths=frozenset(PATHS))
    results=api.derive(cap,inp,schedule,Projection.capture(inp).sha256,PHASE,
        endpoints=pins,meters=meters,sections=dict(sockets={},host=hosts),certified_seconds=(),extra=extra,accounts=accounts)
    replay,table,rx=results
    print("checks",Counter(x.witness for x in replay.checks),flush=True)
    print("rx",[(k,r.errors) for k,r in rx.items()])
    print("decisions",len(replay.decisions.choices),len(replay.work.catalogue),len(replay.proofs))
    print("W7 gaps",Counter(x["evidence"] for x in table["cost"]["unknown"]))
    print("irreversible",[(k,r.irreversible) for k,r in rx.items() if r.irreversible])
    print("withdrawals",cap.withdrawals["v0",1])
    print("unknown",Counter((x.key.viewer,x.key.media) for x in replay.proofs if x.presence=="unknown"))
    from i2.tests.integration.witness import verify
    return verify(cap,inp,schedule,pins,results,name,(d/"case").read_text())

if __name__=="__main__":
    action,root,name,case=sys.argv[1:]
    d=Path(root)/(name+"-"+case)
    if action=="generate":
        generate(d,name,case)
    else:
        proof=replay_slot(d,name)
        with (d/"witness.json").open("xb") as stream:
            stream.write(encode(proof))
