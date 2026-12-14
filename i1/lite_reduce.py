"""Offline-only joins. Preserve original journals and partial results on failure."""
from collections import Counter
from dataclasses import asdict, is_dataclass
from pathlib import Path

from i1.checker import Issues
from i1.common import RUN, decode, digest, encode, require
from i1.evidence import Evidence
from i1.launch import load
from i1.lite import SLOTS, a6
from i1.native import Native
from i1 import lite_entry as entry
from i1.plan import Prepared, opportunities, read_master, read_table, truth
from i1.records import replay
from i1.reductions import fallback
from i1.schema import Context, parse_role, ports
from i1.score import reduce_viewer
from i1.timing import derive, startup


def restore(root, run):
    require(RUN.fullmatch(run), "run")
    d = root/run
    manifest = load(d/"manifest.json")
    build = (d/"build.json").read_bytes()
    require(digest(build)==manifest["pin"] and manifest["run"]==run, "build or run identity")
    kind, profile = SLOTS[manifest["slot"]]
    record = load(root/f'{manifest["slot"]}-try-{manifest["attempt"]}.json')
    fields = {k:manifest[k] for k in ("slot","run","label","attempt","pin")}
    require(record==dict(fields, **entry.retained(root,run))
            and manifest["t0"]==manifest["start"]+20_000_000, "attempt identity")
    ctx = Context(kind,profile,run,manifest["t0"],d)
    files = [r+".json" for r in ports(kind,profile)] + ["master.json","opportunities.json","truth.json"]
    docs = {name:(root/"archive"/run/name).read_bytes() for name in files}
    master = read_master(Prepared(ctx,docs),manifest["master"])
    require(master["series"]=="I1-LITE" and master["slot"]==manifest["slot"]
            and master["attempt"]==manifest["attempt"] and master["argv"]==manifest["argv"], "slot")
    phase, masks, _ = truth()
    ledger = opportunities(ctx,read_table(),phase)
    require(encode(ledger)==docs["opportunities.json"], "pre-run ledger")
    private = decode(docs["truth.json"])
    require(private["masks"]==[m[:len(ledger["pictures"])//3] for m in masks]
            if kind!="pressure" else private["masks"]==[masks[0][:120]], "private truth")
    for role in ports(kind,profile):
        parse_role(docs[role+".json"],ctx,role,master["hashes"][role+".json"])
    return ctx, master, ledger, private


def proxy_inventory(ctx):
    if ctx.profile!="step":
        return {}
    _, link, _ = a6()
    cfg = load(ctx.directory/"link-config.json")
    p = ports(ctx.kind,ctx.profile)
    rate, steps = (link.LOW,[]) if ctx.kind=="pressure" else (link.HIGH,link.STEPS)
    require(cfg==link.config(ctx.t0_us,p["relay"],p["proxy"],p["v0"],rate,steps),"proxy route")
    require(load(ctx.directory/"schedule.json")==steps,"proxy schedule")
    result, events = link.verify(ctx.directory,cfg)
    down = [e for e in events if e["down"]]
    result.update(queue=[(e["received_us"]-ctx.t0_us,e["queue_before"]+(0 if e["dropped"] else e["bytes"])) for e in down],
                  drops=[(e["received_us"]-ctx.t0_us,e["bytes"]) for e in down if e["dropped"]],
                  serviced=[(e["service_us"]-ctx.t0_us,e["bytes"]) for e in down if not e["dropped"]])
    return result


def check_leg(sent, received, counts=None):
    for j,unit in enumerate(("bytes","datagrams")):
        tx = sent["sent"][j]
        rx = received["read"][j]+received["unread"][j]
        if counts is None:
            require(tx==rx,"carrier residual")
        else:
            require(tx==counts["in_"+unit] and rx==counts["out_"+unit] and
                    tx==rx+counts["queue_dropped_"+unit], "proxy residual")


class LiteEvidence(Evidence):
    """A6 has two endpoint counters per leg and no I1 proxy seal."""
    def __init__(self,native,master,processes):
        super().__init__(native)
        self.master, self.processes = master, processes
        self.arms, self.counts, self.closed, self.quiet, self.inputs_seen = {}, {}, {}, {}, set()
        self.infra, self.deltas = [], []
        self.ready, self.armed = {}, {}

    def take(self,role,row):
        seq,at,kind,scope,x = row
        super().take(role,row)
        if kind=="bootstrap":
            require(role not in self.inputs_seen and x["count"]==1 and x["clock"]=="CLOCK_MONOTONIC"
                    and x["workers"]==2 and self.processes.get("starts",{}).get(role,0)<=x["start"]<=x["opened"]
                    <=x["read"]<=x["parsed"]<=at<self.n.ctx.t0_us and
                    x["hash"]==self.master["hashes"][role+".json"],"clock or role")
            self.inputs_seen.add(role)
        elif kind=="ready":
            expected = 4 if role=="relay" and self.n.ctx.kind!="pressure" else 1
            require(role in self.inputs_seen and self.arms[role]["at"]<=at<=self.n.ctx.t0_us-2000000
                    and x["sessions"]==expected and role not in self.ready, "setup evidence")
            self.ready[role] = at
        elif kind=="armed":
            require(self.ready[role]<=at<x["t0"]==self.n.ctx.t0_us and role not in self.armed, "arm evidence")
            self.armed[role] = at
        elif kind=="socket_arm":
            require(x["requested"]==4194304 and x["buffers"]==[8388608]*2 and x["port"]==self.n.port[role] and role not in self.arms,
                    "socket binding")
            self.arms[role] = dict(x,at=at)
        elif kind=="connection_end":
            require(x["closed"] and at>self.n.end,"connection not closed")
            self.closed[role,x["connection"]] = at
        elif kind=="quiescent":
            require(at>self.n.end and role not in self.quiet,"runtime stop")
            self.quiet[role] = at
        elif kind=="socket_counts":
            arm = self.arms[role]
            key = role,x["port"],x["phase"]
            require(key not in self.counts and x["inode"]==arm["inode"] and x["drops"]==arm["drops"]
                    and not (x["truncated"] or x["errors"] or x["overflow"] or any(x["failed"]+x["post"]))
                    and x["stopped"]==(x["phase"]=="final") and at>=self.n.end, "socket loss or identity")
            self.counts[key] = dict(x,at=at)

    def audit(self):
        n = self.n
        used = set()
        for tag in n.tags:
            role,c = tag
            peer = n.role(c) if role=="relay" else "relay"
            port = n.port["proxy" if c==1 and "proxy" in n.port else peer]
            used.add((role,port))
            self.socket.pop(tag,None)
            if role not in self.armed or tag not in self.closed or role not in self.quiet or role not in n.seals:
                n.gaps.append((tag,"role lifetime"))
                continue
            if not all((role,port,h) in self.counts for h in ("D","final")):
                n.gaps.append((tag,"socket cuts"))
                continue
            d, final = (self.counts[role,port,h] for h in ("D","final"))
            try:
                ordered=(d["at"]<=self.closed[tag]<=self.quiet[role]<=max(self.quiet.values())<=final["at"]
                         and final["at"]<=n.seals[role]["through"] and d["sequence"]<final["sequence"])
            except (KeyError,TypeError):
                n.gaps.append((tag,"socket fence inputs"))
                continue
            if not ordered:
                n.faults.append((role,tag,"socket stop order"))
                continue
            self.socket[tag] = final
            # WT control and CONNECT can live until endpoint destruction. Only
            # discharge those explicitly identified infrastructure streams here.
            for direction in (0,1):
                credit = n.credit[tag,direction]
                for index in sorted(credit.live):
                    stream = 4*index + direction*2 + int(role=="relay")
                    if n.branches.get((tag,stream))==("infra",direction,index):
                        credit.live.remove(index)
                        self.infra.append((tag,stream,self.quiet[role]))
        if {k[:2] for k in self.counts}-used:
            n.faults.append(("carrier",None,"unplanned socket peer"))
        super().audit()

    def carrier(self,tag,peer):
        role,c = tag
        try:
            final = self.socket[tag]
            shaped = c==1 and self.n.ctx.profile=="step"
            counts = self.proxy["down" if role=="relay" else "up"] if shaped else None
            check_leg(final,self.socket[peer],counts)
            stats = self.n.samples[tag]
            # Keep the protocol/socket boundary observable. Never fabricate an
            # unread datagram or an endpoint send to make totals agree.
            delta = [final["sent"][i]-stats[7+i] for i in range(2)]
            undelivered = [final["read"][i]-stats[9+i] for i in range(2)]
            self.deltas.append(dict(tag=tag, socket_minus_quinn_tx=delta, socket_minus_quinn_rx=undelivered))
            if any(delta+undelivered):
                self.n.gaps.append((tag,"socket versus Quinn final counters"))
        except (KeyError,TypeError):
            self.n.gaps.append((tag,"carrier evidence"))
        except ValueError as error:
            self.n.faults.append((tag,None,str(error)))


def reduce_run(root,run):
    ctx,master,ledger,private = restore(root,run)
    d = ctx.directory
    n = Native(ctx,ledger)
    roles = [r for r in ports(ctx.kind,ctx.profile) if r!="proxy"]

    def auxiliary(scope, read, fallback):
        try:
            return read()
        except (OSError,KeyError,IndexError,TypeError,AttributeError,RecursionError,UnicodeError) as exc:
            n.gaps.append((scope,"missing or malformed "+type(exc).__name__))
        except ValueError as exc:
            n.faults.append((scope,None,str(exc)))
        return fallback

    def processes():
        logs=load(d/"processes.json")
        require(set(logs["exits"])==set(ports(ctx.kind,ctx.profile)) and isinstance(logs["starts"],dict),
                "process inventory")
        if logs["error"] is not None or any(x!=0 for x in logs["exits"].values()):
            n.gaps.append(("launcher","abnormal exit"))
        return logs

    def release():
        supervisor=[]
        seal=replay(d/"launcher",run,"launcher",lambda r: supervisor.append(r) if r[2] in ("ready","go") else None)
        require(seal["status"]=="closed" and not any(seal["balances"].values()),"launcher seal")
        require([r[2] for r in supervisor]==["ready","go"] and supervisor[0][4]["roles"]==roles
                and supervisor[0][1]<=ctx.t0_us-2000000 and supervisor[0][1]<=supervisor[1][1]<ctx.t0_us
                and supervisor[1][4]["run"]==run and (d/"go").read_text()==run,"launcher readiness")
        return supervisor[0][1]

    logs=auxiliary("processes",processes,dict(starts={},exits={}))
    ready=auxiliary("launcher",release,None)
    e = n.evidence = LiteEvidence(n,master,logs)
    e.proxy = auxiliary("proxy",lambda:proxy_inventory(ctx),{})
    for role in roles:
        n.load(d/role,role)
        if ready is None or role not in e.armed or not e.ready[role]<=ready<=e.armed[role]:
            n.gaps.append((role,"setup barrier"))
    n.reconcile()
    issues = Issues()
    e.work(issues)
    rows = list(n.materialize())
    result = dict(run=run,slot=master["slot"],unit="us",opportunities=len(rows),faults=n.faults,
                  classification=auxiliary("classification",lambda:load(d/"classification.json"),None),
                  exits=logs["exits"],ready=e.ready,armed=e.armed,unreleased_leases=sorted(e.leases),
                  remaining_tasks=sorted(e.tasks),control_eof=sorted(e.eof.items()),
                  gaps=n.gaps,issues=issues.rows,terminal=n.terminal,diagnostics=n.diagnostics,
                  coverage=sorted(n.coverage),seals=n.seals,infra=e.infra,carrier=e.deltas,
                  cuts=[(k,v) for k,v in e.counts.items()],settlement=list(e.settlement.watermarks.items()),
                  observations=Counter(x["D"] for x in rows),generated=len(e.generated),
                  selected=sum(r.get("selected") is True for r in rows),
                  suppressed=sum(r.get("selected") is False for r in rows),
                  commits=sum(len(v) for v in n.history.values()),snapshots=len(n.snapshots),
                  replayed=len(n.selection),link=e.proxy)
    result.update(entry.retained(root,run))
    result["traffic"] = list(n.counts.items())
    if ctx.kind=="pressure":
        result["windows"],result["exercise"] = e.pressure(e.proxy)
        if not e.proxy or ready is None or not logs["exits"]:
            result["exercise"]=False
            for window in result["windows"].values():
                window.update(exercise=False,label="offered load, saturation or exposure unverified")
                for name in ("tick","report"):
                    window[name]["claim"]=False
    else:
        result["timing"] = derive(n,master,rows)
        journal = n.score_input(master,private)
        result["scores"] = [reduce_viewer(journal,v) for v in range(3)]
        result["score_faults"] = [[asdict(x) if is_dataclass(x) else x for x in fault]
                                  for fault in journal.faults]
        result["startup"] = [fallback(v,ledger["pictures"],rows,n.snapshots,
            {x["index"]:x for x in result["scores"][v]["O"]["pictures"]}, startup(n,v,e.proxy)) for v in range(3)]
        result["paths"] = {k:v for k,v in n.paths().items() if not k.endswith("_isolation")}
    from i1.lite_delay import delays
    result["delay"]=delays(n,master,rows,result)
    for field in ("faults","gaps","issues","diagnostics","infra","carrier","cuts","settlement","traffic"):
        result[field]=sorted(result[field],key=encode)
    return result, rows


def export(root,run,output):
    require(RUN.fullmatch(run),"run")
    if (root/"series.json").exists():
        from i1.launch import exclusive
        with exclusive(root/"series.lock"):
            return write_export(root,run,output)
    return write_export(root,run,output)


def write_export(root,run,output):
    entry.export_room(root/run,output,entry.EXPORT)
    result, rows = reduce_run(root,run)
    summary=encode(result)
    size=len(summary)+sum(len(encode(row)) for row in rows)
    require(size<=entry.EXPORT,"export budget")
    entry.export_room(root/run,output,size)
    output.mkdir(mode=0o700,parents=True)
    with (output/"ledger.jsonl").open("xb") as f:
        for row in rows:
            f.write(encode(row))
    with (output/"reduction.json").open("xb") as f:
        f.write(summary)
    print(run, "faults",len(result["faults"]),"gaps",len(result["gaps"]),"rows",len(rows))
    if "qualification" in result:
        print(result["qualification"])
    return int(bool(result["faults"] or result["gaps"] or result.get("score_faults")
                    or any(x[2] in ("fault","gap","required") for x in result["issues"])))
