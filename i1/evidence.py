"""Independent reconciliation of endpoint-local evidence across the paired connection."""
from collections import Counter, defaultdict

from i1.common import integer, require
from i1.reductions import pressure_seconds

CONTROL = {3:"Subscribe",4:"SubscribeOk",5:"RequestError",6:"PublishNamespace",7:"RequestOk",
           9:"PublishNamespaceDone",10:"Unsubscribe",11:"PublishDone",12:"PublishNamespaceCancel",
           26:"RequestsBlocked",29:"Publish",30:"PublishOk"}
IO = {"control_in","control_out","uni","meter","datagrams","timeouts"}


def varint(data):
    n = 1 << (data[0] >> 6)
    require(len(data)>=n, "short control")
    return int.from_bytes(data[:n],"big") & ((1<<(8*n-2))-1), data[n:]


def string(data):
    length,data=varint(data)
    require(len(data)>=length,"short control string")
    return data[:length],data[length:]


def route(kind,alias,tail,run,c):
    if kind in (3,6,29):
        length,tail=varint(tail)
        require(length==3,"control namespace")
        for expected in (b"i1",run.encode(),b"reports" if kind==29 else b"media"):
            value,tail=string(tail)
            require(value==expected,"control namespace")
        if kind==6:
            require(alias==0 and not c,"namespace id")
        else:
            value,tail=string(tail)
            if kind==29:
                other,tail=varint(tail)
                require(c and alias==other==66 and value==f"view.v{c-1}".encode(),"publication route")
            else:
                tier=alias//2
                name="tick" if tier==0 else f"pc.t{(tier-1)//2}."+("base" if tier%2 else "enh")
                require(alias%2==int(c==0) and tier<=32 and value==name.encode(),"subscription route")
    if kind==4:
        other,tail=varint(tail)
        require(other==alias and alias<66,"subscribe alias")
    if kind in (29,30):
        require(alias==66 and c and tail==bytes([1,16,1]),"reverse forward")
    elif kind in (3,4):
        require(tail in (bytes([0]),bytes([1,16,1])),"subscription parameters")


def message(x,run,c):
    raw = bytes.fromhex(x["hex"])
    kind, body = varint(raw)
    require(kind in CONTROL and CONTROL[kind]==x["name"] and len(body)>=2 and
            int.from_bytes(body[:2],"big")==len(body)-2, "control encoding")
    alias, tail = varint(body[2:])
    route(kind,alias,tail,run,c)
    if kind==11:
        status, tail = varint(tail)
        n, tail = varint(tail)
        require(x["done"]==[alias,n,status],"Done wire count")
    return kind, alias, raw


def width(n):
    return next(k for k in (1,2,4,8) if n < 1<<(8*k-2))


def framing(key,n):
    _,alias,group,ordinal = key
    return 2+width(n)+(0 if ordinal else 3+width(alias)+width(group))


class Evidence:
    def __init__(self, native):
        from i1.settlement import Settlement
        self.n = native
        self.settlement=Settlement(native)
        self.waiting={}
        self.disconnected={}
        self.cancel_seq={}
        self.poll_seq=defaultdict(list)
        self.bad_rx=set()
        self.input_refs={}
        self.io_cut={}
        self.control_priority=set()
        self.ended={}
        self.suffix={}
        self.owner_joins=Counter()
        self.observer_joins=set()
        self.owners=set()
        self.tasks, self.leases = set(),set()
        self.control = defaultdict(list)
        self.limits,self.setup,self.alloc = set(),defaultdict(list),defaultdict(list)
        self.open_polls,self.bound,self.closed,self.fences,self.done = set(),{}, {},{},{}
        self.observed,self.end,self.stops,self.priorities = {},{},set(),set()
        self.stages,self.next_obj = {},Counter()
        self.io,self.stopped = defaultdict(set),set()
        self.terms,self.prefix = set(),set()
        self.stats,self.writes = defaultdict(list),defaultdict(list)
        self.queued,self.poll_count,self.wait_cancel = Counter(),Counter(),{}
        self.gate_polls,self.physical = defaultdict(list),defaultdict(list)
        self.charges,self.cancel,self.inputs = {},{},{}
        self.disconnect,self.isolation = {},set()
        self.declared,self.declared_B = set(),Counter()
        self.socket,self.generated,self.unable = {},set(),set()
        self.block_counts=defaultdict(Counter)
        self.denials=defaultdict(list)
        self.batches={}
        self.bad_writes=defaultdict(set)
        self.bad_jobs=set()
        self.last_write={}
        self.balances=set()
        self.proxy={}
        self.correlated=set()
        self.intervals=defaultdict(lambda:[[0,0,0] for _ in range(3)])
        self.publications=defaultdict(list)
        self.terminal_errors=set()
        self.terminal_at={}
        self.stop_at={}
        self.io_ends=defaultdict(set)
        self.failed_inputs=set()
        self.report_ends=set()
        self.reports=Counter()
        self.orphaned=set()
        self.gate_sequence=[]
        self.totals=defaultdict(list)
        self.input_bytes=Counter()
        self.task_depth=Counter()
        self.holds={}
        self.visible={}
        self.outstanding={}
        self.traffic_samples=defaultdict(set)
        self.bad_bins=set()
        self.bad_batch=set()
        self.fin={}
        self.eof={}
        self.writer_end={}
        self.drain_resets={}
        self.peer_drains={}
        self.drain_stops=set()
        self.short_drains=set()

    def reject_bin(self,role,row):
        _,at,kind,_,x=row
        if not isinstance(x,dict) or type(x.get("connection")) is not int:
            return
        tag=role,x["connection"]
        if kind in ("stats","writer_interval","pending_range") and type(x.get("actual")) is int:
            self.bad_bins.add((tag,x["actual"]))
            if kind=="stats":
                self.settlement.quarantine(tag,x["actual"])
        if kind in ("poll","poll_totals") and x.get("alias") in (0,1,66):
            key=(tag[1],x["alias"],x.get("group"),x.get("object"))
            if all(type(i) is int for i in key):
                self.bad_jobs.add(key)
                self.invalidate_polls(tag,self.totals.get(key,()),at)
        if kind in ("quinn_branch","pending_range"):
            self.bad_batch.add(tag)

    def invalidate_polls(self,tag,polls,at):
        first=min((p["start"] for p in polls if type(p.get("start")) is int),default=at)
        for second in range(4):
            a=self.n.ctx.t0_us+second*1000000
            if first<a+1000000 and at>=a:
                self.bad_writes[tag].add(second)

    def take(self, role, row):
        seq, at, kind, scope, x = row
        n = self.n
        if kind=="owner_join":
            require(x["active"]==x["leases"]==0 and not x["panic"],"owner join")
            self.owner_joins[role]+=1
            require(not x["timeout"] and not x.get("cancelled"),"owner timeout")
            if x["failed"]:
                n.terminal.append((role,at,"owner failure"))
        error=x.get("error") if kind in ("io_end","child_terminal","rx_terminal") else None
        if kind=="task_end":
            error=x.get("result")
            if error=="aborted":
                n.gaps.append((role,"aborted child"))
        if error and error not in ("completed","aborted"):
            if x.get("class")=="integrity" or any(t in str(error) for t in
                    ("role violation","invalid content","protocol violation","wrong size","bad content","expired")):
                n.faults.append((role,seq,"integrity error"))
            elif x.get("class")=="transport" or str(error).startswith(("webtransport error","serve error","reset")):
                n.terminal.append((role,at,error))
            else:
                n.gaps.append((role,"unclassified child error"))
        if kind=="interlock_failure":
            n.gaps.append((role,"interlock failure"))
        if kind in ("task_start","task_end","lease"):
            self.owners.add(role)
            work = self.leases if kind=="lease" else self.tasks
            k = role,x["id"]
            add = x["add"] if kind=="lease" else kind=="task_start"
            require(add is (k not in work), "ownership")
            (work.add if add else work.remove)(k)
            if kind!="lease":
                self.task_depth[role]+=1 if add else -1
                require(self.task_depth[role]==x["after"]<=256,"task high water")

            return
        if kind=="disconnect":
            require(x["viewer"] not in self.disconnect,"duplicate disconnect")
            self.disconnect[x["viewer"]]=at
            self.disconnected[x["viewer"]]=x["seq"]
            self.gate_sequence.append((x["viewer"],x["seq"],at,kind))
            n.terminal.append((role,at,kind))
        if kind=="balance":
            self.balances.add(x["viewer"])
        if kind=="charge":
            data=x["data"]
            k=x["viewer"],tuple(data["key"]),data["add"]
            require(k not in self.charges and data["at"]==at,"charge identity")
            self.charges[k]=data
        if kind=="gate_failed":
            self.failed_inputs.add((x["viewer"],tuple(x["key"])))
            self.gate_sequence.append((x["viewer"],x["seq"],at,kind))
        if kind=="gate_input":
            key=x["viewer"],tuple(x["key"])
            require(key not in self.inputs,"duplicate gate input")
            self.inputs[key]=(at,integer(x["seq"],1))
            self.input_refs[key]=seq
        if kind=="snapshot":
            data=x["data"]
            if "freeze" in data:
                require(data["freeze"]==at,"freeze stamp")
        if "connection" not in x:
            return
        c=x["connection"]
        tag=role,c
        raw=tag,x.get("stream")
        if kind in ("report","receipt","attestation","header","payload") and raw not in n.readers:
            self.bad_rx.add(tag)
        meter_ok=self.settlement.take(tag,seq,at,kind,x)
        if kind=="report":
            self.reports[tag]+=1
        elif kind=="revoke" and x["cause"] in ("accept failed","reader error","remote cancellation"):
            self.terminal_at[tag]=at
            n.terminal.append((role,at,x["cause"]))
        elif kind=="report_suffix":
            require(tag not in self.report_ends and x["received"]==self.reports[tag]
                    and x["expected"]==sum(k[:2]==(c,66) for k in n.objects),"suffix inventory")
            self.report_ends.add(tag)
            self.suffix[tag]=x.get("done")
            if x.get("done"):
                require(x["done"][1]!=5,"expired")
                require(x["done"][1]!=18,"invalid content")
                require(x["done"][1] in (2,3,4),"unexpected Done")
            if x.get("drain_stream") is not None:
                sid=integer(x["drain_stream"])
                require(at>n.end and n.readers[tag,sid]==(c,66,0),"drain suffix identity")
                self.short_drains.add((tag,sid))
            elif x["received"]<x["expected"] or not x.get("done") or x["done"][1]!=2:
                require(x.get("done") and x["done"][1]!=2,"short report stream")
                if tag not in self.terminal_at:
                    n.gaps.append((tag,"unproved cancellation"))
                n.terminal.append((role,at,"report suffix"))
        elif kind=="control_offer":
            self.publications[tag].append(x["length"])
        elif kind=="input_span":
            self.input_bytes[raw]+=integer(x["read"] or 0)
            if raw[1] is None and x["read"] is None and "read_at" in x:
                require(tag not in self.fin,"duplicate control FIN")
                self.fin[tag]=(x["cursor"],x["read_at"],x["buffered"],x["error"])
        elif kind=="control_eof":
            require(tag not in self.eof and n.end<x["read_at"]<=at and x["buffered"]==0 and
                    self.fin.get(tag)==(x["cursor"],x["read_at"],0,False),"control EOF stamp")
            self.eof[tag]=(x["cursor"],x["read_at"])
        elif kind=="payload" and x["remaining"]>0 and x["bytes"]>0 and not c:
            key=n.readers[raw]
            self.holds.setdefault(key,at)
        elif kind=="visible" and not c:
            self.visible[n.readers[raw]]=at
        elif kind=="child_terminal":
            if x["error"]:
                n.terminal.append((role,at,kind))
        elif kind=="control_priority":
            require(tag not in self.control_priority and x["installed"]==2147483647,"control installation")
            self.control_priority.add(tag)
        elif kind=="setup":
            require(x["limit"]==100 and x["priority"]==2147483647,"setup limit or control priority")
            self.setup[tag].append((x["stage"],x["side"]))
        elif kind=="limits":
            require(tag not in self.limits and x["local"]==100 and x.get("peer_limit")==100,"request limit")
            self.limits.add(tag)
        elif kind=="allocate":
            require(x["id"]==2*len(self.alloc[tag])+int(role=="relay") and x["id"]<100,"request order")
            self.alloc[tag].append(x["id"])
        elif kind=="control":
            stage=x["stage"]
            require(x["encodable"] is True and stage in ("enqueue","dequeue","encoded","decoded"),"control failure")
            msg=message(x,n.ctx.run,c)
            if stage=="enqueue" and msg[0] in (3,6,29):
                require(msg[1] in self.alloc[tag],"enqueue before allocation")
            if stage in ("dequeue","encoded"):
                prior=self.control[tag,"enqueue" if stage=="dequeue" else "dequeue"]
                pos=len(self.control[tag,stage])
                require(pos<len(prior) and prior[pos]==msg,"control order")
            self.control[tag,stage].append(msg)
            if msg[0]==11 and stage in ("enqueue","decoded"):
                k=tag,msg[1]
                status=x["done"][2]
                self.ended[k]=x["done"][1:]
                require(status!=5,"expired")
                require(status!=18,"invalid content")
                require(status in (2,3,4),"unexpected Done")
                if status!=2:
                    n.terminal.append((role,at,"non-normal Done"))
                require(k not in self.done,"duplicate Done")
                self.done[k]=x["done"][1]
                if stage=="enqueue":
                    require(self.fences.get(k)==self.done[k],"Done count")
        elif kind=="io_start":
            require(x["work"] not in self.io[tag],"io duplicate")
            self.io[tag].add(x["work"])
        elif kind=="io_end":
            require(x["work"] not in self.io_ends[tag],"duplicate IO end")
            self.io_ends[tag].add(x["work"])
            if x["work"]=="uni":self.io_cut[tag]=at
            if x["work"]=="control_out":self.writer_end[tag]=at
        elif kind=="observer_join":
            require(x["active"]==0 and x["failed"] is False,"observer join")
            self.observer_joins.add(tag)
        elif kind=="io_stopped":
            if tag not in self.observer_joins:
                n.gaps.append((tag,"missing observer join"))
            require(not any(t==tag for t,_ in n.live_tasks),"io settlement")
            self.stopped.add(tag)
            self.stop_at[tag]=at
        elif kind=="receiver_inventory":
            require(tag not in self.observed and x["clock"]=="CLOCK_MONOTONIC" and
                    x["since"]<=n.ctx.t0_us and x["through"]<=at and
                    x["readers"]==x["validations"]==x["aliases"]==0,"receiver inventory")
            self.observed[tag]=x
        elif kind=="declared":
            i,t=x["key"]
            key=(c,2*t+int(c==0),i,0)
            require(key not in self.declared and n.objects[key]["app_B"]==x["bytes"],"partial reservation")
            self.declared.add(key)
            self.declared_B[tag]+=x["bytes"]
            require(self.declared_B[tag]==x["total"]<=96*1024*1024,"partial capacity")
        elif kind=="fence":
            k=tag,x["alias"]
            require(k not in self.fences and x["count"]==sum(t==tag and b[1]==k[1] for (t,_),b in n.writers.items()),"opener fence")
            self.fences[k]=x["count"]
        elif kind in ("producer_close","drained","join","retire"):
            k=tag,x["id"]
            stages=self.stages.setdefault(k,[])
            if kind=="producer_close":
                require(not stages and (at>n.end if x["fence"] else
                    self.done.get(k)==sum(t==tag and b[1]==k[1] for (t,_),b in n.readers.items())),"premature closure")
                self.closed[k]=at
            if kind=="retire" and stages!=["producer_close","drained","join"]:
                n.gaps.append((tag,"retirement proof"))
            stages.append(kind)
        elif kind=="prefix_read":
            require(raw in n.raw and raw not in self.prefix,"WT prefix")
            self.prefix.add(raw)
        elif kind=="rx_terminal":
            require(raw in n.raw and raw not in self.terms,"reader terminal")
            self.terms.add(raw)
            if x.get("drain_stop"):
                require(at>n.end and x["cursor"]==self.input_bytes[raw],"drain cursor")
                self.drain_stops.add(raw)
                self.terminal_errors.add(raw)
                n.terminal.append((role,at,"drain stop"))
            if x.get("peer_reset"):
                require(raw in self.drain_stops and not x.get("error"),"unproved drain reset")
                self.peer_drains[raw]=(at,x["cursor"])
            if x.get("error"):
                self.terminal_errors.add(raw)
                n.terminal.append((role,at,"stream failure"))
        elif kind=="rx_aborted":
            n.gaps.append((tag,"interrupted reader"))
        elif kind in ("lookup","open"):
            key=c,x["alias"],x["group"]
            require((tag,key) not in self.bound,"duplicate logical stream")
            self.bound[tag,key]=raw[1]
            require((tag,key[1]) not in self.fences and not self.stages.get((tag,key[1])),"after retirement or fence")
        elif kind=="priority":
            alias=n.writers[raw][1]
            require(raw not in self.priorities and x["wire"]==int(1<alias<66),"class priority")
            require(raw not in self.end and raw not in self.last_write,"priority order")
            self.priorities.add(raw)
        elif kind=="poll":
            stage=x["stage"]
            key=c,x["alias"],x["group"],x["object"]
            require(key in n.objects,"unexpected poll")
            wait=self.waiting.pop(key,None)
            require(x.get("wait")==wait and (wait is None or wait<=x["start"]),"poll wait")
            if x["result"]=="pending":
                self.waiting[key]=x["end"] if wait is None else wait
            size=n.objects[key]["app_B"]
            if stage=="Open":
                self.open_polls.add((tag,x["poll"]))
            else:
                require(x["start"]>=self.last_write.get(raw,0),"overlapping poll")
                self.last_write[raw]=x["end"]
                remaining={"Prefix":3,"Framing":framing(key,size),"Application":size}[stage]
                self.totals[key].append(x)
                idx=0 if 1<key[1]<66 else 2 if key[1]==66 else 1
                traffic=self.intervals[tag][idx]
                traffic[0]+=int(x["accepted"]>0)
                traffic[1]+=int(x["result"]=="pending")
                traffic[2]+=x["accepted"]
                offset=self.poll_count[key,stage]
                require(0<x["offered"]<=remaining-offset and
                        (stage=="Application" or x["offered"]==remaining-offset),"framing or suffix")
                self.poll_count[key,stage]+=x["accepted"]
                if stage=="Application":
                    self.outstanding[key]-=x["accepted"]
                if stage=="Application" and key[1] in (0,66):
                    self.writes[tag,key[1]].append((key[3],x["start"]-n.ctx.t0_us,x["end"]-n.ctx.t0_us,
                        offset,x["offered"],x["accepted"],x["result"]=="pending",x.get("live") is True))
                if key[1] not in (0,1,66):
                    self.queued[tag]-=x["accepted"] if stage=="Application" else 0
            if c and 0<key[1]<66:
                self.physical[key].append((stage,x["start"],x["end"],x["cursor"],x["accepted"]))
        elif kind=="poll_totals":
            key=c,x["alias"],x["group"],x["object"]
            polls=self.totals.get(key,[])
            data=x["data"]
            require(polls and data["calls"]==len(polls) and data["bytes"]==sum(p["accepted"] for p in polls)
                    and data["positive"]==sum(p["accepted"]>0 for p in polls)
                    and data["pending"]==sum(p["result"]=="pending" for p in polls)
                    and data["errors"]==sum(p["result"]=="error" for p in polls)
                    and data["crossings"]==sum(p["start"]<=n.end<p["end"] for p in polls),"poll totals")
            wait=None
            duration=0
            for p in polls:
                if p["result"]=="pending":
                    wait=p["end"] if wait is None else wait
                elif wait is not None:
                    duration+=p["end"]-wait
                    wait=None
            require(duration<=integer(data["wait_us"])<=duration+(at-wait if wait is not None else 0),"wait duration")
            for field,p in (("first",polls[0]),("last",polls[-1])):
                require(data[field]==[p["poll"],p["start"],p["end"]],"poll stamps")
            del self.totals[key]
        elif kind=="writer_interval":
            require(x["classes"]==self.intervals.pop(tag,[[0,0,0] for _ in range(3)]),"writer interval")
            self.traffic_samples[tag].add(x["actual"])
        elif kind=="offer":
            key=(c,*x["job"])
            self.outstanding[key]=x["n"]
            if x["class"]=="visual":
                self.queued[tag]+=x["n"]
        elif kind in ("open_cancel","abandon"):
            key=(c,*x["job"])
            self.wait_cancel[tag,key]=at
            if key[1] not in (0,1,66):
                self.queued[tag]-=self.outstanding.pop(key,0)
        elif kind=="writer_cancel":
            self.cancel[c-1,tuple(x["key"])]=x["cancel"]
            self.cancel_seq[c-1,tuple(x["key"])]=x.get("seq")
            if "seq" in x:self.gate_sequence.append((c-1,x["seq"],x["cancel"],kind))
        elif kind=="gate_poll":
            p=x["data"]
            key=(c,2*p["key"][1],p["key"][0],0)
            require(p["crossing"] is (p["start"]<=n.end<p["end"]),"gate crossing")
            self.gate_sequence.append((c-1,p["seq"],p["start"],"gate_poll"))
            self.poll_seq[key].append(p["seq"])
            self.gate_polls[key].append((p["kind"],p["start"],p["end"],p["cursor"],p["accepted"]))
        elif kind=="handoff":
            require(x.get("priority")==255-int(1<n.writers[raw][1]<66),"handoff priority")
        elif kind in ("fin","reset"):
            require(raw not in self.end,"double finish")
            self.end[raw]=(at,kind)
            if kind=="fin":
                require(x["ok"] is True,"failed FIN")
            elif raw in n.writers:
                if x.get("code")==0x10d:
                    require(n.end<x["issued"]<=at and x["reset"] is True,"invalid drain reset")
                    self.drain_resets[raw]=(x["issued"],x["cursor"])
                key=(*n.writers[raw],x["object"])
                if key[1] not in (0,1,66):
                    self.queued[tag]-=self.outstanding.pop(key,0)
        elif kind=="stopped":
            require(raw in self.end and raw not in self.stops,"STOP")
            self.stops.add(raw)
            status=x["status"]
            require(status in ("ack","pending_D","unobserved_D") or
                    status.startswith("stop:") and status[5:].isdecimal() and int(status[5:])<2**62 or
                    status.startswith("error:") and len(status)>6,"STOP status")
            if x["status"]!="ack":
                n.terminal.append((role,at,x["status"]))
        elif kind=="header":
            require(x["object"]==self.next_obj[raw] and raw not in n.retired,"wire order")
            self.next_obj[raw]+=1
            require(x.get("priority")==int(1<x["alias"]<66),"header priority")
        elif kind=="quinn_branch":
            t,poll,op,_,_,_,mask,_=x["event"]
            if op==5:
                causes=[name for i,name in enumerate(("conn","stream","local","cc","pacing")) if mask>>i&1]
                self.denials[tag].append((integer(t)-n.ctx.t0_us,causes))
                for i in range(5):
                    self.block_counts[tag][i]+=(mask>>i)&1
                self.block_counts[tag][5]+=int(mask.bit_count()>1)
                self.block_counts[tag][6]+=1
        elif kind=="stats":
            counters=self.block_counts.pop(tag,Counter())
            complete=tag not in self.bad_batch
            self.bad_batch.discard(tag)
            # This closes the preceding interval. A branch can belong to a
            # different second from this summary or its writer_interval.
            batch=tag,x["actual"]
            events=self.denials.pop(tag,[])
            self.batches[batch]=(False,events)
            require(x["delta"][:7]==[counters[i] for i in range(7)],"block counters")
            valid=complete and meter_ok and not x["lost"] and not x["missed"] and not x["duplicate"] and x.get("cwnd",0)>0
            require(all(t+n.ctx.t0_us<=x["actual"] for t,_ in events),"future denial")
            if x.get("inventory") is False:
                require((x["scheduled"]-n.ctx.t0_us)%10000==0 and x["scheduled"]<=x["actual"]<=at,
                        "sample alignment")
                pending=x["pending"][0]
                require(sum(pending[:3])==pending[3] and all(integer(v)>=0 for v in pending),"pending decomposition")
                require(self.queued[tag]==pending[0],"writer queue snapshot")
                self.stats[tag].append((x["scheduled"]-n.ctx.t0_us,x["actual"]-n.ctx.t0_us,pending[3],
                    valid))
            self.batches[batch]=(valid,events)
        elif kind=="generator":
            key=(c,*x["job"])
            require(key in n.objects and n.sender(key)==role and key not in self.generated and
                    at>=n.objects[key]["schedule_us"],"generation")
            self.generated.add(key)
            if x.get("skipped"):
                require(x.get("terminal") in ("disconnect","reset","drain_stop"),"skipped work")
                self.unable.add(key)
        elif kind=="socket_fence":
            require(tag not in self.socket and x["inode"]==x["final_inode"] and
                    x["drops"]==x["final_drops"] and not x["truncated"] and not x["errors"],"socket loss")
            require(x["armed"]<=x["cutoff"]<=at and x["drained"] is True,"socket interval")
            require(x["overflow"] is False and x["d_at"]>=n.end and x["d_at"]<=at,"socket snapshots")
            self.socket[tag]=x

    def audit(self):
        n=self.n
        for tag,sid in sorted(self.short_drains-self.drain_stops):
            n.gaps.append(((tag,sid),"missing drain terminal"))
            self.bad_rx.add(tag)
        for (tag,sid),(at,cursor) in self.peer_drains.items():
            peer=(n.role(tag[1]) if tag[0]=="relay" else "relay",tag[1])
            proof=self.drain_resets.get((peer,sid))
            if not proof or proof[0]>at or proof[1]<cursor or peer[0] not in n.seals:
                n.gaps.append(((tag,sid),"unpaired drain reset"))
                self.bad_rx.add(tag)
        for role in sorted(self.owners):
            if not self.owner_joins[role]:
                n.gaps.append((role,"missing owner join"))
        for role in sorted({role for role,_ in self.tasks|self.leases}):
            n.faults.append((role,None,"ownership leak"))
        for raw in n.raw:
            if raw not in self.terms or raw not in n.retired:
                n.gaps.append((raw,"receiver terminal"))
            if raw not in n.readers and raw not in self.terminal_errors:
                self.orphaned.add(raw)
                n.gaps.append((raw,"pre-header evidence"))
        for poll in self.open_polls-self.correlated:
            if n.polls.get(poll,(None,)*4)[3] in ("positive","pending"):
                n.gaps.append((poll,"uncorrelated open"))
        sizes=Counter()
        for k,m in n.marks.items():
            if k in n.objects and "read" in m:
                size=n.objects[k]["app_B"]
                sizes[k[:3]]+=size+framing(k,size)
        for raw,key in n.readers.items():
            (role,c),sid=raw
            other=(n.sender(key),c)
            sender=self.bound.get((other,key))
            if sender is None:
                n.gaps.append((key,"missing sender"))
            elif sender!=sid:
                n.faults.append((role,key,"raw id mismatch"))
            if raw not in self.prefix or raw not in self.terms:
                n.gaps.append((key,"raw boundaries"))
            acquired=n.cursors[raw[0],"rx",sid]
            complete=sizes[key]
            if complete and acquired<complete+3:
                if raw in self.input_bytes:
                    n.faults.append((role,key,"unbacked payload"))
                else:
                    n.gaps.append((key,"input spans"))
            if acquired>n.cursors[other,sid] and sender is not None:
                n.faults.append((role,key,"more read than accepted"))
        for stream in n.opened:
            if stream not in self.priorities or (self.end.get(stream,(None,None))[1]=="fin" and stream not in self.stops):
                n.gaps.append((stream,"priority or STOP"))
        for stream,key in n.branches.items():
            if key[0]!="infra" and n.writers.get(stream)!=key[:3]:
                n.faults.append((stream[0],key,"orphan branch"))
        for key,m in n.marks.items():
            if key[1]==66 and "offered" in m:
                if "sample_ref" not in m:
                    n.gaps.append((key,"sender report timing"))
                elif m["generation"]>m["offered"]:
                    n.faults.append((n.sender(key),key,"report generation after offer"))
            if "read" in m and "last_positive" in m:
                start,end=m["last_positive"]
                if m["read"]<start:
                    n.faults.append((n.sender(key),key,"read before write"))
                elif m["read"]<end:
                    n.gaps.append((key,"overlapping poll/read"))
            if "read" in m and m.get("accepted",0)<n.objects[key]["app_B"]:
                if "offered" in m:
                    n.faults.append((n.sender(key),key,"short accepted prefix"))
                else:
                    n.gaps.append((key,"receipt without offer"))
            if key[0] and key[1]!=66 and "validated" in m and n.ctx.kind!="pressure":
                up=n.marks.get((0,key[1]+1,*key[2:]),{})
                if "gen" not in up:
                    n.gaps.append((key,"missing upstream"))
                elif m.get("gen")!=up["gen"] or up["validated"]>m["read"]:
                    n.faults.append(("relay",key,"clone provenance"))
        for (tag,key),at in self.wait_cancel.items():
            credit=n.credit[tag,1]
            if key in credit.waits:
                if credit.waits[key]>at:
                    n.faults.append((tag,key,"credit cancel order"))
                credit.intervals.append((key,credit.waits.pop(key),at))
        for tag in n.tags:
            role,c=tag
            peer=("relay" if role!="relay" else n.role(c),c)
            try:
                self.settlement.finish(tag)
            except ValueError as exc:
                n.faults.append((tag,None,str(exc)))
            except (TypeError,KeyError,IndexError,OverflowError):
                n.gaps.append((tag,"incomplete settlement"))
            if tag not in self.control_priority:
                n.gaps.append((tag,"control priority"))
            if tag in self.suffix and self.suffix[tag]!=self.ended.get((tag,66)) and not (
                    self.suffix[tag] is None and any(t==tag for t,_ in self.short_drains)):
                n.faults.append((role,tag,"suffix status"))
            decoded=self.control[tag,"decoded"]
            if tag in self.eof:
                cursor,stamp=self.eof[tag]
                if peer not in n.tags or not self.publications.get(peer):
                    n.gaps.append((tag,"EOF peer controls"))
                elif (cursor!=n.cursors[peer,"control"] or n.cursors[peer,"suffix"] or
                      cursor!=7+sum(len(m[2]) for m in decoded) or cursor!=n.cursors[tag,"rx",None]):
                    n.faults.append((role,tag,"control EOF cursor"))
                if (peer not in self.stopped or peer not in self.writer_end or
                    peer[0] not in n.seals or "control_in" not in self.io_ends[tag]):
                    n.gaps.append((tag,"EOF peer teardown"))
                if peer in self.writer_end and self.writer_end[peer]<=n.end:
                    n.faults.append((role,tag,"early peer teardown"))
            elif tag in self.fin and not self.fin[tag][3]:
                n.gaps.append((tag,"unreconciled control FIN"))
            if decoded and self.input_bytes[tag,None]<sum(len(m[2]) for m in decoded):
                n.gaps.append((tag,"control receive spans"))
            stages=[self.control[tag,k] for k in ("enqueue","dequeue","encoded")]+[self.control[peer,"decoded"]]
            if tag in self.publications and (self.publications[tag]!=[7]+[len(msg[2]) for msg in stages[1]]
                    or n.cursors[tag,"suffix"]):
                n.faults.append((role,tag,"control bytes"))
            if stages[2] and not self.publications[tag]:
                n.gaps.append((tag,"control writes"))
            if any(a!=b for stage in stages[1:] for a,b in zip(stages[0],stage)):
                n.faults.append((role,tag,"contradictory controls"))
            if not all(s==stages[0] for s in stages):
                n.gaps.append((tag,"control stages"))
            ids=([0] if not c else list(range(0,68,2))) if role!="relay" else ([] if c else list(range(1,66,2)))
            initiated=[i for kind,i,_ in stages[0] if kind in (3,6,29)]
            if initiated!=self.alloc[tag]:
                n.faults.append((tag,None,"allocated versus queued"))
            setup=([("encode_start","client"),("encoded","client"),("decoded","server")] if role!="relay"
                   else [("decoded","client"),("encode_start","server"),("encoded","server")])
            if len(self.setup[tag])==3 and self.setup[tag]!=setup:
                n.faults.append((role,tag,"setup order"))
            if self.alloc[tag]!=ids or tag not in self.limits or len(self.setup[tag])!=3:
                n.gaps.append((tag,"setup or request budget"))
            expected={(7 if not c and not i else 30 if i==66 else 4,i) for i in ids}
            actual=[(kind,i) for kind,i,_ in self.control[tag,"decoded"] if kind in (4,7,30)]
            if Counter(actual)-Counter(expected):
                n.faults.append((role,tag,"unexpected confirmation"))
            if Counter(actual)!=Counter(expected):
                n.gaps.append((tag,"OK inventory"))
            if self.io[tag]!=IO or tag not in self.stopped:
                n.gaps.append((tag,"io coverage"))
            if any(actual+n.ctx.t0_us not in self.traffic_samples[tag] for _,actual,_,_ in self.stats[tag]):
                n.diagnostics.append((tag,None,"missing writer interval"))
                if n.ctx.kind=="pressure":
                    n.gaps.append((tag,"missing writer interval"))
            if tag not in self.socket:
                n.gaps.append((tag,"socket inventory"))
            for (t,alias),inc in n.bindings.items():
                if t!=tag:
                    continue
                if role==n.sender((c,alias)) and (tag,alias) not in self.fences:
                    n.gaps.append((tag,"missing opener fence"))
                if (tag,alias) not in self.done and (c-1) not in self.disconnect:
                    n.gaps.append((tag,"missing Done"))
            for (t,alias),count in self.done.items():
                if tag==t and self.fences.get((tag if role==n.sender((c,alias)) else peer,alias))!=count:
                    n.faults.append((role,alias,"Done fence"))
            if c and role=="relay" and tag not in self.report_ends:
                n.gaps.append((tag,"missing report suffix"))
            if tag in self.socket and peer in self.socket:
                self.carrier(tag,peer)

    def carrier(self,tag,peer):
        n=self.n
        role,c=tag
        a,b=self.socket[tag],self.socket[peer]
        for unit in ("bytes","datagrams"):
            try:
                if c==1 and "proxy" in n.port:
                    direction="down" if role=="relay" else "up"
                    counts=self.proxy[direction]
                    leg=self.proxy["sockets"][direction]
                    entry=("inputs" if direction=="down" else "in") if unit=="bytes" else "input_n"
                    exit_key="out" if unit=="bytes" else "out_n"
                    require(a["dest_cut"]==leg["cutoff"] and a["dest_arm"]==leg["armed"] and
                            leg["dest_cut"]==b["cutoff"] and leg["dest_arm"]==b["armed"],"proxy fences")
                    require(a["active"][unit]==counts.get(entry,0)+leg["unread"][unit] and
                            counts.get(exit_key,0)==sum(leg[k][unit] for k in ("active","pre","post")),
                            "proxy carrier")
                    source=leg
                else:
                    require(a["dest_cut"]==b["cutoff"] and a["dest_arm"]==b["armed"],"socket fence mismatch")
                    source=a
                require(integer(source["active"][unit])==integer(b["read"][unit])+integer(b["unread"][unit]),
                        "carrier residual")
                tx,rx=(7,9) if unit=="bytes" else (8,10)
                require(a["produced"][unit]==n.samples[tag][tx] and
                        a["read"][unit]==n.samples[tag][rx]+a["undispatched"][unit],"transport queues")
                require(integer(a["produced"][unit])+integer(a["endpoint"][unit])==
                        sum(integer(a[k][unit]) for k in ("active","pre","post","failed","pending")),"socket output")
            except (KeyError,TypeError):
                n.gaps.append((tag,"socket evidence"))
            except ValueError as error:
                n.faults.append((tag,None,str(error)))

    def covered(self,tag,aliases,raw):
        x=self.observed.get(tag)
        if (not x or tag not in self.stopped or self.io[tag]!=IO or not raw<=self.terms
                or raw & self.orphaned or tag not in self.n.identities or tag not in self.limits
                or x["through"]>self.n.seals[tag[0]]["through"]):
            return False
        if tag in self.bad_rx or self.io_cut.get(tag,0)<self.n.end:
            return False
        if self.io_ends[tag]!=IO or self.stop_at[tag]>x["through"]:
            return False
        if any((tag,a) not in self.n.bindings for a in aliases):
            return False
        if any(t==tag for t,_ in self.n.live_tasks):
            return False
        if any(self.stages.get((tag,a))!=["producer_close","drained","join","retire"] for a in aliases):
            return False
        reads=sum("read" in m for k,m in self.n.marks.items() if k[0]==tag[1] and self.n.sender(k)!=tag[0])
        terminal=(x.get("irreversible") is True and tag in self.terminal_at and
                  self.terminal_at[tag]<=self.stop_at[tag])
        return (x["through"]>=self.n.end or terminal) and reads==x["reads"]==x["attested"]

    def work(self,issues):
        n=self.n
        for key,obj in n.objects.items():
            role=n.sender(key)
            must=n.ctx.kind=="pressure" or key[0]==0 or key[1]==66
            if key in self.unable and not any(role==r and t<=n.end for r,t,_ in n.terminal):
                issues.add(key,None,"gap","terminal proof")
            if must and key not in self.generated:
                issues.add(key,None,"gap","generator inventory")
            if (must or n.marks.get(key,{}).get("admit") is not None) and "offered" not in n.marks.get(key,{}) and key not in self.unable:
                issues.add(key,None,"fault" if key in self.generated else "gap","missing offer")
        for tag in n.tags:
            if not set(range(n.ctx.t0_us,n.end,10000))<=n.snap_times[tag]:
                issues.add(tag,None,"required","telemetry grid")

    def pressure(self,proxy):
        n=self.n
        epoch=n.ctx.t0_us
        excluded=self.bad_bins|self.settlement.invalid
        denied=[]
        unproved={t//10000 for t,_ in self.denials["relay",1]}
        # Both the native cumulative check and the closing writer record
        # must have survived replay before committing the occurrence times.
        good=defaultdict(Counter)
        for (owner,actual),(ok,events) in self.batches.items():
            valid=ok and (owner,actual) not in excluded and actual in self.traffic_samples[owner]
            if owner==("relay",1):
                if valid:
                    denied.extend(events)
                else:
                    unproved.update(t//10000 for t,_ in events)
        for owner,rows in self.stats.items():
            for s,t,_,ok in rows:
                if ok and s<=t<s+10000 and t+epoch in self.traffic_samples[owner] and (owner,t+epoch) not in excluded:
                    good[owner][s]+=1
        def stream(alias):
            tag=("relay" if alias==0 else "v0",1)
            receiver=("v0" if alias==0 else "relay",1)
            sid=self.bound.get((tag,(1,alias,0)))
            end=self.end.get((tag,sid),(n.end,"drain_stop"))
            reads={k[3]:v["read"]-n.ctx.t0_us for k,v in n.marks.items()
                   if k[:3]==(1,alias,0) and "read" in v and "validated" in v}
            through=n.seals.get(tag[0],{}).get("through",0)
            for k,polls in self.totals.items():
                if k[:3]==(1,alias,0) and k not in self.bad_jobs:
                    self.invalidate_polls(tag,polls,end[0])
                    n.gaps.append((k,"missing poll totals"))
            bad=set(self.bad_writes[tag])
            for sec in range(4):
                # Include the next left edge which closes the last 10 ms.
                if any(good[tag][s]!=1 for s in range(sec*1000000,(sec+1)*1000000+1,10000)):
                    bad.add(sec)
            return dict(connection=1,polls=self.writes[tag,alias],end=end[0]-n.ctx.t0_us,
                        unproved=bad,diagnostics=n.diagnostics,scope=tag,
                        receipts=reads,covered="live" if receiver in n.coverage else False,reason=end[1],
                        writer_through=through-n.ctx.t0_us if tag in self.stopped and (tag,sid) in self.end else -1)
        tag=("relay",1)
        samples=[(s,t,b,ok and t+n.ctx.t0_us in self.traffic_samples[tag]
                  and (tag,t+n.ctx.t0_us) not in excluded and s//10000 not in unproved)
                 for s,t,b,ok in self.stats[tag]]
        windows,exercise=pressure_seconds(samples,denied,proxy.get("queue",[]),
                                         proxy.get("serviced",[]),stream(0),stream(66))
        for sec,window in windows.items():
            for name in ("tick","report"):
                if window[name].get("sequence_error"):
                    n.gaps.append(((name,sec),"writer sequence"))
        return windows,exercise
