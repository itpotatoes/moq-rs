"""Replay application suffixes and independent range membership at the meter lock."""
from collections import Counter, defaultdict

from i1.common import integer, require

CLASSES = ("visual","tick","report")


class Settlement:
    def __init__(self,native):
        self.native=native
        self.offers={}
        self.accepted=Counter()
        self.d_accepted=Counter()
        self.abandoned={}
        self.queued=defaultdict(set)
        self.starts={}
        self.ranges=defaultdict(list)
        self.retired={}
        self.retirement=defaultdict(dict)
        self.batch=defaultdict(set)
        self.sampled=defaultdict(list)
        self.invalid=set()
        self.crossings=defaultdict(list)
        self.snapshots={}
        self.attempts={}
        self.watermarks={}
        self.d={}
        self.history=defaultdict(list)
        self.by_start={}

    def quarantine(self,tag,actual):
        self.invalid.add((tag,actual))
        for index in (self.d,self.snapshots):
            sample=index.get(tag)
            if sample and sample["actual"]==actual:
                sample["invalid"]=True
                del index[tag]

    def retire(self,stream,source,at):
        tag,_=stream
        facts=self.retirement[stream]
        facts[source]=min(facts.get(source,at),integer(at))
        self.retired[stream]=min(facts.values())
        # ACK callbacks can arrive on either side of a sample's journal
        # entries. A branch release in the captured batch precedes its ranges.
        if source=="release":
            self.batch[tag].add(stream)
        for sample in self.sampled.pop(stream,()):
            if sample["actual"]>=self.retired[stream]:
                self.quarantine(tag,sample["actual"])
                self.native.faults.append((tag,sample["seq"],"range after retirement"))
                sample["invalid"]=True
            else:
                self.sampled[stream].append(sample)

    def abandon(self,tag,key,at,claimed=None):
        suffix=self.offers[key][1]-self.accepted[key]
        require(key not in self.abandoned and claimed in (None,suffix),"abandonment")
        self.abandoned[key]=(at,suffix)
        self.queued[tag].discard(key)

    def take(self,tag,seq,at,kind,x):
        n=self.native
        role,c=tag
        if kind=="offer":
            k=(c,*x["job"])
            require(k in n.objects and n.sender(k)==role and k not in self.offers,"offer identity")
            self.offers[k]=(at,integer(x["n"],1),CLASSES.index(x["class"]))
            self.queued[tag].add(k)
        elif kind=="poll" and x["stage"]=="Application":
            k=c,x["alias"],x["group"],x["object"]
            if x.get("start",x["end"])<=n.end<x["end"]:
                self.crossings[tag].append(dict(job=k,start=x["start"],end=x["end"],poll=x["poll"],
                                                 seq=seq,cursor=x["cursor"],accepted=x["accepted"]))
            if not x["accepted"]:
                return True
            stream=tag,x["stream"]
            require(k not in self.abandoned and stream not in self.retired,"write after release")
            require(self.starts.setdefault(k,(stream,x["cursor"]))==(stream,x["cursor"]-self.accepted[k]),
                    "application offsets")
            require(self.by_start.setdefault(self.starts[k],k)==k,"shared offset")
            self.accepted[k]+=integer(x["accepted"])
            require(self.accepted[k]<=self.offers[k][1],"accepted suffix")
            if x["end"]<=n.end:
                self.d_accepted[k]+=x["accepted"]
            if self.accepted[k]==self.offers[k][1]:
                self.queued[tag].discard(k)
        elif kind in ("abandon","open_cancel"):
            k=(c,*x["job"])
            self.abandon(tag,k,at,x.get("bytes"))
        elif kind=="reset":
            stream=tag,x["stream"]
            k=(*n.writers[stream],x["object"])
            if k in self.offers and k not in self.abandoned:
                self.abandon(tag,k,at)
            if x["reset"]:
                self.retire(stream,"reset",at)
        elif kind=="stopped" and x["status"]=="ack":
            self.retire((tag,x["stream"]),"ack",at)
        elif kind=="quinn_branch" and x["event"][2]==4:
            self.retire((tag,x["event"][3]),"release",x["event"][0])
        elif kind=="pending_range":
            self.ranges[tag].append((x["actual"],x["span"]))
        elif kind=="stats" and ("inventory" in x or "pending" in x):
            actual=x.get("actual")
            if type(actual) is not int:
                actual=None
            self.attempts[tag]=(seq,actual)
            try:
                self.snapshot(tag,seq,at,x,self.ranges.pop(tag,[]))
            except (ValueError,TypeError,KeyError,IndexError):
                self.quarantine(tag,actual)
                n.faults.append((tag,seq,"pending inventory"))
                return False
            finally:
                self.batch[tag].clear()
        return True

    def snapshot(self,tag,seq,at,x,spans):
        actual=integer(x["actual"],0,at)
        require(len(spans)==x.get("ranges",0),"range count")
        rows=[[0]*5 for _ in CLASSES]
        members=set(self.queued[tag])
        for k in members:
            _,size,idx=self.offers[k]
            rows[idx][0]+=size-self.accepted[k]
        seen=set()
        for stamp,(sid,a,b,u,r) in spans:
            stream=tag,sid
            # The meter samples under the connection lock. Its journal rows
            # can follow a later ACK on a different task. Equal times give no
            # proof that the sample preceded an already recorded retirement.
            require(stamp==actual and stream in self.native.writers and stream not in self.batch[tag] and
                    (stream not in self.retired or actual<self.retired[stream]),"dead range")
            k=self.native.writers[stream]
            key=self.by_start.get((stream,a))
            require(key is not None and key[:3]==k and key not in seen and
                    b-a==self.accepted[key] and 0<integer(u)+integer(r)<=b-a,"range overlap")
            seen.add(key)
            members.add(key)
            row=rows[self.offers[key][2]]
            row[1]+=u
            row[2]+=r
        for k in members:
            rows[self.offers[k][2]][4]+=1
        for row in rows:
            row[3]=sum(row[:3])
        require(x["pending"]==rows,"pending decomposition")
        result=dict(seq=seq,actual=actual,scheduled=x["scheduled"],pending=rows,
                    cwnd=x.get("cwnd"),flight=x.get("flight"),rtt_us=x.get("rtt_us"),delta=x.get("delta"))
        for _,span in spans:
            self.sampled[tag,span[0]].append(result)
        self.snapshots[tag]=result
        self.history[tag].append(result)
        if actual==self.native.end and x.get("inventory") is True and not x.get("lost"):
            self.d[tag]=result

    def partition(self,tag,cut):
        d=cut==self.native.end
        rows={cl:Counter(offered=0,accepted=0,outstanding=0,abandoned=0) for cl in CLASSES}
        for key,(at,size,idx) in self.offers.items():
            if (self.native.sender(key),key[0])!=tag or at>cut:
                continue
            accepted=(self.d_accepted if d else self.accepted)[key]
            when,abandoned=self.abandoned.get(key,(None,0))
            if when is None or when>cut:
                abandoned=0
            suffix=size-accepted-abandoned
            require(suffix>=0,"negative suffix")
            rows[CLASSES[idx]].update(offered=size,accepted=accepted,abandoned=abandoned,outstanding=suffix)
        return rows

    def finish(self,tag):
        n=self.native
        d=self.partition(tag,n.end)
        final=self.partition(tag,2**64-1)
        sample=self.d.get(tag)
        last=self.snapshots.get(tag)
        if (tag,n.end) in self.invalid or (tag,None) in self.invalid:
            sample=None
            n.gaps.append((tag,"D range boundary unknown"))
        elif sample is None:
            # A late zero alone cannot date Qv. Replay an empty set only when
            # every positive D span was affirmatively retired by the cut.
            empty=all(self.retired.get(stream,n.end+1)<=n.end
                      for k,(stream,_) in self.starts.items() if stream[0]==tag and self.d_accepted[k])
            if empty and last and last["actual"]>=n.end and not any(r["outstanding"] for r in d.values()):
                sample=dict(actual=None,scheduled=n.end,proof="all accepted spans retired",pending=[[0]*5 for _ in CLASSES])
            else:
                n.gaps.append((tag,"D range boundary unknown"))
        elif any(row[0]!=d[name]["outstanding"] for name,row in zip(CLASSES,sample["pending"])):
            n.faults.append((tag,None,"D writer partition"))
        attempted=self.attempts.get(tag)
        if (not last or last["actual"]<n.end or self.ranges[tag] or
                attempted!=(last["seq"],last["actual"]) or (tag,last["actual"]) in self.invalid):
            n.gaps.append((tag,"final meter fence"))
            # Keep the failed fence's timestamp for audit, never an older proof.
            last=(dict(seq=attempted[0],actual=attempted[1],invalid=True,pending=None)
                  if attempted else None)
        elif any(row[3] for row in last["pending"]) or any(v["outstanding"] for v in final.values()):
            n.faults.append((tag,None,"unsettled application bytes"))
        self.watermarks[tag]=dict(D=d,final=final,D_sample=sample,settled=last,crossings=self.crossings[tag])
