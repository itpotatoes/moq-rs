"""Offline identity checks for the single independently reviewed LITE series."""
from hashlib import file_digest
import json
from pathlib import Path
import sys

from i1.common import RUN, digest, encode, require, integer
from i1 import lite_qband as band
from i1.launch import immutable, load
from i1.pins import REPO
from i1.records import AUX, CAP, MIB, L, replay

REVIEW = REPO/"target/i1-lite-review.json"
STAGES = band.STAGES
ARTIFACTS = ("manifest.json","schedule.json","endpoints.json","link.jsonl",
             "link.timing.jsonl","checks.json","emulator.log","link.ready")
RESERVE = len(CAP)*MIB
EXPORT = AUX["reductions"]+AUX["summaries"]


def sha(path):
    require(path.is_file() and not path.is_symlink(),"missing artifact "+path.name)
    with path.open("rb") as f:
        return file_digest(f,"sha256").hexdigest()


def used(d):
    total=sum(p.stat().st_size for directory in (d,d.parent/"archive"/d.name,d.parent/"exports"/d.name)
              for p in directory.rglob("*") if p.is_file())
    # Charge all series control documents conservatively to this attempt.
    controls=[d.parent/"series.json",*d.parent.glob("*-try-*.json")]
    return total+sum(p.stat().st_size for p in controls if p.is_file())


def room(d, future=0):
    total=used(d)
    require(total+future+RESERVE<L["output_B"],"resource stop")
    return total


def export_room(d,output,size):
    # Measured exports share an inventory even when replayed repeatedly.
    if (d.parent/"series.json").exists():
        parent=d.parent/"exports"/d.name
        require(output.resolve().parent==parent and output.name not in (".",".."),"measured export path")
    return room(d,size)


def register(root, identity):
    """Digest all reservations, including failed attempts, before every entry."""
    records={}
    ids=set()
    for slot in ("direct","pressure","step"):
        attempt_pin = band.BASE if root == band.ROOT and slot == "direct" else identity
        for index,path in enumerate(sorted(root.glob(slot+"-try-*.json")),1):
            row=load(path)
            run=row["run"]
            require(path.name==f"{slot}-try-{index}.json" and index<=3 and RUN.fullmatch(run)
                    and run not in ids and row["attempt"]==index and row["slot"]==slot
                    and row["pin"]==attempt_pin,"attempt register")
            ids.add(run)
            d=root/run
            require(sha(d/"build.json")==attempt_pin,"different inputs")
            require(load(d/"classification.json")["run"]==run,"classification identity")
            for f in (path,d/"manifest.json",d/"processes.json",d/"classification.json",d/"go"):
                records[str(f.relative_to(root))]=sha(f) if f.exists() or f.name!="go" else None
    require({p.name for p in root.iterdir() if RUN.fullmatch(p.name)}==ids and
            {p.name for p in root.glob("*-try-*.json")}=={k for k in records if "/" not in k},
            "orphan reservation")
    archives={p.name for p in (root/"archive").iterdir()} if (root/"archive").exists() else set()
    require(archives==ids,"archive inventory")
    limit = 3 if root == band.ROOT else 2
    for index,path in enumerate(sorted(root.glob("qualification-*")),1):
        require(index<=limit and path.name==f"qualification-{index}" and path.is_dir()
                and not path.is_symlink(),"suite register")
        for name in ("protocol.json","outcome.json"):
            records[path.name+"/"+name]=sha(path/name)
        if index == 3:
            require(load(path/"protocol.json")["identity"] == identity, "suite 3 build")
    if root == band.ROOT:
        band.check_history(records)
    return digest(encode(records))


def authorize(root,action,identity):
    require(action in ("direct","pressure","step","qualify"),"functional closed")
    require(REVIEW.is_file() and not REVIEW.is_symlink(),"independent dispatch review required")
    approval=load(REVIEW)
    require(str(root.resolve())==approval["root"] and root==root.resolve(),"canonical series root")
    require(approval["action"]==action and approval["identity"]==identity,"reviewed inputs")
    require(approval["register"]==register(root,identity),"unreviewed register")
    series=root/"series.json"
    expected=dict(root=str(root),identity=identity,series="I1-LITE")
    if root == band.ROOT:
        require(action != "direct" and identity != band.BASE, "review the v3.3 build")
        expected["identity"] = band.BASE
    if not series.exists():
        require(approval["register"]==digest(encode({})),"missing series")
        immutable(series,expected)
    require(load(series)==expected,"series identity")


def ordinary(d,logs):
    if (d/"go").exists() or (d/"go.staged").exists() or not logs.get("setup_only"):
        return False
    try:
        require((d/"withheld").read_text()==d.name,"setup marker")
        exits=logs["exits"]
        require(logs["cause"]=="barrier timeout" and logs["error"].splitlines()[-1].startswith("ValueError: barrier timeout ")
                and "relay" in exits and set(exits)==set(logs["commands"])==set(logs["usage"]),"ordinary setup")
        for role in ["launcher",*exits]:
            if role=="proxy":
                require(exits[role]==0 and (d/"link.timing.jsonl").is_file(),"proxy stop")
                continue
            events=[]
            def receive(row):
                _,_,kind,scope,x=row
                require(scope==role and kind not in ("go","armed","generator","offer","poll","production_end",
                        "revoke","interlock_failure","child_terminal","rx_terminal") and not x.get("error")
                        and x.get("class")!="integrity" and (kind!="task_end" or x.get("result") in ("completed","aborted")),
                        "pre-go child fault")
                if kind=="setup_withheld":
                    events.append(x["run"])
            seal=replay(d/role,d.name,role,receive)
            require(events==[d.name] and seal["status"]=="closed" and
                    (role=="launcher" or exits[role]==0),"withholding proof")
        return True
    except (OSError,ValueError,IndexError,KeyError,TypeError,AttributeError):
        return False


def artifacts(path,stages):
    return {name:{file:sha(path/name/file) for file in ARTIFACTS} for name in stages}


def verify_traffic(stage,suite,link,t0,endpoints,events,verified,*,banded=False):
    """Replay the A6 generator and stage checks on the original files."""
    _,_,duration,plan=suite.STAGES[stage]
    tx,rx=endpoints["tx"],endpoints["rx"]
    require(len(events)==len(tx)==len(plan) and rx,"socket ingress loss")
    previous=t0
    for index,(row,(offset,side,size)) in enumerate(zip(tx,plan,strict=True)):
        require(isinstance(row,list) and len(row)==4 and all(type(v) is int for v in row)
                and row[:3]==[index,side,size] and max(t0+offset,previous)<=row[3]<t0+duration+160000,
                "TX plan")
        previous=row[3]
    previous=t0
    for row in rx:
        require(isinstance(row,list) and len(row)==4 and all(type(v) is int for v in row)
                and 0<=row[0]<len(tx) and row[:3]==tx[row[0]][:3] and row[3]>=previous,"RX identity")
        previous=row[3]
    for side,name in enumerate(("down","up")):
        source=[r for r in tx if r[1]==side]
        journal=[e for e in events if e["down"] is (side==0)]
        require(len(source)==len(journal),"direction")
        retained=[]
        for sent,event in zip(source,journal,strict=True):
            require(event["bytes"]==sent[2] and sent[3]<=event["received_us"],"ingress identity")
            if not event["dropped"]:
                # sent_us is sampled after send_to and can lag the receiver.
                retained.append((sent[0],event["service_us"]+link.DELAY))
        got=[r for r in rx if r[1]==side]
        require([r[0] for r in got]==[j for j,_ in retained],"socket egress loss or reordering")
        require(all(r[3]>=due for r,(_,due) in zip(got,retained)),"socket egress before propagation")
        if stage=="latency":
            delays=[r[3]-tx[r[0]][3] for r in got]
            if not banded:
                require(len(delays)==30 and all(link.DELAY<=x<=link.DELAY+1000 for x in delays),"delay tolerance")
            verified[name]["endpoint_delay_us"]=delays
    down=verified["down"]
    if stage=="saturation":
        verified["rate_windows"]=[]
        for start,stop,target in suite.WINDOWS:
            rate=sum(n for _,_,n,t in rx if start<=t-t0<stop)*8000000/(stop-start)
            rel=100*(rate/target-1)
            require(abs(rel)<=3,"delivered rate")
            verified["rate_windows"].append(dict(start=start,stop=stop,rate=rate,target=target,error_pct=rel))
        require(len(verified["edges"])==2 and all(e["backlog"]>0 for e in verified["edges"])
                and down["queue_dropped_datagrams"]>0,"edge saturation")
    elif stage=="burst":
        edge=verified["edges"][0]
        require(down["max_queue_bytes"]==link.LIMIT and down["queue_dropped_datagrams"]>0,"burst byte boundary")
        require(events[-1]["received_us"]<t0+edge["offset_us"] and edge["backlog"]>0
                and edge["first_service_us"]<=20000 and down["max_datagram"]==link.BUCKET,"unverified preload")
    elif stage=="high_peak":
        require(down["queue_dropped_datagrams"]>0 and len(rx)>0,"peak pressure")
        verified["peak_profile"]=suite.PEAK


def verify_stage(path,stage,suite,link,*,banded=False,recover=False):
    """Reconstruct the complete stage even if A6 stopped on the first direction."""
    d=path/stage
    def read(name):
        return json.loads((d/name).read_bytes())
    manifest=read("manifest.json")
    initial,steps,_,plan=suite.STAGES[stage]
    config=link.config(manifest["config"]["t0_us"],suite.RELAY,suite.PROXY,suite.VIEWER,initial,steps)
    require(manifest["stage"]==stage and manifest["config"]==config and
            manifest["argv"]==link.command(d,config) and read("schedule.json")==steps,"stage binding")
    endpoints=read("endpoints.json")
    require(len(endpoints["tx"])==len(plan) and endpoints["rx"],"empty qualification")
    verified,events=link.verify(d,config)
    if not recover:
        checks=read("checks.json")
        for direction in ("down","up"):
            require(all(checks[direction].get(k)==v for k,v in verified[direction].items()),"stage counters")
    verify_traffic(stage,suite,link,config["t0_us"],endpoints,events,verified,banded=banded)
    grade = band.latency(verified) if banded and stage == "latency" else dict(verdict="pass")
    if recover:
        require(grade["verdict"] != "pass", "unexplained delay failure")
        link.save(d/"checks.json", verified)
    else:
        require(checks==verified,"stage predicates")
    return grade


def verify_stages(path,result,expected,suite,link,*,banded=False):
    protocol=load(path/"protocol.json")
    require(protocol["pin"]==expected and protocol["stages"]==list(STAGES) and
            protocol["root"]==str(path.resolve()) and protocol["python"]==str(Path(sys.executable).resolve())
            and result["protocol"]==sha(path/"protocol.json"),"suite protocol")
    require(result["stages"]==list(STAGES) and result["artifacts"]==artifacts(path,STAGES),
            "stage integrity")
    grades = {s:verify_stage(path,s,suite,link,banded=banded) for s in STAGES}
    if banded:
        require(protocol["scope"] == band.SCOPE_SHA and protocol["note"] == band.NOTE
                and protocol["host"] and result["stage_results"] == grades
                and all(load(path/(s+".result.json")) == grades[s] for s in STAGES), "suite 3 evidence")
        decision = band.decision(grades)
        require(decision["passed"] and all(result[k] == v for k,v in decision.items()), "suite 3 verdict")
    require(0<integer(result.get("wall_us"))<=45000000,"suite wall")


def shaped_record(root):
    """Called after stage verification. Carry the exact finding into each attempt."""
    path = root/"qualification-3/outcome.json"
    result = load(path)
    require(result["passed"] is True and result["verdict"] in ("pass",band.LIMITED)
            and result["note"] == band.NOTE and
            result["limitation"] == (band.LIMITATION if result["verdict"] == band.LIMITED else None),
            "shaped qualification")
    return dict(qualification=dict(suite=3, scope=band.SCOPE_SHA, outcome=sha(path),
                verdict=result["verdict"], note=result["note"], limitation=result["limitation"]))


def retained(root, run):
    if root != band.ROOT or run == band.DIRECT:
        return {}
    manifest = load(root/run/"manifest.json")
    fields = shaped_record(root)
    require(manifest["qualification"] == fields["qualification"] and manifest["host"],
            "shaped qualification record")
    return dict(fields, host=manifest["host"])
