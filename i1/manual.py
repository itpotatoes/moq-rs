"""Append-only I1 engineering checklist. A reservation consumes a try even on a crash."""
from i1.common import RUN, digest, encode, integer, require
from i1.launch import immutable, load

SLOTS = (
    ("lifeA","lifecycle","direct",1),
    ("lifeB","lifecycle","direct",1),
    ("direct","smoke","direct",3),
    ("qualify","qualification","step",2),
    ("pressure","pressure","step",3),
    ("step","smoke","step",3),
)
PREFLIGHT = {"source","binaries","resources","fixtures","races","typed_errors","recorder",
             "credit","bytes","proxy","timing","mutations","B2_reruns","step7_release"}
CORE = {"treatment","replay","accounting_D","final_settlement","zero_leaks","sender_inventory"}
STAGES = {"light","saturated","preload","peak"}
TIMING = {f"v{v}_{field}" for v in range(3) for field in ("report_delay","anchor_comparison","all_rows")}
CHECKS = {
    "lifeA":CORE|{"shared_upload","reverse","tick","visual","clones"},
    "lifeB":CORE|{"partial_ingress","cancel_before_prefix","siblings","isolation"},
    "direct":CORE|TIMING|{f"v{v}_{p}" for v in range(3) for p in ("join","tick","suppression","isolation")},
    "qualify":STAGES,
    "pressure":CORE|{"pressure_records"},
    "step":CORE|TIMING|{"both_edges","workload","bidirectional_v0","startup","timer","transport"}|
            {f"v{v}_{p}" for v in range(3) for p in ("report","visual","tick")},
}


def references(doc,keys):
    return all(isinstance(doc.get(k),str) and doc[k].strip() for k in keys)


def inventory(history):
    """Keep consumed and exhausted setups visible even when advancement is vetoed."""
    rows=[]
    for slot,kind,profile,limit in SLOTS:
        attempts=[r for r in history if r["slot"]==slot]
        released=sum(r.get("entry")=="yes" for r in attempts)
        rows.append(dict(slot=slot,kind=kind,profile=profile,attempts=attempts,limit=limit,released=released,
                         unstarted=not attempts,exhausted=len(attempts)>=limit and not released))
    return rows


def schedule(gate,history):
    """Validate manual decisions. Never launch automatically or select by outcomes."""
    require(gate["version"]=="i1.3.1" and references(gate,PREFLIGHT) and gate["released"] is True,
            "step 7 held")
    index=smokes=0
    tries={s:0 for s,*_ in SLOTS}
    used=set()
    pins={}
    pending=[]
    for item in history:
        require(index<len(SLOTS),"finished")
        slot,kind,profile,limit=SLOTS[index]
        tries[slot]+=1
        require(item["slot"]==slot and item["attempt"]==tries[slot]<=limit,"attempt budget")
        run=item["run"]
        require(RUN.fullmatch(run) and run not in used,"fresh identity")
        used.add(run)
        require(item["inputs"]==pins.setdefault(slot,item["inputs"])==gate["inputs"][slot],"input drift")
        require(item["entry"] in ("yes","no","unknown") and item["process"] in
                ("setup failure","ran","crashed") and references(item,{"evidence","owner","decision"}),
                "attempt record")
        integer(item["elapsed_us"])
        pending.extend(item["diagnostics"])
        require(not item["faults"] and item["veto"] is False and item["safety_stop"] is False,"hold")
        require(item["entry"]!="unknown" and not item["gaps"],"pending")
        if slot=="qualify":
            require(item["elapsed_us"]<=45000000 and item["entry"]=="yes","qualification")
            if item["decision"]=="retry":
                require(tries[slot]==1 and item["failed_suite"] is True,"qualification retry")
                continue
            require(item["failed_suite"] is False,"failed qualification")
        elif item["entry"]=="no":
            require(limit==3 and tries[slot]<limit and item["process"]=="setup failure"
                    and item["decision"]=="retry" and item["retry_proof"] is True,
                    "retry veto or exhausted")
            continue
        if kind=="smoke":
            smokes+=1
            require(smokes<=2,"smoke budget")
        require(item["decision"]=="advance" and item["process"]=="ran","manual veto")
        require(references(item["checks"],CHECKS[slot]),"pending check")
        index+=1
    return dict(inventory=inventory(history),next=SLOTS[index][0] if index<len(SLOTS) else None,tries=tries,used=used,
                pending=pending,smokes=smokes,unstarted=[s for s in tries if tries[s]==0])


def evidence(root,archive,record):
    """Recheck originals for withholding, child closure, continuity and integrity vetoes."""
    from i1.checker import attempt
    from i1.plan import Prepared
    from i1.schema import Context, ports
    run=record["run"]
    folder=archive/run
    master=load(folder/"master.json")
    ctx=Context(master["kind"],master["profile"],run,master["t0_us"],root/run)
    files=["master.json","opportunities.json","truth.json"]+[r+".json" for r in ports(ctx.kind,ctx.profile)]
    docs={name:(folder/name).read_bytes() for name in files}
    plan=Prepared(ctx,docs)
    summary,_=attempt(plan,digest(docs["master.json"]))
    require(summary["slot"]==record["slot"] and summary["series"]==record["series"]
            and summary["attempt"]==record["attempt"] and summary["run"]==run,"attempt identity")
    return summary


def reserve(root,archive,number,series,slot,attempt,kind,profile,inputs):
    """Called under the launcher lock. Coordinator supplies gate and one review per consumed slot."""
    gate=load(root/"step7.json")
    require(gate["series"]==series,"series")
    history=[]
    for index,path in enumerate(sorted(root.glob("try-*.json")),1):
        require(path.name==f"try-{index:02}.json","inventory gap")
        row=load(path)
        require(row["series"]==series and RUN.fullmatch(row["run"]) and row["gate"]==digest(encode(gate)),"attempt identity")
        review=load(root/(row["run"]+".review.json"))
        require(all(review[k]==value for k,value in row.items()),"review identity")
        if row["slot"]!="qualify":
            actual=evidence(root,archive,row)
            require(actual["entry_label"]==review["entry"],"entry mismatch")
            if review["entry"]=="no":
                review["retry_proof"]=actual["relaunch"]==1
            else:
                require(not any(r[2] in ("fault","gap") for r in actual["issues"]),"unresolved integrity")
        history.append(review)
    state=schedule(gate,history)
    run=f"{integer(number):016x}"
    require(RUN.fullmatch(run) and slot==state["next"] and (slot,kind,profile) in [s[:3] for s in SLOTS],"slot order")
    require(run not in state["used"] and not (root/run).exists() and not (archive/run).exists(),"fresh run")
    require(inputs==gate["inputs"][slot] and attempt==state["tries"][slot]+1,"pinned attempt")
    immutable(root/f"try-{len(history)+1:02}.json",dict(run=run,series=series,slot=slot,
              attempt=attempt,inputs=inputs,gate=digest(encode(gate))))
    return state


def release_tables(record,rule_bytes,access,amendments):
    """Separate publication guard. Private verification never authorizes outcome access."""
    require(record["hash"]==digest(rule_bytes) and references(record,{"date","owner","approval",
            "independent_sources","sizing_rule","excluded_I1_roots","allowed_feedback"}),"I2 input rule")
    require(record["independent"] is True and record["engineering_only"] is True and
            record["timing_for_design"] is False and record["influenced"] is False,"firewall")
    require(access and all(references(r,{"owner","time","rationale"}) for r in access),"access register")
    last=record["hash"]
    for amendment in amendments:
        require(references(amendment,{"owner","time","rationale","approval"}) and
                amendment["previous"]==last,"amendment chain")
        last=digest(encode(amendment))
    return last
