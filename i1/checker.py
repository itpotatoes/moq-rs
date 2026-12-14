"""§6 adjudication. Never take an entry, retry or absence from a sender label."""
from collections import defaultdict
from dataclasses import dataclass, field

from i1.common import g, require, integer
from i1.accounting import Credit
from i1.records import replay
from i1.schema import LIMITS


@dataclass
class Issues:
    rows: list = field(default_factory=list)

    def add(self, scope, at, severity, reason):
        self.rows.append((scope, at, severity, reason))

    def decide(self, entry, attempt, focus, setup, lifecycle=False):
        types = {x[2] for x in self.rows}
        verdict = ("FAULT" if "fault" in types else "UNKNOWN" if "gap" in types or entry is None else
                   ("SETUP_EXHAUSTED" if lifecycle or attempt == 3 else "SETUP_RETRY") if not entry and setup else
                   "UNKNOWN" if not entry else "OUTCOME" if "service" in types else "CLEAN")
        gate = ("wait" if verdict == "SETUP_RETRY" else "hold" if verdict not in ("CLEAN", "OUTCOME") else
                "pending" if "required" in types else "pass")
        return dict(entry=entry, verdict=verdict, relaunch=int(gate == "wait"), focus_L1=focus, gate=gate,
                    issues=self.rows, treatment="fault" if "fault" in types else
                    "unknown" if verdict == "UNKNOWN" else "verified",
                    missing=[x[3] for x in self.rows if x[2] in ("required", "optional")])


def adjudicate(root, run, attempt, t0, focus, drain, lifecycle=False):
    """One focused obligation from the independent ledger and the supporting role journals.

    focus = (bound session, object ordinal, digest, due). All times absolute.
    """
    integer(attempt, 1, 3)
    session, ordinal, expected, due = focus
    issues = Issues()
    entry = None
    setup = False
    proof = {}
    commits = {}
    credit = None
    first = None
    copies = 0
    received = validated = 0
    bad = early = False
    covered = set()
    seen = set()
    reports = []
    decisions = []
    generation = None
    stop = False
    roles = ["launcher", "relay", "v0"]
    for role in roles:
        if role != "launcher" and entry is False and not (root/role).exists():
            continue
        rows = []
        intact = False
        try:
            proof[role] = replay(root/role, run, role, rows.append)
            intact = True
            for unit, outstanding in proof[role]["balances"].items():
                if integer(outstanding):
                    issues.add(role, proof[role]["through"], "fault", "outstanding "+unit)
        except (OSError, KeyError, ValueError, TypeError, IndexError, RecursionError):
            issues.add(role, None, "gap", "continuity")
        for seq, at, kind, scope, data in rows:
            def mark(severity, name=kind):
                issues.add(scope, at, severity, name)
            try:
                require(scope == role and at >= t0-20000000, "source")
                seen.add((role, kind))
                if kind == "ready":
                    require(role == "launcher", kind)
                    generation = integer(data["generation"])
                    if at > t0-2000000:
                        setup = True
                        generation = None
                elif kind == "revoke":
                    if data["generation"] == generation:
                        generation = None
                        setup = True
                elif kind == "interlock":
                    require(role == "launcher" and entry is None and type(data["published"]) is bool, kind)
                    if data["published"]:
                        if generation != data["generation"] or not t0-1500000 <= at <= t0-1000000:
                            mark("fault", "release generation or time")
                    elif not data["closed"] or data["generated"]:
                        mark("gap", "no-production proof")
                    if intact:
                        entry = data["published"]
                elif kind == "setup":
                    require(role == "launcher", kind)
                    setup |= data["bind_errno"] != 0 or data["publish_ok"] != 3 or not data["enqueued"]
                elif kind == "installed":
                    if data["mapping"] != "moqt-v2" or data["expiry"] is not None or data["grant"] != 16384:
                        mark("fault")
                elif kind == "read":
                    require(role == "v0", kind)
                    if (data["session"], data["ordinal"]) != (session, ordinal):
                        mark("fault", "route")
                        continue
                    received += 1
                    if at < due or entry is False:
                        early = True
                        mark("fault", "early")
                    require((data["id"], at) not in covered, "duplicate read")
                    covered.add((data["id"], at))
                elif kind == "validation":
                    require(role == "v0", kind)
                    validated += 1
                    if (data["id"], data["read"]) not in covered or data["read"] > at:
                        mark("fault" if intact else "gap", "validation order")
                        continue
                    covered.remove((data["id"], data["read"]))
                    if data["digest"] != expected:
                        mark("fault", "content")
                        bad |= data["read"] <= drain
                    else:
                        copies += 1
                        if copies > 1:
                            mark("fault", "duplicate")
                        if data["read"] <= drain and first is None:
                            first = data["read"]
                elif kind == "receiver":
                    require(role == "v0" and role not in commits, kind)
                    commits[role] = data
                elif kind == "path":
                    if data["peer"] != 47802 or data["opened"] and not data["selected"]:
                        mark("fault", "route or suppression")
                elif kind == "terminal":
                    if data["transport"] in ("reset", "disconnect", "eof"):
                        mark("service")
                    elif data["crash"]:
                        mark("fault")
                    elif data["exit"] != 0:
                        mark("gap")
                elif kind == "tick":
                    if at-data["due"] > 150000:
                        mark("service")
                elif kind == "report":
                    index, read = data["index"], data["read"]
                    if index != len(reports) or read > at or read < t0+g(index) or reports and at < reports[-1]:
                        mark("fault", "report order")
                    if at > t0+g(index+3):
                        mark("service", "missed first availability")
                    reports.append(at)
                elif kind == "freeze":
                    decisions.append((at, data))
                elif kind == "credit":
                    credit = Credit(integer(data["grant"]))
                elif kind == "open":
                    if not credit or data["index"] is None:
                        mark("gap", "credit history")
                    else:
                        credit.event(at, data["op"], data["index"], data["max"], data["member"], data["poll"])
                        if data["op"] == "refused":
                            mark("service", "credit wait")
                elif kind == "capacity":
                    if data["before"] is None:
                        mark("gap")
                    elif data["limit"] != LIMITS["references"] or data["before"]+data["size"] <= data["limit"]:
                        mark("fault", "false full")
                elif kind == "proxy":
                    if data["rate"] != data["planned"] or data["drop"] != (data["queued"]+data["size"] > 85000):
                        mark("fault")
                    if data["drop"]:
                        mark("service")
                elif kind == "host":
                    if data["rss"] > LIMITS["rss_B"] or data["output"] > LIMITS["output_B"] or data["late_join"] > 0:
                        mark("fault")
                    stop |= data["stop"]
                    if data["stop"] and not data["cause"]:
                        mark("gap", "stop cause")
                elif kind == "schedule":
                    if not data["generated"] and not data["terminal"]:
                        mark("fault", "skipped")
                elif kind == "socket":
                    if data["drops"] or data["sent"] != data["read"]+data["post"]:
                        mark("fault")
                    if data["cut"] is None:
                        mark("gap")
                elif kind == "timer":
                    if not data["idle"] and data["slip"] > 20000:
                        mark("fault")
                elif kind == "telemetry":
                    if data["cwnd"] is None:
                        mark("required", "cwnd")
                    if data["hist"] is None:
                        mark("optional", "histogram")
                elif kind == "handoff":
                    integer(data["bytes"])
                else:
                    mark("gap", "schema")
            except (KeyError, TypeError, ValueError, IndexError):
                mark("fault" if kind in ("credit", "open") and credit else "gap", "malformed "+kind)
    if entry is None:
        issues.add("launcher", None, "gap", "release")
    if entry is True and setup:
        issues.add("launcher", None, "fault", "unready")
    if entry is not False:
        for role, kind in (("relay", "freeze"), ("relay", "installed"), ("relay", "telemetry")):
            if (role, kind) not in seen:
                issues.add(role, None, "gap" if kind != "telemetry" else "required", kind)
    for at, row in decisions:
        try:
            i = integer(row["index"], 0, 419)
            cutoff = t0+g(i)
            eligible = [j for j, commit in enumerate(reports) if j+3 <= i and commit <= cutoff]
            winner = eligible[-1] if eligible and i-eligible[-1] <= 6 else None
            late = at > cutoff+150000
            if at <= cutoff or row["cutoff"] != cutoff or row["winner"] != winner or row["closed"] != late:
                issues.add("relay", at, "fault", "snapshot")
            if late or eligible and i-eligible[-1] > 6:
                issues.add("relay", at, "service", "late or stale")
        except (KeyError, TypeError, ValueError):
            issues.add("relay", at, "gap", "snapshot")
    if credit:
        try:
            credit.finish()
        except ValueError:
            issues.add("relay", None, "fault", "credit balance")
    rx = commits.get("v0", {})
    seal = proof.get("v0", {})
    through = seal.get("through", -1)
    terminal = rx.get("terminal")
    absent = (rx.get("session") == session and rx.get("clock") is True and
              not covered and rx.get("reads") == received == validated == rx.get("validations")
              and rx.get("readers") == rx.get("pending") == 0 and
              (through >= drain or type(terminal) is int and terminal <= through and rx.get("irreversible") is True))
    if entry is False and not early and not received:
        focus_label = "na"
    elif first is not None and seal and first <= through:
        focus_label = "valid"
    elif absent:
        focus_label = "invalid" if bad else "absent"
        if not bad:
            issues.add("v0", drain, "service", "missing")
    else:
        focus_label = "unknown"
        issues.add("v0", drain, "gap", "absence")
    if entry is not False and not absent:
        issues.add("v0", drain, "gap", "receiver coverage")
    if stop and entry is False:
        setup = False
    return issues.decide(entry, attempt, focus_label, setup, lifecycle)


def pairing(plan, inventory):
    first = {}
    deviations = []
    for key, attempt, verdict in inventory:
        if key in first:
            deviations.append((key, attempt))
        elif verdict != "SETUP_RETRY":
            first[key] = verdict
    complete, missing = [], {}
    for pair in plan:
        reasons = {key: first.get(key, "missing") for key in pair if first.get(key) not in ("CLEAN", "OUTCOME")}
        if reasons:
            missing[pair] = reasons
        else:
            complete.append(pair)
    return dict(planned=len(plan), complete=complete, missing=missing, deviations=deviations,
                summary=not missing and not deviations)


REQUIRED = {
    "direct": {f"v{v}_{path}" for v in range(3) for path in ("join", "tick", "suppression", "isolation")},
    "pressure": {"reverse", "saturation", "exercise", "qualified", "telemetry"},
    "prerequisites": {"fixtures", "controls", "negative", "lifecycle", "isolation", "resources", "preflight"},
    "step": {"path", "edges", "reverse", "offered", "telemetry", "sealed"},
}


def progress(slot, gate, bits, pending=()):
    if slot in ("qual1", "qual2"):
        if gate == "pass":
            return "pressure", "pending" if pending else "review"
        return ("qual2", "review") if slot == "qual1" else ("stop", "hold")
    if gate == "wait":
        return "retry", "open"
    if gate == "hold":
        return "stop", "hold"
    require(gate in ("pass", "pending"), "local")
    exercised = REQUIRED[slot] <= bits.keys() and all(v is True for v in bits.values())
    if slot in ("direct", "prerequisites") and not exercised:
        return "stop", "pending"
    return {"prerequisites": "direct", "direct": "qualify", "pressure": "step", "step": "finish"}[slot], (
        "review" if gate == "pass" and exercised and not pending else "pending")


def lifecycle_isolation(first, second):
    """Match the two independently replayed lifecycle attempts in §7.1."""
    if len(first)!=2 or len(second)!=2:
        return set()
    (sa,a),(sb,b)=first,second
    for summary,n in (first,second):
        if (n is None or n.ctx.kind!="lifecycle" or n.ctx.profile!="direct"
                or summary.get("run")!=n.ctx.run or summary.get("entry") is not True
                or n.faults or n.gaps or len(n.seals)!=5):
            return set()
    if a.ctx.run==b.ctx.run or sa["series"]!=sb["series"] or a.ctx.t0_us>=b.ctx.t0_us:
        return set()
    # A. Three independent reverse streams and shared provenance, including the tail.
    for c in (1,2,3):
        if not all("commit" in a.marks.get((c,66,0,j),{}) for j in (0,1,29)):
            return set()
        if not any(k[:2]==(c,0) and "validated" in m for k,m in a.marks.items()):
            return set()
    clones=defaultdict(set)
    for (c,alias,i,j),m in a.marks.items():
        if c and 0<alias<66 and "validated" in m and "gen" in m:
            up=a.marks.get((0,alias+1,i,j),{})
            if "validated" in up and m["gen"]==up.get("gen"):
                clones[alias,i].add(c)
    if not any(len(v)>=2 for v in clones.values()) or set().union(*clones.values())!={1,2,3}:
        return set()
    # B. A partial first i3 upload and a pre-prefix v1 disconnect must both be observed.
    e=b.evidence
    if set(e.disconnect)!={1}:
        return set()
    cut=e.disconnect[1]
    k=next((key for key in b.objects if key[0]==0 and key[2]==3),None)
    if (not k or k[:3] not in e.holds or k[:3] not in e.visible or
            max(e.holds[k[:3]],e.visible[k[:3]])>=b.marks.get(k,{}).get("read",0)):
        return set()
    candidates=[(m["opened"],key) for key,m in b.marks.items() if key[0]==2 and 0<key[1]<66
                and key[2]>=4 and "opened" in m and m.get("admit") is not None]
    if not candidates:
        return set()
    opened,key=min(candidates)
    if opened>cut or "committed" in b.marks[key] or any(p[0]=="Prefix" for p in e.physical.get(key,[])):
        return set()
    if any(k[0]==0 and "offered" not in b.marks.get(k,{}) for k in b.objects):
        return set()
    for c in (1,3):
        if not (b.marks.get((c,0,0,89),{}).get("validated",0)>cut
                and b.marks.get((c,66,0,29),{}).get("commit",0)>cut
                and any(k[0]==c and 0<k[1]<66 and k[2]>key[2] and m.get("validated",0)>cut
                        for k,m in b.marks.items())):
            return set()
    return {0,1,2}


def exercise_bits(state,inventory,issues):
    if state.ctx.kind!="pressure" and state.ctx.profile=="direct":
        return state.paths()
    link=inventory.get("link",{})
    telemetry=not state.diagnostics and all(reason!="telemetry grid" for _,_,_,reason in issues.rows)
    reverse=any(k[:2]==(1,66) and "first_app" in m for k,m in state.marks.items())
    if state.ctx.kind=="pressure":
        saturated=any(sec>=2 and (w["stats"]["proxy"] or w["stats"]["transport"])
                      for sec,w in inventory.get("windows",{}).items())
        # Offline evidence cannot assert that qualification was run.
        return dict(exercise=inventory.get("exercise",False),telemetry=telemetry,reverse=reverse,
                    saturation=saturated,qualified=False)
    paths={(k[0],state.objects[k]["kind"]) for k,m in state.marks.items() if k in state.objects and "first_app" in m}
    return dict(reverse=reverse,edges=link.get("edges")==2,telemetry=telemetry,
                offered=all("offered" in state.marks.get(k,{}) or k in state.evidence.unable
                            for k in state.objects if k[0]==0 or k[1]==66 or state.marks.get(k,{}).get("admit") is not None),
                path=all((c,kind) in paths for c in (1,2,3) for kind in ("tick","visual","report")),
                sealed=len(state.seals)==5 and all(tag in state.evidence.socket for tag in state.tags))


def attempt(prepared, pin, *, lifecycle=()):
    """Inventory a native attempt, including aborts without any role journal."""
    from i1.common import decode
    from i1.launch import Interlock, publication, load
    from i1.native import Native
    from i1.plan import read_master
    from i1.schema import ports
    ctx = prepared.context
    issues = Issues()
    lock = Interlock(ctx, pin)
    entry = publication(lock, issues)
    retryable = False
    state = None
    number = 1
    inventory = dict(run=ctx.run, kind=ctx.kind, profile=ctx.profile)
    try:
        master = read_master(prepared, pin)
        number = master["attempt"]
        inventory.update(slot=master["slot"], series=master["series"], attempt=number)
        state = Native(ctx, decode(prepared.documents["opportunities.json"]))
    except (OSError, KeyError, TypeError, IndexError, ValueError):
        issues.add("launcher", None, "gap", "private inventory")
    from i1.launch_audit import audit
    retryable = audit(lock,issues,entry,inventory)
    if state is not None:
        for role in ports(ctx.kind, ctx.profile):
            if role == "proxy":
                continue
            path = ctx.directory/role
            if entry is not False or path.exists():
                state.load(path, role)
        if entry is False:
            if (ctx.directory/"proxy").exists():
                try:
                    def observe(row):
                        if row[2]=="socket" and (row[4]["drops"] or row[4]["truncated"]):
                            issues.add("proxy",row[1],"fault","socket")
                    proxy_seal=replay(ctx.directory/"proxy",ctx.run,"proxy",observe)
                    if any(proxy_seal["balances"].values()):
                        issues.add("proxy",None,"fault","proxy leak")
                except (OSError,KeyError,ValueError,TypeError,IndexError):
                    issues.add("proxy",None,"gap","pre-entry proxy evidence")
            if state.evidence.generated or any(any(stage in v for stage in ("offered", "opened", "read", "validated")) for v in state.marks.values()):
                issues.add("media", None, "fault", "media before release")
        else:
            from i1.reductions import link_inventory
            inventory["link"] = link_inventory(ctx, issues)
            state.evidence.proxy=inventory["link"]
            try:
                state.reconcile()
            except (KeyError, TypeError, ValueError, IndexError):
                issues.add("media", None, "gap", "incomplete reconciliation")
            required = {(role, conn) for conn in range(4) if ctx.kind != "pressure" or conn == 1
                        for role in ("relay", state.role(conn))}
            for tag in required:
                if tag not in state.identities:
                    issues.add(tag, None, "gap", "connection")
                if tag not in state.snap_times:
                    issues.add(tag, None, "required", "sampler")
            state.evidence.work(issues)
            if ctx.kind=="pressure":
                try:
                    windows,exercise=state.evidence.pressure(inventory["link"])
                    inventory.update(windows=windows,exercise=exercise)
                    inventory["pressure_label"]="observed" if exercise else "offered load, saturation or exposure unverified"
                except (ValueError,IndexError,KeyError,TypeError):
                    issues.add("relay",None,"gap","pressure writer history")
            for credit in state.credit.values():
                if credit.stalls:
                    issues.add("transport", None, "service", "credit stall")
            counts = defaultdict(int)
            rows=list(state.materialize())
            for row in rows:
                key = row["key"]
                for horizon in ("deadline","O", "D"):
                    counts[(key[0], horizon, row[horizon])] += 1

            from i1.native import summarize
            from i1.reductions import fallback
            inventory["series_summary"]=summarize(rows,ctx.t0_us,len(state.ledger["pictures"])//(1 if ctx.kind=="pressure" else 3))
            inventory["accounting"]=[dict(role=tag[0],connection=tag[1],**record)
                for tag,record in state.evidence.settlement.watermarks.items()]
            if ctx.kind=="smoke":
                from i1.timing import derive,startup
                from i1.score import picture,tick
                try:
                    timing=derive(state,master,rows)
                    inventory["timing"]=timing
                    for counts_v in timing["counts"]:
                        if not counts_v["joined"] or not counts_v["compared"]:
                            issues.add(counts_v["viewer"],None,"required","timing joins")
                    journal=state.score_input(master,decode(prepared.documents["truth.json"]))
                    scores=[picture(journal,p) for p in journal.pictures]
                    inventory.update(pictures=scores,ticks=[tick(journal,k) for k in journal.ticks])
                    inventory["fallback"]=[fallback(v,state.ledger["pictures"],rows,state.snapshots,
                        {s["index"]:s for s in scores if s["viewer"]==v},
                        startup(state,v,inventory["link"])) for v in range(3)]
                except (ValueError,IndexError,TypeError,KeyError):
                    issues.add("relay",None,"gap","incomplete timing or true-view score")
            if lifecycle and len(lifecycle)==2:
                state.evidence.isolation=lifecycle_isolation(*lifecycle)
            inventory.update(opportunities=len(state.objects), paths=exercise_bits(state,inventory,issues),
                             counts=[(*key, value) for key, value in counts.items()])
        for scope, at, reason in state.terminal:
            issues.add(scope, at, "service", reason)
        for scope, at, reason in state.diagnostics:
            issues.add(scope, at, "required", reason)
        for gap in state.gaps:
            issues.add(gap[0], None, "gap", gap[-1])
        for scope, _, reason in state.faults:
            issues.add(scope, None, "fault", reason)
    inventory.update(issues.decide(entry, number, "na", retryable, ctx.kind == "lifecycle"))
    inventory["entry_label"]={True:"yes",False:"no",None:"unknown"}[entry]
    return inventory, state
