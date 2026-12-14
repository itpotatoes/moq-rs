"""Independent launch and safety checks. Preserve hard evidence even with a broken chain."""
from i1.common import integer, require
from i1.launch import load
from i1.schema import limits
from i1.records import replay

BAD = (OSError, TypeError, KeyError, IndexError, ValueError)
ORDINARY = {"bind","handshake","readiness","setup"}


def audit(lock, issues, entry, inventory):
    ctx = lock.ctx
    rows, seal, summary = [], {}, {}
    def issue(reason, at=None, severity="gap"):
        issues.add("launcher", at, severity, reason)
    try:
        seal = replay(lock.path/"launcher", ctx.run, "launcher", rows.append)
    except BAD:
        issue("launcher continuity")
    try:
        summary = load(lock.path/"attempt.json")
        require(isinstance(summary,dict), "attempt")
    except BAD:
        summary = {}
        issue("attempt summary")
    limits_ = limits(ctx.kind)
    start = ctx.t0_us-limits_["lead_us"]
    finish = ctx.t0_us+limits_["reap_us"]
    begun, exits, stops, samples, active, usage = [], {}, [], set(), {}, set()
    last = start
    pids=set()
    child_rss={}
    first={}
    for _, at, kind, scope, data in rows:
        # A malformed neighbour or missing sampler field cannot hide a measured breach.
        for field in ("rss_B", "output_B"):
            value = data.get(field)
            if type(value) is int and value > limits_[field]:
                issue(field+" limit", at, "fault")
        if at > finish or at < last:
            issue("launcher clock or reap deadline",at,"fault")
        last = at
        try:
            require(scope=="launcher", "scope")
            if kind=="begin":
                begun.append((at,data["manifest"]))
            elif kind=="spawn":
                role = data["role"]
                if role not in lock.roles or role in active or role in exits or at>ctx.t0_us-2000000:
                    issue("child identity",at,"fault")
                active[role] = integer(data["pid"],1)
                if active[role] in pids:
                    issue("duplicate process",at,"fault")
                pids.add(active[role])
                first[role]=at
            elif kind=="exit":
                role = data["role"]
                require(role in active, "unmatched exit")
                del active[role]
                require(type(data["status"]) is int and type(data.get("forced",False)) is bool,"exit status")
                if entry is False and (data["status"]<0 or data.get("forced")):
                    issue("abnormal exit",at)
                exits[role] = (at,data["status"])
                if data["status"] and not data.get("forced") and entry is not False:
                    issue("unclassified exit",at)
                if not data.get("forced"):
                    integer(data["rss_B"])
                    integer(data["cpu_us"])
            elif kind=="usage":
                integer(data["rss_B"])
                integer(data["cpu_us"])
                require(data["role"] in active and (at,data["role"]) not in usage,"process identity")
                usage.add((at,data["role"]))
                child_rss[at]=child_rss.get(at,0)+data["rss_B"]
                if child_rss[at]>limits_["rss_B"]:
                    issue("aggregate RSS limit",at,"fault")
            elif kind=="sample":
                for field in ("slip","cpu_us","rss_B","load_milli","output_B"):
                    integer(data[field])
                slot = at-data["slip"]
                require(slot not in samples and (slot-start)%100000==0 and 0<=data["slip"]<100000,"sample grid")
                require(all((at,r) in usage for r in active),"process coverage")
                if data["rss_B"]<child_rss.get(at,0):
                    issue("aggregate RSS contradiction",at,"fault")
                samples.add(slot)
            elif kind=="publish":
                if set(active)!=set(lock.roles):
                    issue("publication child inventory",at)
                for role in active:
                    if not first[role]<=load(lock.path/(role+".ready"))["at"]<=at:
                        issue("readiness before child",at,"fault")
            elif kind=="stop":
                stops.append(data["error"])
            elif kind=="watchdog" and (not stops or entry is False):
                issue("watchdog",at,"fault")
        except BAD:
            issue("incomplete "+kind,at)
    if begun != [(start, lock.meta["manifest"])] or not samples or not set(range(start,last-99999,100000)) <= samples:
        issue("begin or safety coverage")
    if active or seal.get("balances",{}).get("children") != 0 or set(exits)!=set(lock.roles):
        issue("child inventory")
    if seal.get("through",0)<last:
        issue("launcher settlement")
    if summary.get("unjoined"):
        issue("unjoined children",None,"fault")
    expected = dict(run=ctx.run, unjoined=0, published=entry, withheld=None if entry is None else not entry,
                    launcher_chain=seal.get("chain"), **{k:inventory.get(k) for k in ("slot","series","attempt")})
    for key, value in expected.items():
        if key not in summary or value is None:
            issue("missing "+key)
        elif type(summary[key]) is not type(value) or summary[key]!=value:
            issue("contradictory "+key,None,"fault")
    failure = summary.get("failure")
    if "failure" not in summary or stops != ([failure] if failure else []):
        issue("stop evidence")
    if entry is False:
        if not isinstance(failure,str) or failure not in ORDINARY:
            issue("unproved setup")
        for role in exits:
            try:
                end = load(lock.path/(role+".closed"))
                require(end["run"]==ctx.run and end["role"]==role and first[role]<=integer(end["at"])<=exits[role][0]
                        and end["released"] is False and integer(end["generated"])==0,"closed generator")
                if end["cause"] != failure:
                    issue("unproved setup cause")
            except BAD:
                issue("generator inventory "+role)
        return isinstance(failure,str) and failure in ORDINARY and stops==[failure] and set(exits)==set(lock.roles) and not active
    if entry and failure:
        issue("entered stop")
    return False
