"""A6 static subscription sets. Only q10 sizes and points, never payload or traces."""
from design import (CSV_HASH, SEED, CYCLE, PHASE, TIER, CREDITS, PLAN, digest, require, sizes, parts, tick_bytes)
from link import OUT, WORK, SECONDS, SLOW_PORT, LOCK
import struct

HEADER = struct.Struct("<BBHIQIQI")
FRAMES = 30 * SECONDS
DEFAULT_RANGE = (47800, 47804)
PUBLISHER_HORIZON_US = (SECONDS+1)*1_000_000
# A5 schema placeholders only. Controls must stay off and every forward is audited.
BUDGET = {"shared": (350, 64000), "v0": (180, 24000),
          "v1": (230, 32000), "v2": (280, 40000)}
EXPIRE = 7
HORIZON_US = SECONDS*1_000_000 + 700_000


def assignment(n, arm):
    require(n in (1, 3) and arm in LOCK["tracks"], "unsupported allocation")
    tracks={"v0":LOCK["tracks"][arm]}
    if n==3:
        tracks.update(v1=LOCK["tracks"]["T"],v2=LOCK["tracks"]["T"])
    return {"shared":[t for t in TIER if any(t in names for names in tracks.values())], **tracks}


def port_map(n, bounds=DEFAULT_RANGE, explicit=None):
    roles = ["relay", *assignment(n, "W")]
    if explicit is None:
        lo, hi = bounds
        require(1 <= lo <= hi <= 65535 and hi-lo+1 >= len(roles), "invalid port range")
        explicit = range(lo, lo+len(roles))
    require(len(explicit) == len(set(explicit)) == len(roles) and
            all(type(p) is int and 1 <= p <= 65535 for p in explicit), "invalid role ports")
    return dict(zip(roles, explicit))


def make_plan(run, t0_us, n, allocation, cc, controls, fault, path, qlog, ports, arm):
    roles = port_map(n)
    if ports is None:
        ports = roles
    require(ports == port_map(n, explicit=[ports[k] for k in roles]), "wrong peer list")
    require(cc=="cubic" and controls is False and arm in LOCK["tracks"], "policy")
    require(any((run,n,arm)==(r["run"],r["n"],r["arm"]) for r in LOCK["order"]), "unscheduled")
    require(ports == roles and SLOW_PORT not in ports.values(), "pinned ports")
    require(not qlog and path == "bind" and fault is None and allocation == "fixed", "configuration")
    table = sizes()
    tracks = assignment(n, arm)
    policies = {}
    for viewer, names in tracks.items():
        ms, limit = BUDGET[viewer]
        policies[viewer] = dict(tracks=names, timeout_ms=ms, limit_bytes=limit,
                                expire_base=EXPIRE if fault == "expiry" and viewer == "v0" else None,
                                late_open_base=EXPIRE if fault == "late_open" and viewer == "v0" else None,
                                reset_base=EXPIRE if (fault, viewer) in
                                (("reset_up", "shared"), ("reset_down", "v0")) else None)
    rows = []

    def add(track, seq, size, event, source=None, tile=None, partition=None, points=None):
        tick = track == "tick"
        pts = seq * 1_000_000 // (90 if tick else 30)
        require(0<size<=262144, "visual or tick size")
        rows.append(dict(track=track, seq=seq, tier=TIER[track], event=event,
                         pts_us=pts, ref_us=t0_us + pts, size=size, source=source,
                         points=points, partition=partition, tile=tile, group=0 if tick else seq,
                         subgroup=0, object=seq if tick else 0))

    for i in range(FRAMES):
        source=CYCLE[(i+PHASE)%len(CYCLE)]
        for j in range(3*i,3*i+3):
            add("tick", j, tick_bytes(j), i+1 if j==3*i else 0)
        for name,tile,b,p in parts(table[source]):
            if name in tracks["shared"]:
                add(name,i,b,i+1,source,None if tile==-1 else tile,"whole" if tile==-1 else "G16",p)
    rows.sort(key=lambda row: row["pts_us"])
    ledger = {v: [i for i, row in enumerate(rows) if row["track"] in names]
              for v, names in tracks.items()}
    for v in tracks:
        if v=="shared":
            continue
        expected=LOCK["rates"][arm if v=="v0" else "T"]["app_Bps"]*SECONDS
        require(sum(rows[i]["size"]+32 for i in ledger[v])==expected,"offer differs")
    return dict(run=run, design_sha256=digest(PLAN), view=LOCK["view"], credits=CREDITS, seed=SEED, t0_us=t0_us, clock="CLOCK_MONOTONIC", n=n, allocation=allocation,
                cc=cc, controls=controls, fault=fault, path=path, qlog=qlog, ports=ports,
                arm=arm, relay_mapping="moqt-v2",
                extra_seconds=SECONDS-1, slow_bind_port=SLOW_PORT,
                table_sha256=CSV_HASH, policies=policies, objects=rows, ledger=ledger)
