"""Fixed, exploratory workload. No payload paths or recorded traces."""
import csv
from hashlib import sha256
from pathlib import Path
from link import OUT, WORK, SECONDS, SLOW_PORT
import struct

ROOT = Path("/home/yjlee/바탕화면/Skew")
CSV = ROOT / "analysis_workspace/20261130_draco_tile_cost/impl/objects.csv"
CSV_HASH = "9457dc406af5092a8113a45c346206136711a3c45c101619b2cde6725b7c4a7b"
HEADER = struct.Struct("<BBHIQIQI")
SEED = 19
FRAMES = 30 * SECONDS
CYCLE = [(60, 1, 5), (160, 15, 22), (180, 14, 20), (200, 51, 64), (220, 21, 59)]
TIER = {"tick": 0, "pc.base": 0, "pc.a": 1, "pc.b": 2}
DEFAULT_RANGE = (47800, 47804)
PUBLISHER_HORIZON_US = (SECONDS+1)*1_000_000
# Distinct values expose a silently shared or default policy.
BUDGET = {"shared": (350, 64000), "v0": (180, 24000),
          "v1": (230, 32000), "v2": (280, 40000)}
EXPIRE = 7
HORIZON_US = SECONDS*1_000_000 + 700_000


def require(condition, reason):
    if not condition:
        raise ValueError(reason)


def digest(path):
    return sha256(path.read_bytes()).hexdigest()


def sizes():
    require(digest(CSV) == CSV_HASH, "unrecognized size table")
    table = {}
    with CSV.open() as source:
        for row in csv.DictReader(source):
            if row["variant"] == "q10" and row["partition"] in ("coarse", "D64"):
                key = int(row["frame"]), row["partition"], int(row["tile_id"])
                require(key not in table and row["q"] == "10", "ambiguous q10 row")
                table[key] = int(row["payload_bytes"])
    return table


def assignment(n, allocation):
    require(n in (1, 3) and allocation in ("fixed", "swap"), "unsupported allocation")
    a, b = ("pc.a", "pc.b") if allocation == "fixed" else ("pc.b", "pc.a")
    tracks = {"v0": ["tick", "pc.base", a]}
    if n == 3:
        # The writer and common viewer keep stable ordering in either arm.
        tracks.update(v1=["tick", "pc.base", b], v2=list(TIER))
    return {"shared": [t for t in TIER if any(t in names for names in tracks.values())], **tracks}


def port_map(n, bounds=DEFAULT_RANGE, explicit=None):
    roles = ["relay", *assignment(n, "fixed")]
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
    require(fault in (None, "expiry", "late_open", "reset_up", "reset_down"), "unknown fault")
    require(cc in ("bbr", "cubic") and path in ("bind", "prebuilt"), "invalid relay")
    require(not fault or (controls and n == 1), "fault requires positive N=1")
    require(arm in ("a","b","c") and controls == (arm == "c"), "policy")
    require(ports == roles and SLOW_PORT not in ports.values(), "pinned ports")
    require(not qlog and path == "bind" and fault is None and allocation == "fixed", "configuration")
    table = sizes()
    tracks = assignment(n, allocation)
    policies = {}
    for viewer, names in tracks.items():
        ms, limit = BUDGET[viewer]
        policies[viewer] = dict(tracks=names, timeout_ms=ms, limit_bytes=limit,
                                expire_base=EXPIRE if fault == "expiry" and viewer == "v0" else None,
                                late_open_base=EXPIRE if fault == "late_open" and viewer == "v0" else None,
                                reset_base=EXPIRE if (fault, viewer) in
                                (("reset_up", "shared"), ("reset_down", "v0")) else None)
    rows = []

    def add(track, seq, size, event, source=None, tile=None, partition=None):
        tick = track == "tick"
        pts = seq * 1_000_000 // (90 if tick else 30)
        for viewer, names in tracks.items():
            if track in names and not tick:
                require(0 < size + HEADER.size <= BUDGET[viewer][1], "oversize visual")
        rows.append(dict(track=track, seq=seq, tier=TIER[track], event=event,
                         pts_us=pts, ref_us=t0_us + pts, size=size, source=source,
                         partition=partition, tile=tile, group=0 if tick else seq,
                         subgroup=0, object=seq if tick else 0))

    for i in range(FRAMES):
        source, left, right = CYCLE[i % len(CYCLE)]
        require(left != right and table[source, "D64", left] == table[source, "D64", right],
                "optional bytes differ")
        for j in range(3*i, 3*i + 3):
            samples = (j+1)*8000//90 - j*8000//90
            add("tick", j, samples*2, i+1 if j == 3*i else 0)
        for name, partition, tile in (("pc.base", "coarse", 0), ("pc.a", "D64", left),
                                      ("pc.b", "D64", right)):
            if name in tracks["shared"]:
                add(name, i, table[source, partition, tile], i+1, source, tile, partition)
    rows.sort(key=lambda row: row["pts_us"])
    ledger = {v: [i for i, row in enumerate(rows) if row["track"] in names]
              for v, names in tracks.items()}
    return dict(run=run, seed=SEED, t0_us=t0_us, clock="CLOCK_MONOTONIC", n=n, allocation=allocation,
                cc=cc, controls=controls, fault=fault, path=path, qlog=qlog, ports=ports,
                arm=arm, relay_mapping="legacy-v1" if arm == "b" else "moqt-v2",
                extra_seconds=SECONDS-1, slow_bind_port=SLOW_PORT,
                table_sha256=CSV_HASH, policies=policies, objects=rows, ledger=ledger)
