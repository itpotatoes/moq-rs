"""Private, deterministic I1 planner. Nothing in this module is a policy input."""
import csv
from dataclasses import dataclass
import fcntl
import os
from types import MappingProxyType
import io
import json
import random
import struct
from decimal import Decimal

from i1.common import (CLASSES, CLOCK, SCHEMA, decode, digest, encode, g, integer, layers,
                       occupancy, reject, require, tick_event, tick_size, u, unique)
from i1.pins import DATA, checked, verify
from i1.schema import Context, KIND, LIMITS, limits, ports, projection, table

ROOT = int.from_bytes(b"MV/I1/20261214/task_a5c8d05c4e45/v1", "big") * 10000
SEEDS = {str(s): 1000*ROOT+s for s in (0, 1, 2, 160, 170, 171, 180, 181)}
FRAMES = range(0, 300, 20)


def read_table():
    reader = csv.DictReader(io.StringIO(checked(DATA/"objects.csv").decode()))
    numbers = json.loads(checked(DATA/"key_numbers.json"), parse_float=Decimal,
                         parse_constant=reject, object_pairs_hook=unique)
    return build_table(reader, numbers)


def build_table(reader, numbers):
    entries = {}
    for rec in reader:
        frame, part = int(rec["frame"]), rec["partition"]
        if (rec["variant"] != "q10" or rec["q"] != "10" or frame not in FRAMES
                or part not in ("whole", "G16")):
            continue
        t = integer(int(rec["tile_id"]), 0, 15 if part == "G16" else 0)
        key = frame, part, t
        require(key not in entries, "duplicate row")
        entries[key] = [integer(int(rec["payload_bytes"]), 2), integer(int(rec["points"]), 1)]
    rows = []
    for f in FRAMES:
        require((f, "whole", 0) in entries, "missing whole")
        row = [entries.get((f, "G16", t), [0, 0]) for t in range(16)]
        require(sum(p for _, p in row) == entries[f, "whole", 0][1], "point sum")
        rows.append(row)
    require(sum(occupancy(row).bit_count() for row in rows) == 211 and
            all(any(row[t][0] for row in rows) for t in range(16)), "occupancy")
    for name, total in (("whole", 2474904), ("G16", 3239169)):
        require(sum(b for (_, part, _), (b, _) in entries.items() if part == name)
                == total == 15*numbers[f"size|{name}|q10|F15|bytes"], "size sum")
    table(rows)
    return rows


def synthetic(n=420):
    length = n+12
    streams = {int(s): random.Random(seed) for s, seed in SEEDS.items()}
    rng = streams[160]
    state = rng.randrange(3)
    states = [state]
    for _ in range(1, (length+5)//6):
        a, b = rng.randrange(100), rng.randrange(2)
        if a >= 80:
            state = (state+1+b) % 3
        states.append(state)

    def walk(r):
        x, path = r.randrange(16), []
        while len(path) < length:
            path.extend([x]*r.randint(6, 24))
            d = r.choice((-1, 1))
            for _ in range(3):
                x = (x+d) % 16
                path.append(x)
        return path[:length]

    personal = [walk(streams[v]) for v in range(3)]
    common, cluster = walk(streams[170]), walk(streams[171])
    shifts = [streams[180].randrange(-1, 2) for _ in range(3)]
    masks = [[], [], []]
    for i in range(length):
        for v in range(3):
            c, x = cluster[i]+shifts[v], personal[v][i]
            tiles = ((c, c-1, c+1), (x, x-1, x+1), (common[i], x, x+1, x-1))[states[i//6]]
            mask = sum(1 << t for t in list(dict.fromkeys(t % 16 for t in tiles))[:3])
            require(mask.bit_count() == 3, "mask")
            masks[v].append(mask)
    outputs = (*personal, states, common, cluster, shifts)
    phase = streams[181].randrange(15)
    hashes = {str(s): digest(encode(x)) for s, x in zip(
        (0, 1, 2, 160, 170, 171, 180, 181), (*outputs, phase), strict=True)}
    return phase, masks, hashes


def truth():
    phase, masks, hashes = synthetic()
    short_phase, prefix, _ = synthetic(216)
    require(phase == short_phase and [m[:228] for m in masks] == prefix, "228 prefix")
    masks = [m[:420] for m in masks]
    hashes["masks_le16"] = [digest(struct.pack("<420H", *m)) for m in masks]
    return phase, masks, hashes


def opportunities(ctx, rows, phase):
    """Normalized ledger. Clone rows reference the one source object by ordinal."""
    pressure = ctx.kind == "pressure"
    count = KIND[ctx.kind][0]
    viewers = range(1 if pressure else 3)
    ledger = {k: [] for k in ("pictures", "ticks", "reports", "source", "clones")}

    def offer(obj):
        ordinal = len(ledger["source"])
        ledger["source"].append(obj)
        for v in viewers:
            clone = dict(viewer=v, viewer_class=CLASSES[v], source_id=ordinal)
            ledger["clones"].append(clone)
            if obj["kind"] == "tick":
                ledger["ticks"].append(dict(clone, **obj))

    for j in range(3*count):
        offer(dict(kind="tick", index=j, tier=0, pts_us=u(j), event=tick_event(j),
                   schedule_us=ctx.t0_us+u(j), track="tick", group=0, subgroup=0,
                   object=j, app_B=tick_size(j), dependency=None))
    for i in range(count):
        row_index = (phase+i) % 15
        row = rows[row_index]
        if pressure:
            row_index = None
            row = [[32768, 0] if i >= 30 and t < 5 else [0, 0] for t in range(16)]
        instant = dict(index=i, pts_us=g(i), event=i+1, schedule_us=ctx.t0_us+g(i))
        picture = dict(**instant, row=row_index, occupied=occupancy(row))
        for v in viewers:
            target = dict(viewer=v, viewer_class=CLASSES[v])
            ledger["pictures"].append(dict(**picture, **target, kind="picture"))
            ledger["reports"].append(dict(**instant, **target, kind="report", app_B=32,
                                         track=f"view.v{v}", group=0, subgroup=0, object=i))
        for t, layer, size, points in layers(0 if pressure else i, row):
            offer(dict(**picture, kind="visual", tile=t, layer=layer, points=points,
                       app_B=size+32, tier=1+2*t+int(layer == "enh"), group=i,
                       subgroup=0, object=0, track=f"pc.t{t}.{layer}",
                       dependency=None if layer == "base" else f"b{t:x}"))
    total = sum(o["app_B"] for o in ledger["source"])
    require(len(ledger["source"]) <= LIMITS["store_objects"] and total <= LIMITS["store_B"],
            "media store")
    return dict(schema=SCHEMA, run=ctx.run, kind=ctx.kind, **ledger)


def private(ctx, series, slot, attempt, argv, build, hashes, phase, outputs):
    require(isinstance(series, str) and series and isinstance(slot, str) and slot, "identity")
    functional = (series,slot) == ("I1-LITE","functional")
    integer(attempt, 1, 1 if ctx.kind == "lifecycle" and not functional else 3)
    require(type(argv) is list and all(type(x) is str for x in argv), "argv")
    return dict(schema=SCHEMA, kind=ctx.kind, series=series, slot=slot, attempt=attempt,
                run=ctx.run, t0_us=ctx.t0_us, profile=ctx.profile, clock=CLOCK, phase=phase,
                ports=ports(ctx.kind, ctx.profile), limits=limits(ctx.kind), argv=argv,
                root_decimal=str(ROOT), streams=SEEDS, outputs=outputs, hashes=hashes, build=build)


@dataclass(frozen=True)
class Prepared:
    """Launcher-only canonical bytes. Never pass this object to a role.

    There is no shared config tree. Give a child only its own descriptor,
    context and digest. Same-UID processes are trusted (no OS sandbox).
    """
    context: Context
    documents: MappingProxyType

    def role_fd(self, role):
        require(role in ports(self.context.kind, self.context.profile), "role")
        fd = os.memfd_create("i1-input", os.MFD_CLOEXEC | os.MFD_ALLOW_SEALING)
        try:
            raw = self.documents[role+".json"]
            require(os.write(fd, raw) == len(raw), "short role input")
            os.lseek(fd, 0, os.SEEK_SET)
            fcntl.fcntl(fd, fcntl.F_ADD_SEALS, fcntl.F_SEAL_WRITE | fcntl.F_SEAL_GROW |
                        fcntl.F_SEAL_SHRINK | fcntl.F_SEAL_SEAL)
            return fd
        except BaseException:
            os.close(fd)
            raise

    def archive_after_exit(self, root):
        """Offline only, after every role has exited. Use a separate evidence root."""
        directory = root/self.context.run
        directory.mkdir(mode=0o700)
        for name, raw in self.documents.items():
            with (directory/name).open("xb") as f:
                f.write(raw)
            (directory/name).chmod(0o400)


def create(root, number, start_us, series, slot, attempt, argv, kind="smoke", profile="direct"):
    build = verify()
    rows = read_table()
    phase, masks, outputs = truth()
    run = f"{integer(number):016x}"
    ctx = Context(kind, profile, run, integer(start_us)+LIMITS["lead_us"], root/run)
    ctx.directory.mkdir(mode=0o700)
    count = KIND[kind][0]
    hashes, documents = {}, {}

    def write(name, obj):
        raw = encode(obj)
        require(name not in documents, "duplicate document")
        documents[name] = raw
        hashes[name] = digest(raw)

    offers = opportunities(ctx, rows, phase)
    write("opportunities.json", offers)
    write("truth.json", dict(schema=SCHEMA, run=run, kind=kind,
                             masks=[m[:count] for m in masks[:1 if kind == "pressure" else 3]]))
    for role in ports(kind, profile):
        own = masks[int(role[1])][:count] if role.startswith("v") else None
        write(role+".json", projection(ctx, role, rows, phase, own))
    master = private(ctx, series, slot, attempt, argv, build, dict(hashes), phase, outputs)
    write("master.json", master)
    return Prepared(ctx, MappingProxyType(documents)), hashes["master.json"]


def read_master(attempt, pin):
    ctx = attempt.context
    raw = attempt.documents["master.json"]
    require(digest(raw) == pin, "master digest")
    doc = decode(raw)
    phase, _, outputs = truth()
    files = [r+".json" for r in ports(ctx.kind, ctx.profile)] + ["opportunities.json", "truth.json"]
    hashes = {name: digest(attempt.documents[name]) for name in files}
    expected = private(ctx, doc["series"], doc["slot"], doc["attempt"], doc["argv"],
                       verify(), hashes, phase, outputs)
    require(raw == encode(expected), "private schema or pin")
    return doc
