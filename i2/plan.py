"""Private I2 input construction. No launch, release, policy or transport here."""
from dataclasses import dataclass
from pathlib import Path
import fcntl
import os
import random
import struct
from types import MappingProxyType, SimpleNamespace

from i1 import plan as original
from i1.common import (CLASSES, CLOCK, RUN, decode, digest, encode, integer, now, require)
from i1.schema import Reporter, TRANSPORT, limits, ports, table
from i2 import order, pins, schema as c


def paths(root, speed):
    """Generate all five walks continuously, including in unobserved segments."""
    require(type(speed) is c.Speed, "speed")
    spec = next(w for w in c.WALKS if w.speed == speed)
    streams = order.seeds(root)
    rng = {int(s): random.Random(int(n)) for s, n in streams.items()}
    states = [rng[160].randrange(3)]
    for _ in range(1, spec.samples//spec.segment_pictures):
        a, b = rng[160].randrange(100), rng[160].randrange(2)
        states.append((states[-1] + (1+b if a >= spec.retention_percent else 0)) % 3)

    walks, turns = {}, {}
    for s in (0, 1, 2, 170, 171):
        r = rng[s]
        x, path, starts = r.randrange(16), [], []
        while len(path) < spec.samples:
            path.extend([x] * r.randint(spec.dwell_min, spec.dwell_max))
            sign = r.choice((-1, 1))
            if len(path) < spec.retained:
                starts.append([len(path), sign])
            for _ in range(spec.steps):
                x = (x+sign) % 16
                path.append(x)
        walks[s], turns[str(s)] = path[:spec.samples], starts

    shifts = [rng[180].randrange(-1, 2) for _ in range(3)]
    masks, changes, overlap = [], [], []
    for v in range(3):
        series = []
        for i in range(spec.samples):
            y, x = walks[171][i]+shifts[v], walks[v][i]
            choices = ((y, y-1, y+1), (x, x-1, x+1), (walks[170][i], x, x+1, x-1))
            tiles = dict.fromkeys(t % 16 for t in choices[states[i//spec.segment_pictures]])
            mask = sum(1 << t for t in list(tiles)[:3])
            require(mask.bit_count() == 3, "raw mask")
            series.append(mask)
        kept = series[:spec.retained]
        masks.append(kept)
        changes.append(sum(a != b for a, b in zip(kept, kept[1:])))
        overlap.append(sum((a & b).bit_count() for a, b in zip(kept, kept[1:])))
    pair_overlap = {f"{a}-{b}": sum((x & y).bit_count() for x, y in zip(masks[a], masks[b]))
                    for a, b in ((0, 1), (0, 2), (1, 2))}
    outputs = {**walks, 160: states, 180: shifts}
    return dict(root_decimal=str(root), seeds=streams, speed=speed, masks=masks,
                stream_sha256={str(s): digest(encode(outputs[s])) for s in outputs},
                masks_le16=[digest(struct.pack("<420H", *m)) for m in masks],
                turn_starts_and_signs=turns, mask_changes=changes,
                consecutive_overlap_tiles=overlap, pair_overlap_tiles=pair_overlap)


def workload(slot):
    """Private truth only. No I1 root is available to concurrent or comparison slots."""
    if slot.fixture == c.Fixture.COMPARISON:
        return order.phases()[slot.block-1], paths(order.root(slot.block), slot.speed)
    if slot.fixture == c.Fixture.CONCURRENT:
        return 0, paths(order.READY, c.Speed.V1)
    require(slot in order.MEDIA_READINESS, "not a media slot")
    phase, masks, hashes = original.truth()
    count = setup(slot).pictures
    return phase, dict(root_decimal=str(original.ROOT),
                       seeds={s: str(n) for s, n in original.SEEDS.items()}, outputs=hashes,
                       masks=[m[:count] for m in masks[:setup(slot).publish_oks]])


def setup(slot):
    return c.expectations(slot.fixture, slot.arm)


def _kind(slot):
    return {30: "lifecycle", 120: "pressure", 420: "smoke"}[setup(slot).pictures]


def topology(slot):
    return ports(_kind(slot), "step" if slot.profile else "direct")


def ledger(slot, rows, phase, t0_us=0):
    """One catalogue and clone references. t0=0 normalizes the preflight across arms."""
    ctx = SimpleNamespace(kind=_kind(slot), t0_us=t0_us, run=None)
    items = original.opportunities(ctx, rows, phase)
    source = items["source"]
    pressure = slot.fixture == c.Fixture.PRESSURE
    return dict(schema=c.VERSION, t0_us=t0_us, phase=phase,
                origin="relay" if pressure else "shared", catalogue=source,
                clones=items["clones"], pictures=items["pictures"],
                ticks=items["ticks"], reports=items["reports"])


def scheduled(slot, items):
    """Expand the sealed normalized ledger to W1A Scheduled records, including all suffixes."""
    slot_id, t0 = slot.stable_id, items["t0_us"]

    def record(o, viewer):
        tier = o["tier"] if o["kind"] == "visual" else None
        key = c.OpportunityKey(slot_id, viewer, o["kind"], o["index"], tier)
        due = o["schedule_us"]
        schedule = c.Schedule(key, t0, o["pts_us"], due, o["event"], due+150_000)
        return c.Scheduled(schedule, o.get("app_B", 0), o.get("occupied"))

    if slot.fixture != c.Fixture.PRESSURE:
        for obj in items["catalogue"]:
            yield record(obj, None)
    for clone in items["clones"]:
        yield record(items["catalogue"][clone["source_id"]], clone["viewer"])
    for name in ("pictures", "reports"):
        for obj in items[name]:
            yield record(obj, obj["viewer"])


@dataclass(frozen=True)
class Context:
    slot: c.Slot
    run: str
    launch_us: int
    directory: Path

    def __post_init__(self):
        require(type(self.slot) is c.Slot and setup(self.slot).pictures, "media context")
        require(RUN.fullmatch(self.run) and self.directory.name == self.run and
                self.directory.is_absolute() and ".." not in self.directory.parts, "attempt path")
        integer(self.launch_us, 0, 2**64-1-45_000_000)

    @property
    def timeline(self):
        t0 = self.launch_us + 20_000_000
        end = t0 + setup(self.slot).pictures * 1_000_000 // 30
        return c.Timeline(self.slot.fixture, self.launch_us, t0, end+700_000, end+3_000_000)


def projection(ctx, role, rows=None, phase=None, masks=None):
    """Transport configuration. Only Reporter receives the detached private sequence."""
    slot, run = ctx.slot, ctx.run
    binding = setup(slot)
    addresses = topology(slot)
    require(role in addresses, "role")
    pressure = slot.fixture == c.Fixture.PRESSURE
    doc = dict(schema=c.VERSION, kind=slot.fixture, run=run, role=role, clock=CLOCK,
               t0_us=ctx.timeline.t0_us, profile=slot.profile, ports=addresses,
               limits=dict(limits(_kind(slot)), identities=16384, control_tasks=c.Definitions().tasks_per_session),
               release_path=str(ctx.directory/"release.json"), log_dir=str(ctx.directory/role))
    if role == "proxy":
        service = next(s for s in c.SERVICES if s.profile == slot.profile)
        doc.update(service=service.as_dict(), client=addresses["v0"], server=addresses["relay"])
    else:
        n = binding.pictures
        doc.update(pictures=n, ticks=3*n, filler=19, media_namespace=f"i2/{run}/media",
                   report_namespace=f"i2/{run}/reports",
                   transport=dict(TRANSPORT, max_request_id=binding.exclusive_max_request_id))
        if pressure:
            doc.update(reports=n, first_visual=30, tiles=5, payload_B=16384)
        else:
            doc.update(phase=integer(phase, 0, 14), table_sha256=table(rows), rows=rows)
        reports = {f"v{b.viewer}": b.report_id for b in binding.bindings if b.report_id is not None}
        if role == "relay":
            doc["peers"] = {
                f"127.0.0.1:{addresses['proxy'] if k == 'v0' and slot.profile else port}": k
                for k, port in addresses.items() if k not in ("relay", "proxy")}
            doc["report_ids"] = reports
            if not pressure:
                doc.update(classes=CLASSES, policy=slot.arm, h=1, max_age_frames=6, join_us=150000)
        else:
            doc["peer"] = addresses["proxy" if role == "v0" and slot.profile else "relay"]
        if role in reports:
            require(type(masks) is list and len(masks) == n and
                    all(integer(m, 0, 65535).bit_count() == 3 for m in masks), "report masks")
            doc.update(viewer=int(role[1]), report_id=reports[role], report_masks=masks,
                       dynamic=reports[role] == 18)
    doc["config_id"] = digest(encode(doc))
    raw = encode(doc)
    require(len(raw) <= 65536, "projection size")
    return raw


def parse_role(raw, ctx, role, expected_hash):
    require(len(raw) <= 65536 and digest(raw) == expected_hash, "projection digest or size")
    doc = decode(raw)
    require(type(doc) is dict and raw == projection(ctx, role, doc.get("rows"),
            doc.get("phase"), doc.get("report_masks")), "version or fields")
    reporter = None
    doc.pop("config_id")
    if "report_masks" in doc:
        reporter = Reporter(doc["viewer"], tuple(doc.pop("report_masks")))
    return doc, reporter


def read_role(ctx, role, expected_hash, fd):
    start = now()
    with os.fdopen(fd, "rb") as f:
        opened = now()
        raw = f.read(65537)
        read = now()
    config, reporter = parse_role(raw, ctx, role, expected_hash)
    return config, reporter, dict(count=1, bytes=len(raw), start_us=start, open_us=opened-start,
                                  read_us=read-opened, parse_us=now()-read)


@dataclass(frozen=True)
class Prepared:
    context: Context
    attempt: c.Attempt
    documents: MappingProxyType

    def role_fd(self, role):
        require(role in topology(self.context.slot), "role")
        raw = self.documents[role+".json"]
        fd = os.memfd_create("i2-input", os.MFD_CLOEXEC | os.MFD_ALLOW_SEALING)
        try:
            require(os.write(fd, raw) == len(raw), "short input")
            os.lseek(fd, 0, os.SEEK_SET)
            fcntl.fcntl(fd, fcntl.F_ADD_SEALS, fcntl.F_SEAL_SEAL | fcntl.F_SEAL_GROW |
                        fcntl.F_SEAL_SHRINK | fcntl.F_SEAL_WRITE)
            return fd
        except BaseException:
            os.close(fd)
            raise

    def archive_after_exit(self, root):
        directory = root/self.context.run
        directory.mkdir(mode=0o700)
        for name, raw in self.documents.items():
            with (directory/name).open("xb") as f:
                f.write(raw)
            (directory/name).chmod(0o400)


def prepare(ctx, number, preflight_sha256, build_sha256, argv):
    """Caller supplies independent reviewed hashes. The private master never goes to a role."""
    slot = ctx.slot
    integer(number, 1, 1 if setup(slot).pictures == 30 else 3)
    require(type(argv) is list and all(type(s) is str for s in argv), "command")
    for value in (preflight_sha256, build_sha256):
        require(type(value) is str and len(value) == 64 and
                all(ch in "0123456789abcdef" for ch in value), "pin form")
    fixed = pins.inputs()
    rows = original.read_table()
    phase, truth = workload(slot)
    docs = {"opportunities.json": encode(ledger(slot, rows, phase, ctx.timeline.t0_us)),
            "truth.json": encode(truth)}
    for role in topology(slot):
        own = truth["masks"][int(role[1])] if role.startswith("v") else None
        docs[role+".json"] = projection(ctx, role, rows, phase, own)
    master = dict(schema=c.VERSION, series=order.TASK, slot=slot.as_dict(), slot_id=slot.stable_id,
                  number=number, run=ctx.run, timeline=ctx.timeline.as_dict(), clock=CLOCK,
                  phase=phase, root_decimal=truth["root_decimal"], seeds=truth["seeds"],
                  ports=topology(slot), limits=dict(limits(_kind(slot)), identities=16384, control_tasks=c.Definitions().tasks_per_session),
                  expectations=setup(slot).as_dict(), argv=argv, inputs=fixed,
                  preflight_sha256=preflight_sha256, build_sha256=build_sha256,
                  hashes={name: digest(raw) for name, raw in docs.items()})
    docs["master.json"] = encode(master)
    attempt = c.Attempt(slot, number, ctx.run, digest(docs["master.json"]))
    return Prepared(ctx, attempt, MappingProxyType(docs))


def verify(prepared, preflight_sha256, build_sha256, argv):
    expected = prepare(prepared.context, prepared.attempt.number, preflight_sha256, build_sha256, argv)
    require(expected == prepared, "manifest or projection drift")
    return decode(prepared.documents["master.json"])
