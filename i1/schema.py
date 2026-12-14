"""Closed role schemas, with report input detached at the one read boundary."""
from dataclasses import dataclass
import os
from pathlib import Path

from i1.common import (CLASSES, CLOCK, RUN, SCHEMA, decode, digest, encode,
                       integer, now, require)

KIND = {"smoke": (420, ("direct", "step")), "lifecycle": (30, ("direct",)),
        "pressure": (120, ("step",))}
TRANSPORT = dict(protocol="moqt-16", path="/", mapping="moqt-v2", client="BBR",
                 listener="Cubic", publisher=dict(tick=0, report=0, visual=1),
                 priority=dict(tick=255, report=255, visual=254, control=2147483647),
                 subscriber_priority=128, max_request_id=100, delivery_timeout=None,
                 handoff_limit=None, idle_us=10_000_000, keepalive_us=4_000_000,
                 mtu_discovery=False, uni=16384, bidi=16384)
MIB = 1 << 20
LIMITS = dict(roles_B=65536, pictures_waiting=5, references=160, waiting_B=2*MIB,
              payload_B=262144, picture_B=262144, store_objects=13076, store_B=96*MIB,
              history=2048, ticks=1260, reports=420, ticks_B=524288, reports_B=32768,
              visual_jobs=11816, logical_B=96*MIB, incoming=16384, outgoing=16384,
              control_tasks=256, identities=512, relay_rows=2097152, client_rows=1048576,
              launcher_rows=65536, proxy_datagrams=1048576, proxy_edges=1048576,
              record_B=2048, shard_rows=65536, queue_rows=32768, queue_B=64*MIB,
              reserve_B=MIB, propagation_packets=16384, propagation_B=16*MIB,
              workers=2, proxy_loops=1, sample_us=100000, transport_sample_us=10000,
              rss_B=4096*MIB, output_B=12288*MIB, free_B=13312*MIB, memory_B=4096*MIB,
              ready_us=18000000, release_from_us=18500000, release_to_us=19000000,
              observe_us=19750000, lead_us=20000000)


def limits(kind):
    duration = KIND[kind][0] * 1_000_000 // 30
    return dict(LIMITS, duration_us=duration, close_us=duration+450000,
                O_us=duration+700000, D_us=duration+3000000, join_us=duration+5000000,
                watchdog_us=duration+7000000, stop_us=duration+9000000, reap_us=duration+11000000)


def ports(kind, profile):
    require(kind in KIND and profile in KIND[kind][1], "kind/profile")
    names = ["relay", "v0"] if kind == "pressure" else ["relay", "shared", "v0", "v1", "v2"]
    if profile == "step":
        names.append("proxy")
    return {k: 47800 + ("relay", "shared", "v0", "v1", "v2", "proxy").index(k) for k in names}


@dataclass(frozen=True)
class Context:
    kind: str
    profile: str
    run: str
    t0_us: int
    directory: Path

    def __post_init__(self):
        require(RUN.fullmatch(self.run) and self.directory.name == self.run
                and self.directory.is_absolute() and ".." not in self.directory.parts, "attempt")
        integer(self.t0_us, LIMITS["lead_us"], 2**64-1-25000000)
        ports(self.kind, self.profile)


@dataclass(frozen=True)
class Media:
    config: dict


@dataclass(frozen=True)
class Relay(Media):
    pass


@dataclass(frozen=True)
class Reporter:
    viewer: int
    masks: tuple[int, ...]


@dataclass(frozen=True)
class Proxy:
    config: dict


def table(rows):
    require(type(rows) is list and len(rows) == 15, "cycle")
    for row in rows:
        require(type(row) is list and len(row) == 16, "tiles")
        total = 0
        for pair in row:
            require(type(pair) is list and len(pair) == 2, "size,points")
            size, points = [integer(x, 0, 2**32-1) for x in pair]
            require((size == points == 0) or (size >= 2 and points > 0), "tile")
            if size:
                require((size+1)//2 <= LIMITS["payload_B"], "payload length")
                total += size + 64
        require(0 < total <= LIMITS["picture_B"], "picture length")
    return digest(encode(rows))


def projection(ctx, role, rows=None, phase=None, masks=None):
    kind, profile = ctx.kind, ctx.profile
    addresses = ports(kind, profile)
    require(role in addresses, "role")
    count = KIND[kind][0]
    out = dict(schema=SCHEMA, kind=kind, run=ctx.run, role=role, t0_us=ctx.t0_us,
               profile=profile, clock=CLOCK, ports=addresses, limits=limits(kind),
               release_path=str(ctx.directory/"release.json"), log_dir=str(ctx.directory/role))
    if role == "proxy":
        out.update(delay_us=10000, bucket_B=4096, queue_B=85000,
                   initial_bps=13600000 if kind == "pressure" else 66000000,
                   steps=[] if kind == "pressure" else [[3000000,13600000],[9000000,66000000]])
    else:
        out.update(pictures=count, ticks=3*count, filler=19, transport=TRANSPORT)
        if kind == "pressure":
            out.update(reports=count, first_visual=30, tiles=5, payload_B=16384)
        else:
            out.update(phase=integer(phase, 0, 14), table_sha256=table(rows), rows=rows)
        if role == "relay":
            if kind != "pressure":
                out.update(classes=list(CLASSES), policy="FILTER-L1", h=1,
                           max_age_frames=6, join_us=150000)
            out["peers"] = {
                f"127.0.0.1:{addresses['proxy'] if key == 'v0' and profile == 'step' else port}": key
                for key, port in addresses.items() if key not in ("relay", "proxy")}
            out["bindings"] = {
                key: dict(namespace=f"i1/{ctx.run}/reports", track=f"view.{key}",
                          alias=66, group=0, subgroup=0, streams=1, records=count, record_B=32)
                for key in addresses if key.startswith("v")}
        if role.startswith("v"):
            require(type(masks) is list and len(masks) == count and all(
                integer(mask, 0, 65535).bit_count() == 3 for mask in masks), "raw masks")
            out.update(viewer=int(role[1]), report_masks=masks)
    out["config_id"] = digest(encode(out))
    require(len(encode(out)) <= 65536, "projection size")
    return out


def parse_role(raw, ctx, role, expected_hash):
    require(len(raw) <= 65536 and digest(raw) == expected_hash, "role size or digest")
    doc = decode(raw)
    require(type(doc) is dict, "role object")
    expected = projection(ctx, role, doc.get("rows"), doc.get("phase"), doc.get("report_masks"))
    require(raw == encode(expected), "role fields or version")
    report = None
    if "report_masks" in doc:
        report = Reporter(doc["viewer"], tuple(doc.pop("report_masks")))
    cls = {"relay": Relay, "proxy": Proxy}.get(role, Media)
    return cls(doc), report


def read_role(ctx, role, expected_hash, fd):
    """Consume the one inherited input, close it before exposing parsed state."""
    require(role in ports(ctx.kind, ctx.profile), "role")
    start = now()
    with os.fdopen(fd, "rb") as f:
        opened = now()
        raw = f.read(65537)
        read = now()
    media, reporter = parse_role(raw, ctx, role, expected_hash)
    return media, reporter, dict(count=1, bytes=len(raw), start_us=start, open_us=opened-start,
                                 read_us=read-opened, parse_us=now()-read)
