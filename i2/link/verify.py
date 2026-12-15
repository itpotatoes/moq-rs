"""Read sealed native evidence without invoking the emulator or trusting a stage verdict."""
from bisect import bisect_right
from dataclasses import dataclass
from hashlib import sha256
import re

from i1.common import decode, digest, encode, integer, require
from i2 import schema as c
from .protocol import (BUCKET, DELAY, DRAIN, READBACK, REQUEST, SIDES, STAGES,
                       WALL, WINDOWS, file_sha, offers, settings)
from .replay import Trace, replay

SHARD = 65_536


def read(path):
    raw = path.read_bytes()
    value = decode(raw)
    require(encode(value) == raw, "noncanonical "+path.name)
    return value


def inventory(path):
    """Retain partial files too. W8 binds each result to its reviewed inventory."""
    require(path.is_dir() and not path.is_symlink(), "stage path")
    result = {}
    for f in sorted(path.iterdir()):
        require(f.is_file() and not f.is_symlink(), "stage file")
        result[f.name] = file_sha(f)
    return result


def rows(path, name, n, hashes):
    """W4 stores externally tagged, lossless Rust rows in ordered native shards."""
    integer(n, 0, 2 << 20)
    for shard in range((n+SHARD-1)//SHARD):
        key = f"{name}.{shard:04d}"
        h = sha256()
        with (path/key).open("rb") as f:
            for _ in range(min(n-shard*SHARD, SHARD)):
                raw = f.readline(257)
                require(0 < len(raw) <= 256 and raw.endswith(b"\n"), "missing or oversized native row")
                h.update(raw)
                yield decode(raw)
            require(not f.read(1), "extra native row")
        require(h.hexdigest() == hashes[key], "shard digest")


def socket_fence(arm, final, port, start, end):
    require(set(arm) == {"port", "requested", "readback", "overflow", "inode", "drops", "at"},
            "socket arm fields")
    for val in (*arm.values(), *final):
        integer(val)
    require((arm["port"], arm["requested"], arm["readback"], arm["overflow"]) ==
            (port, REQUEST, READBACK, 1), "socket readback")
    inode, drops, stop = final
    require(inode == arm["inode"] > 0 and drops == arm["drops"] == 0, "kernel drops or reuse")
    require(arm["at"] <= start <= end <= stop, "socket interval")
    return inode


def light(delays):
    require(len(delays) == 30 and min(delays) >= DELAY and max(delays) <= 13_000
            and sum(d <= 11_000 for d in delays) >= 29, "light delay")


def window(target, sink, offered, busy):
    # Two seconds per interval. Keep the non-integral high input bound exact.
    require(97*target <= 400*sink <= 103*target, "sink rate")
    require(400*offered >= 105*target, "saturated input")
    require(busy >= 1_900_000, "saturated busy")


def saturation(trace, received):
    plan, edges = trace.plan, trace.edges
    require(trace.totals[0]["drop"] and all(q > 0 for _, _, q in edges), "saturation backlog")
    results = []
    for offset in WINDOWS:
        left = plan["t0"]+offset
        right = left+2_000_000
        target = plan["rate"]
        for when, new in plan["edges"]:
            if when <= left:
                target = new
        sink = sum(n for _, _, n, t in received if left <= t < right)
        offered = sum(n for t, _, _, n, _ in trace.inputs if left <= t < right)
        busy = 0
        prev, q = trace.start, 0
        for at, after in trace.queue:
            if q:
                busy += max(0, min(at, right)-max(prev, left))
            if at >= right:
                break
            prev, q = at, after
        window(target, sink, offered, busy)
        results.append(dict(start=left, target=target, sink_bps=4*sink, input_B=offered, busy_us=busy))
    return results


def preload(trace):
    mark, limit = trace.plan["t0"]+500_000, trace.plan["limit"]
    require(trace.totals[0]["drop"] and limit-1000 < trace.peak <= limit, "preload peak")
    require(all(n == BUCKET and not drop for _, _, _, n, drop in trace.inputs[:2])
            and trace.inputs[-1][0] < mark, "preload arrivals")
    backlog = next((q for at, q in reversed(trace.queue) if at < mark), 0)
    first = next((t for t, _, _ in trace.services if t >= mark), None)
    require(backlog and first is not None and first-mark <= 5000, "preload restart")
    return dict(backlog=backlog, first_service_us=first-mark)


def peak(trace):
    down = trace.totals[0]
    require(down["input"] == 6120 and down["send"] > 0, "peak delivery")
    if trace.plan["profile"] == c.Profile.PRESSURE:
        require(down["drop"] > 0 and 83_800 <= trace.peak <= 85_000, "pressure peak")


def endpoint_rows(source, key):
    for row in source:
        require(type(row) is dict and set(row) == {key} and type(row[key]) is list, "endpoint row")
        for v in row[key]:
            integer(v)
        yield row[key]


def pacing(trace, tx, rx):
    """Prove distinct groups without a new scheduler jitter threshold.

    A late return alone says nothing about when a datagram left the socket.
    Either TX return or observed ingress can prove an offer preceded the
    next scheduled group. Preserve unresolved intervals for review.
    """
    stage = trace.plan["stage"]
    worst = max(start-due for _, _, _, start, _, due in tx)
    evidence = dict(max_tx_lateness_us=worst)
    if stage == "saturated":
        # The continuous train has its own three integrated load witnesses.
        return evidence
    receipts = {packet: t for t, _, packet, _, _ in trace.inputs}
    delivered = {packet: t for packet, _, _, t in rx}
    groups = []
    for i, (packet, _, _, start, end, due) in enumerate(tx):
        if i+1 < len(tx) and tx[i+1][5] == due:
            continue
        groups.append([due, start, end])
        if i+1 < len(tx):
            boundary = tx[i+1][5]
            if stage in ("light", "preload") and delivered[packet] > tx[i+1][3]:
                trace.faults.append(("probe not isolated", packet))
        elif stage == "peak":
            boundary = trace.plan["t0"]+1_000_000
        else:
            continue
        if start >= boundary:
            trace.faults.append(("missed offer group", packet))
        elif min(end, receipts[packet]) >= boundary:
            trace.pending.append(("offer boundary", packet))
    return dict(evidence, groups=groups)


def rx_identity(tx, packet, side, n, at, previous, through):
    require(0 < packet <= len(tx) and (packet, side, n) == tx[packet-1][:3]
            and previous <= at <= through, "RX identity")


def traffic(trace, tx_rows, rx_rows, through, emit=None):
    """RX can precede post-send. Verify the marker, retained order and service+delay."""
    plan = trace.plan
    profile, stage, t0 = plan["profile"], plan["stage"], plan["t0"]
    tx, rx = [], []
    previous = t0
    for ident, (offer, row) in enumerate(zip(offers(profile, stage), endpoint_rows(tx_rows, "tx"), strict=True), 1):
        offset, side, size = offer
        packet, src, n, due, start, end = row
        require((packet, src, n, due) == (ident, side, size, t0+offset)
                and max(due, previous) <= start <= end <= trace.end, "TX plan")
        previous = end
        tx.append((ident, side, size, start, end, due))
        if emit:
            emit(start, c.Datagram(profile, stage, SIDES[side], ident, "tx", size, 0, 0, None, None, None, None))
    require(trace.end >= previous+DRAIN and through >= trace.end, "short drain")
    previous = t0
    ends = [row[4] for row in tx]
    for packet, side, n, at in endpoint_rows(rx_rows, "rx"):
        rx_identity(tx, packet, side, n, at, previous, through)
        # A single endpoint worker executes every TX and RX. Equality
        # within the same clock tick is possible on either boundary.
        next_tx = bisect_right(ends, at)
        require(next_tx == len(tx) or at <= tx[next_tx][3], "RX during endpoint TX")
        rx.append((packet, side, n, at))
        previous = at
        if emit:
            emit(at, c.Datagram(profile, stage, SIDES[side], packet, "rx", n, 0, 0, None, None, None, None))
    result = {}
    for i, name in enumerate(SIDES):
        source = (x for x in tx if x[1] == i)
        observed = (x for x in trace.inputs if x[1] == i)
        for (ident, _, size, at, _, _), (receipt, _, packet, n, _) in zip(source, observed, strict=True):
            require((ident, size) == (packet, n) and at <= receipt, "ingress identity")
        kept = (x for x in trace.sent if x[1] == i)
        sink = (x for x in rx if x[1] == i)
        delays = []
        for (_, _, ident, size, due, decision), (packet, _, n, at) in zip(kept, sink, strict=True):
            require((ident, size) == (packet, n) and at >= due, "egress identity/propagation")
            require(at >= decision, "RX before send decision")
            delays.append(at-tx[packet-1][3])
        if stage == "light":
            light(delays)
            result[name+"_us"] = delays
    result.update(pacing(trace, tx, rx))
    if stage == "saturated":
        result["windows"] = saturation(trace, rx)
    elif stage == "preload":
        result.update(preload(trace))
    elif stage == "peak":
        peak(trace)
    return result


@dataclass
class Stage:
    trace: Trace
    checks: dict
    inodes: tuple
    process: str
    stopped: int
    first_arm: int

    def summary(self):
        t = self.trace
        return dict(first_arm=self.first_arm, start=t.start, t0=t.plan["t0"], end=t.end, stopped=self.stopped,
                    process=self.process, inodes=list(self.inodes), counts=t.counts,
                    peak=t.peak, propagation=t.high_water, edges=t.edges, totals=t.totals,
                    timing=list(t.timing()), faults=t.faults, pending=t.pending,
                    rates=list(t.rates()), checks=self.checks)


def verify_stage(path, attempt, stage, pin, hashes, emit=None):
    """Verify against an externally frozen Attempt, protocol digest and raw file manifest."""
    require(hashes and inventory(path) == hashes, "artifact integrity")
    body = (path/"capture").read_bytes()
    require(digest(body) == hashes["capture"], "capture digest")
    return _stage(path, attempt, stage, pin, hashes, body, emit)


def verify_output(path, attempt, stage, pin, capture):
    """Validate the reaped UDP output before publishing the sole capture file."""
    hashes = inventory(path)
    require("capture" not in hashes and "settings" in hashes and stage in STAGES, "UDP output files")
    body = encode(capture)
    return _stage(path, attempt, stage, pin, dict(hashes, capture=digest(body)), body, None)


def _stage(path, attempt, stage, pin, hashes, body, emit):
    profile = attempt.slot.profile
    udp = attempt.slot.fixture is c.Fixture.UDP
    require((udp and stage in STAGES) or (stage == "media" and attempt.slot.fixture in
            (c.Fixture.PRESSURE, c.Fixture.CONCURRENT, c.Fixture.COMPARISON)), "attempt type")
    capture = decode(body)
    require(encode(capture) == body, "noncanonical capture")
    require(set(capture) == {"header", "pin", "start", "stop", "process", "sockets", "rows",
                             "lost", "truncated", "eagain", "exit", "through"}, "capture fields")
    header = c.Header.for_attempt(attempt, "proxy."+stage)
    require(encode(capture["header"]) == header.dumps() and capture["pin"] == pin
            and re.fullmatch("[a-f0-9]{64}", pin), "stage binding")
    require(re.fullmatch("[a-f0-9]{16}", capture["process"]), "process generation")
    for key in ("lost", "truncated", "exit"):
        require(integer(capture[key]) == 0, "closure fault "+key)
    require(capture["eagain"] is True, "missing cutoff")
    start, stop, through = (integer(capture[key]) for key in ("start", "stop", "through"))
    raw = (path/"settings").read_bytes()
    plan = decode(raw)
    t0 = plan["t0"]
    require(encode(plan) == encode(settings(profile, stage, t0)) and digest(raw) == hashes["settings"],
            "stage settings")
    require(start < t0 <= through <= stop <= start+WALL, "stage clock")
    counts = capture["rows"]
    require(set(counts) == {"proxy", "tx", "rx"} and integer(counts["proxy"], 1), "journal counts")
    allowed = {"capture", "settings"}
    for key, n in counts.items():
        integer(n, 0, 2 << 20 if key == "proxy" else 70_000)
        allowed.update(f"{key}.{s:04d}" for s in range((n+SHARD-1)//SHARD))
    require(set(hashes) == allowed, "file set")
    trace = replay(profile, stage, t0, start, rows(path, "proxy", counts["proxy"], hashes), emit)
    require(trace.end <= through, "seal time")
    if udp:
        checks = traffic(trace, rows(path, "tx", counts["tx"], hashes),
                         rows(path, "rx", counts["rx"], hashes), through, emit)
    else:
        require(not counts["tx"] and not counts["rx"], "media endpoint duplication")
        require(trace.end >= t0+(7_000_000 if profile == c.Profile.PRESSURE else 17_000_000), "D coverage")
        checks = {}
    inodes = []
    for port, (arm, final) in zip(plan["ports"] if udp else plan["ports"][2:], capture["sockets"], strict=True):
        inode = socket_fence(arm, final, port, start, trace.end)
        require(inode not in inodes and final[2] <= stop and (port == plan["ports"][2] or final[2] >= through),
                "socket overlap")
        inodes.append(inode)
    return Stage(trace, checks, tuple(inodes), capture["process"], stop,
                 min(arm["at"] for arm, _ in capture["sockets"]))
