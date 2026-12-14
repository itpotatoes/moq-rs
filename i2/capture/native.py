"""Bridge the compact meter envelope to typed capture evidence.

Feed verified native rows in attempted order. Keep each socket, role and
session separate. A final bad batch is fatal to this proof even if an earlier
fence happened to be clean. Other sessions remain independently auditable.
"""
from dataclasses import dataclass
from hashlib import sha256

from i1.common import digest, encode, integer, require
from i2 import schema as c
from . import transport as tx, telemetry as tm
from .prefixes import Prefixes


@dataclass(frozen=True)
class Reading:
    evidence: c.Sample
    actual: int
    fence: bool
    branches: tuple
    ranges: tuple
    cumulative: tuple
    delta: tuple
    stats: dict
    writers: tuple
    previous_order: int
    order: int
    count: int

    def verify(self, inventory):
        """Use lock-prefix Inventory for tied sample/branch timestamps."""
        cursor = inventory if isinstance(inventory, Prefixes) else None
        prefix = self.order, self.count
        expected = [[0, 0, 0] for _ in range(3)]
        if cursor is not None:
            inventory = cursor.inv
            cursor.advance(self)
        require(self.evidence.valid, "invalid meter batch")
        for p in inventory.polls.values() if cursor is None else cursor.polls:
            if self.previous_order < p.start.seq < self.order and p.stage in ("Prefix", "Framing", "Application"):
                require(p.end_us <= self.actual, "poll after sample")
                triple = expected[("visual", "tick", "report").index(p.work.logical.media)]
                triple[0] += int(p.accepted_B > 0)
                triple[1] += int(p.result == "pending")
                triple[2] += p.accepted_B
        require(tuple(map(tuple, expected)) == self.writers, "writer interval")
        if cursor is None:
            credit = tx.credit(inventory.rows[:self.count], inventory.server, inventory.opens, False,
                               inventory.infrastructure, prefix=True)
        else:
            peak, refused = cursor.credit[self.count]
            credit = dict(peak=peak, refused=refused)
        require(tuple(self.stats["a6"][4:]) == (credit["peak"], credit["refused"]), "peak/refusal")
        pending, known = [], []
        for media, summary in zip(("visual", "tick", "report"), self.stats["pending"], strict=True):
            if cursor is None:
                totals, spans, _ = inventory.snapshot(self.actual, media, prefix)
            else:
                totals, spans = cursor.pending(media)
            known.extend(spans)
            w, u, r = (totals[k] for k in ("writer", "unsent", "retry"))
            require(tuple(map(integer, summary)) == (w, u, r, w+u+r, totals["jobs"]),
                    "pending summary")
            pending.append(w+u+r)
        require(sorted(known) == sorted(self.ranges), "pending ranges")
        return tm.Batch(self.evidence.scheduled_us, self.actual, pending[0], self.branches,
                        self.cumulative, self.delta, fence=self.fence, valid=self.evidence.valid)


def causes(rows):
    sums = [0]*7
    for _, _, tag, _, _, _, mask, _ in rows:
        if tag == 5:
            integer(mask, 1, 31)
            for bit in range(5):
                sums[bit] += (mask >> bit) & 1
            sums[5] += int(mask.bit_count() > 1)
            sums[6] += 1
    return tuple(sums)


@dataclass(frozen=True)
class Disposal:
    ref: c.Ref
    at: int
    rows: tuple
    udp: tuple
    after_D_sha256: str


class MeterLog:
    """Parse a single endpoint's records, including its post-runtime tail."""
    def __init__(self, session, role, drain, *, infrastructure=(), cancellations=None):
        self.session, self.role, self.drain = session, role, integer(drain)
        self.infrastructure, self.cancellations = tuple(infrastructure), cancellations
        self.rows, self.readings = [], []
        self.end_summary = None
        self.chunks, self.ranges, self.tail = [], [], []
        self.observer = self.actual = self.counter = self.stats = self.disposal = None
        self.prior = (0,)*16
        self.failed = False
        self.seen = 0
        self.retired = {}
        self.polls, self.offers = {}, {}
        self.monitor_start = self.monitor_end = None

    def put(self, seq, stamp, kind, x):
        """Feed only this link's rows plus all process-wide tails/disposals."""
        require(not self.failed, "prior capture error")
        self.failed = True
        require(integer(seq) > self.seen, "native row order")
        self.seen = seq
        ref = c.Ref(self.role, seq)
        if kind == "i2_disposals":
            require(self.disposal and self.end_summary is None and x["ok"] is True and
                    integer(x["overflow"]) == 0 and integer(x["expected"], 1, 4) == integer(x["seen"]),
                    "process disposal inventory")
            self.end_summary = ref
        elif kind in ("poll", "offer", "i2_monitor_start", "i2_monitor_end"):
            expected = self.session.relay_session if self.role == "relay" else self.session.client_session
            require((x["connection"], x["session"]) == (self.session.connection, expected), "writer scope")
            if kind == "poll":
                pid = integer(x["poll"], 1)
                require(pid == len(self.polls)+1 and x["end"] <= stamp, "poll sequence")
                self.polls[pid] = x.copy()
            elif kind == "offer":
                order = integer(x["lock_order"], 1)
                require(order not in self.offers, "duplicate offer")
                self.offers[order] = (stamp, x["class"], tuple(x["job"]), x["n"])
            elif kind == "i2_monitor_start":
                require(self.monitor_start is None and not self.readings, "monitor start")
                self.monitor_start = integer(x["established"], 0, stamp)
            else:
                require(self.monitor_end is None and self.readings and self.readings[-1].fence,
                        "monitor end")
                self.monitor_end = integer(x["terminal"], 0, stamp)
        elif kind in ("stopped", "reset"):
            if (kind == "stopped" and x["status"] == "ack") or (kind == "reset" and x["reset"]):
                key = x["stream"], kind
                mark = stamp, integer(x.get("lock_order", 0), 1)
                self.retired[key] = min(mark, self.retired.get(key, mark))
        elif kind in ("i2_tail", "i2_disposal") and x["observer"] == self.observer:
            require(self.disposal is None, "duplicate disposal")
            if kind == "i2_tail":
                self.tail.extend(tx.unpack(x["data"], 8))
            else:
                self.close(ref, stamp, x)
        elif kind in ("i2_branches", "i2_pending", "i2_counters", "i2_stats", "writer_interval"):
            expected = self.session.relay_session if self.role == "relay" else self.session.client_session
            require(self.disposal is None and x["connection"] == self.session.connection
                    and x["session"] == expected, "session scope")
            actual = integer(x["actual"], 0, stamp)
            if self.actual is None:
                self.actual = actual
            require(self.actual == actual, "split meter batch")
            if kind == "i2_branches":
                require(not self.ranges and not self.counter, "late branches")
                self.chunks.append((x["first"], x["data"]))
            elif kind == "i2_pending":
                require(not self.counter, "late pending")
                self.ranges.extend(tx.unpack(x["data"], 5))
            elif kind == "i2_counters":
                require(not self.counter, "duplicate counters")
                self.counter = x
            elif kind == "i2_stats":
                require(self.counter and self.stats is None, "missing or duplicate stats")
                self.stats = x
            else:
                self.commit(ref, x)
        self.failed = False

    def commit(self, ref, x):
        s, actual = self.stats, self.actual
        require(s is not None and s["ranges"] == len(self.ranges) and x["scheduled"] == s["scheduled"],
                "range count or writer interval")
        previous = self.readings[-1].actual if self.readings else 0
        before = self.readings[-1].order if self.readings else 0
        order = integer(x.get("lock_order", 0), before+1)
        require(len(s["a6"]) == 6 and actual >= previous and tuple(map(integer, s["a6"][:4])) == (16384,)*4, "sample grants or clock")
        for field in ("flight", "cwnd", "rtt_us"):
            integer(s[field])
        rows = tx.branches(self.chunks, len(self.rows)+1, self.counter["last"], actual, s["lost"], previous)
        if self.observer is None:
            require(rows and rows[0][2] == 12, "I2 observer not armed")
            self.observer = integer(rows[0][3], 1)
        require(sum(r[2] == 12 for r in rows) == int(not self.readings), "observer identity")
        total, delta = tx.unpack(self.counter["data"], 16)
        valid = (not s["duplicate"] and (s["inventory"] or 0 <= actual-s["scheduled"] < tm.GRID_US)
                 and causes(rows) == delta[:7] and all(a+b == y for a, b, y in zip(self.prior, delta, total)))
        writers = tuple(tuple(map(integer, values)) for values in x["classes"])
        require(len(writers) == 3 and all(len(v) == 3 for v in writers), "writer counts")
        require(all(0 < row[7] >> 16 < order for row in rows), "branch prefix")
        h = digest(encode([s, self.counter, self.ranges, rows, writers, order]))
        evidence = c.Sample("transport", s["scheduled"], self.session.connection, valid, h, ref)
        self.readings.append(Reading(evidence, actual, s["inventory"], tuple(rows),
                                     tuple(self.ranges), total, delta, s, writers, before, order,
                                     len(self.rows)+len(rows)))
        self.prior = total
        self.rows.extend(rows)
        self.actual = self.counter = self.stats = None
        self.chunks.clear()
        self.ranges.clear()

    def close(self, ref, at, x):
        require(self.actual is None and self.readings and self.readings[-1].fence and
                self.readings[-1].evidence.valid and at >= self.readings[-1].actual, "final meter fence")
        require(x["lost"] == 0 and len(self.tail) == x["rows"], "tail loss")
        last = self.readings[-1].actual
        for i, row in enumerate(self.tail):
            require(i == row[7] & 65535 and last <= row[0] <= at and row[2] < 12, "tail sequence")
            last = row[0]
        require(tuple(x["counters"]) == tuple(a+b for a, b in zip(self.prior, causes(self.tail))),
                "tail denial counters")
        udp = tuple(map(integer, x["udp"]))
        require(len(udp) == 4 and all(n >= m for n, m in zip(udp, self.prior[7:11])), "final UDP")
        h = sha256(encode([ref.as_dict(), at, x]))
        self.rows.extend(self.tail)
        for r in self.rows:
            if r[0] > self.drain:
                h.update(encode(r))
        self.disposal = Disposal(ref, at, tuple(self.tail), udp, h.hexdigest())

    def check_writers(self, inv):
        """W3 binds each raw Open via the acquisition event. Inherited Open
        positive=1 is a success indicator and contributes zero accepted bytes.
        """
        expected = {j.offer_order: (j.offered_us, j.work.logical.media,
                    (j.work.binding.alias, j.work.location.group, j.work.location.object), j.size)
                    for j in inv.jobs}
        require(expected == self.offers, "native offers")
        require(inv.polls.keys() == self.polls.keys(), "native poll inventory")
        for pid, p in inv.polls.items():
            x = self.polls[pid]
            key = p.work
            require((x["stage"], x["class"], x["alias"], x["group"], x["object"],
                     x["lock_order"], x["start"], x["end"], x["cursor"], x["offered"]) ==
                    (p.stage, key.logical.media, key.binding.alias, key.location.group, key.location.object,
                     p.start.seq, p.start.at_us, p.end_us, p.cursor_B, p.offered_B), "poll identity")
            result = "positive" if p.result in ("acquired", "progress") else p.result
            if p.stage == "Open":
                require(x["stream"] in (None, p.stream) and x["accepted"] == int(p.result == "acquired"),
                        "native open")
            else:
                require((x["stream"], x["accepted"]) == (p.stream, p.accepted_B), "native progress")
            require(x["result"] == result, "poll result")

    def inventory(self, direction, jobs, terminal=None):
        require(not self.failed and self.disposal and self.end_summary and self.actual is None,
                "missing final disposition")
        if self.disposal.at <= self.drain:
            require(terminal and isinstance(terminal[0], c.Ref) and terminal[0] != self.disposal.ref
                    and terminal[0].role == self.role and 0 <= terminal[1] <= self.disposal.at,
                    "early disposal needs independent terminal proof")
        inv = tx.Inventory(self.session, direction, jobs, self.rows, self.drain, self.disposal.at, terminal=terminal)
        self.check_writers(inv)
        inv.server, inv.infrastructure = self.role == "relay", self.infrastructure
        inv.credit = tx.credit(self.rows, inv.server, inv.opens, True, self.infrastructure, self.cancellations)
        # Quinn branch ordinal and callback occurrence remain separate.
        retired = {}
        for (sid, cause), mark in self.retired.items():
            retired[sid] = min(mark, retired.get(sid, mark))
        for reading in self.readings:
            for sid, *_ in reading.ranges:
                require(sid not in retired or (reading.actual, reading.order) < retired[sid], "range after retirement")
        branches = {(r[3], r[2]): r[0] for r in self.rows if r[2] in (4, 10)}
        for (sid, cause), (stamp, _) in self.retired.items():
            tag = 4 if cause == "stopped" else 10
            require(branches.get((sid, tag), stamp+1) <= stamp, "unconfirmed callback")
        last = self.readings[-1].order
        require(all(p.start.seq < last for p in inv.polls.values()) and
                all(j.offer_order and j.offer_order < last and
                    (j.abandon_us is None or j.abandon_order and j.abandon_order < last) for j in inv.jobs),
                "writer outside meter")
        return inv

    def grid(self, inv, t0, established, terminal):
        """Independently sealed bounds. A corrupt boundary spoils both adjacent intervals."""
        require((self.monitor_start, self.monitor_end) == (established, terminal), "shutdown bounds")
        batches = []
        inv = Prefixes(inv) if len(self.readings) > 32 else inv
        for r in self.readings:
            try:
                batches.append(r.verify(inv))
            except ValueError:
                batches.append(tm.Batch(r.evidence.scheduled_us, r.actual, 0, r.branches,
                                        r.cumulative, r.delta, fence=r.fence, valid=False))
        require(batches and batches[-1].fence and batches[-1].actual >= terminal, "uncovered shutdown")
        return tm.grid(t0, established, terminal, batches)

    def settlement(self, direction, jobs, cuts, witnesses, balances, proxied):
        """Preserve independent leak evidence even when no final prefix survived."""
        tail = self.disposal
        refs = ("terminal_fence", "socket_fence", "proxy_drain", "producer_close", "child_joins", "releases")
        live = ("live_tasks", "live_bindings", "live_writers", "live_permits", "live_leases")
        s = c.Settlement(self.session, direction, tuple(cuts), tail.after_D_sha256 if tail else None,
                         tail.ref if tail else None, *(witnesses.get(k) for k in refs),
                         *(balances.get(k) for k in live))
        fault = bool(any(balances.get(k) for k in live))
        try:
            early = (s.terminal_fence, witnesses.get("irreversible_us"))
            inv = self.inventory(direction, jobs, early if early[1] is not None else None)
            result = tx.settlement(inv, cuts, s, proxied)
            fault |= result["status"] == "fault"
            inv = Prefixes(inv) if len(self.readings) > 32 else inv
            for reading in self.readings:
                reading.verify(inv)
            return s, result
        except ValueError as exc:
            result = tx.disposition("fault" if fault or isinstance(exc, tx.Fault) else "unknown",
                                    True, None, None)
            return s, dict(result, error=str(exc))


def source_rows(path, run, role, seal_hash, emit):
    """Only for the original typed I1 regression. Verify before emitting any
    reference. This does not authorize importing historical measurements.
    """
    from i1.records import replay, VERSION
    from hashlib import file_digest

    with (path/"seal").open("rb") as f:
        require(file_digest(f, "sha256").hexdigest() == seal_hash, "original seal")
    seal = replay(path, run, role, lambda _: None)
    hashes = []
    for i in range(seal["shards"]):
        with (path/f"{i:05}.i1").open("rb") as f:
            hashes.append(file_digest(f, "sha256").hexdigest())

    def row(values):
        seq, at, kind, _, fields = values
        source = c.SourceRow(VERSION, kind, hashes[(seq-1)//65536], role, seq, digest(encode(values)))
        emit(at, source, fields)

    require(replay(path, run, role, row) == seal, "original journal changed")
    return seal
