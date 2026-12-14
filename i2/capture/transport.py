"""Directional W4 observations. Use one instance per paired session and sender.

The application clock is the poll RETURN. Quinn's buffer can change before
that return. Intersect the two inventories only after cutting each independently.
"""
from bisect import bisect_right
from collections import Counter, defaultdict
from dataclasses import dataclass, field
from hashlib import sha256
import struct

from i1.common import integer, require, encode
from i2 import schema as c


def unpack(data, width):
    raw = bytes.fromhex(data)
    require(raw and raw.hex() == data and len(raw) % (8*width) == 0, "packed framing")
    return tuple(struct.iter_unpack("<"+"Q"*width, raw))


def branches(chunks, first, last, actual, lost, since=0):
    """Reconcile two independent sequences, including Quinn's reset per batch."""
    require(integer(lost) == 0, "lost Quinn events")
    out = []
    for seq, data in chunks:
        require(integer(seq) == first+len(out), "branch sequence")
        for row in unpack(data, 8):
            require(row[7] == len(out) and since <= row[0] <= actual and row[2] < 13,
                    "branch order or unsupported transport")
            since = row[0]
            out.append(row)
    require(first+len(out)-1 == last, "branch tail")
    return out


def readbacks(slot, rows):
    """Check all endpoints, independently of the MoQT credit namespace."""
    expected = c.expectations(slot.fixture, slot.arm)
    found = set()
    sessions = {}
    for r in rows:
        s = r.session
        k = s.connection, r.side
        require(k not in found and sessions.setdefault(s.connection, s) == s, "endpoint duplicate")
        require((r.local_uni, r.local_bidi, r.peer_uni, r.peer_bidi) == (16384,)*4, "initial grants")
        found.add(k)
    connections = [1] if slot.fixture == c.Fixture.PRESSURE else range(4)
    require(len({s.run for s in sessions.values()}) == 1 and
            found == {(k, side) for k in connections for side in ("client", "relay")}
            and len(found) == expected.endpoint_readbacks, "endpoint coverage")
    return sessions


def credit(rows, server, polls, disposed):
    """poll ID -> W3 physical key. Unlabelled successful opens are infrastructure."""
    maximum = [16384, 16384]
    next_id = [0, 0]
    live, waits, intervals, infra = set(), {}, [], set()
    peak = refused = uni = 0
    for at, poll, tag, raw, n, limit, value, _ in rows:
        if tag > 4:
            continue
        direction = (raw >> 1) & 1 if tag == 4 else integer(raw, 0, 1)
        require((n, limit) == (next_id[direction], maximum[direction]), "next/max")
        if tag == 3:
            maximum[direction] = max(limit, value)
        elif tag == 4:
            require(raw in live and raw >> 2 == value, "credit release")
            live.remove(raw)
            uni -= direction
        else:
            require(value == int(server) and (not poll or poll in polls), "initiator/poll")
            member = polls.get(poll) if poll else ("infra", direction, n)
            if tag == 0:
                continue
            require((tag == 2) == (n >= limit), "false credit refusal")
            if tag == 2:
                refused += 1
                waits.setdefault(member, at)
                continue
            if member in waits:
                intervals.append((member, waits.pop(member), at))
            stream = n*4+direction*2+value
            if not poll:
                infra.add(stream)
            live.add(stream)
            next_id[direction] += 1
            uni += direction
            peak = max(peak, uni)
    require(disposed or not (live or waits), "missing transport disposal")
    return dict(peak=peak, refused=refused, pressure=bool(refused or peak*10 >= 9*16384),
                waits=intervals, terminal_waits=waits, terminal_live=live, infrastructure=infra,
                next=tuple(next_id), maximum=tuple(maximum))


def minus(spans, a, b):
    out = []
    for x, y in spans:
        if y <= a or x >= b:
            out.append((x, y))
        else:
            if x < a:
                out.append((x, a))
            if b < y:
                out.append((b, y))
    return out


def union(spans, a, b):
    out = []
    for x, y in sorted(spans+[(a, b)]):
        if out and x <= out[-1][1]:
            out[-1] = (out[-1][0], max(y, out[-1][1]))
        else:
            out.append((x, y))
    return out


@dataclass
class Buffer:
    end: int = 0
    sent: int = 0
    retry: list = field(default_factory=list)
    ack: list = field(default_factory=list)
    reset: bool = False
    released: bool = False

    def apply(self, tag, a, b):
        require(not self.released, "branch after release")
        if tag == 4:
            self.released = True
            return
        if tag == 10:
            require(not self.reset and b == self.end, "reset range")
            self.reset = True
            return
        if self.reset and tag == 8:
            return  # stale loss after reset cannot bring back ownership
        require(not self.reset and 0 <= a <= b, "dead range")
        if tag == 6:
            require(a == self.end, "noncontiguous append")
            self.end = b
        elif tag == 7:
            require(b <= self.end and (a == self.sent or b <= self.sent), "transmit range")
            self.sent = max(b, self.sent)
            self.retry = minus(self.retry, a, b)
        else:
            require(b <= self.sent and tag in (8, 9), "retry/ack range")
            if tag == 8:
                self.retry = union(self.retry, a, b)
            else:
                self.ack = union(self.ack, a, b)
            for x, y in self.ack:
                self.retry = minus(self.retry, x, y)

    def pending(self, a, b):
        require(0 <= a <= b <= self.end, "application beyond buffer")
        if self.released or self.reset:
            return 0, 0
        return (max(0, b-max(a, self.sent)),
                sum(max(0, min(y, b)-max(x, a)) for x, y in self.retry))


@dataclass(frozen=True)
class Job:
    work: c.PhysicalKey
    offered_us: int
    size: int
    # (native poll id, normalized reference, actual Poll)
    polls: tuple
    abandon_us: int | None = None


class Inventory:
    """Use sealed, gap-free native inputs. W5 independently checks authorization."""
    def __init__(self, session, direction, jobs, rows, drain, through):
        self.session, self.direction, self.drain = session, direction, integer(drain)
        self.through = integer(through, drain+1)
        self.jobs, self.rows = tuple(jobs), tuple(rows)
        writes, seen, refs, spans, poll_ids = {}, set(), set(), defaultdict(list), set()
        prior = 0
        for row in self.rows:
            at, poll, tag, stream, a, b, value, _ = map(integer, row)
            require(prior <= at <= through and tag < 13, "transport order")
            prior = at
            if tag == 6 and poll:
                require(poll not in writes, "duplicate append")
                writes[poll] = (at, stream, a, b)
        self.starts = {}
        for job in self.jobs:
            w = job.work
            require(w.binding.session == session and w.binding.data_direction == direction
                    and w not in seen, "job identity")
            seen.add(w)
            prev, accepted = integer(job.offered_us, 0, through), 0
            integer(job.size, 1, 262144)
            for pid, ref, p in job.polls:
                require(integer(pid, 1) not in poll_ids and ref not in refs and p.work == w and
                        prev <= p.start.at_us <= p.end_us <= through and
                        p.crosses_D == (p.start.at_us <= drain < p.end_us), "poll order")
                prev = p.end_us
                refs.add(ref)
                poll_ids.add(pid)
                if p.stage == "Application":
                    require(p.offered_B > 0 and p.offered_B <= job.size-accepted and
                            (p.result == "progress") == (p.accepted_B > 0), "application result")
                if p.accepted_B and p.stage in ("Application", "Prefix", "Framing"):
                    at, sid, a, b = writes.pop(pid, (None,)*4)
                    require(at is not None and p.start.at_us <= at <= p.end_us and
                            (sid, a, b) == (p.stream, p.cursor_B, p.cursor_B+p.accepted_B),
                            "poll cursor or result")
                    if p.stage == "Application":
                        require(p.result == "progress" and self.starts.setdefault(w, (sid, a)) ==
                                (sid, a-accepted), "application continuity")
                        accepted += p.accepted_B
                        require(accepted <= job.size, "impossible application total")
            if accepted:
                sid, lo = self.starts[w]
                spans[sid].append((lo, lo+accepted, w))
            if job.abandon_us is not None:
                integer(job.abandon_us, prev, through)
        require(not writes, "unmapped writer poll")
        self.locations = {}
        for sid, parts in spans.items():
            parts.sort(key=lambda x: x[0])
            require(all(x[1] <= y[0] for x, y in zip(parts, parts[1:])), "application overlap")
            self.locations[sid] = ([x[1] for x in parts], parts)

    def deltas(self):
        """Materialize half-open application offsets, preserving lock order on ties."""
        events = []
        for job in self.jobs:
            w = job.work
            events.append((job.offered_us, 0, w, None, 0, job.size, "offer", None))
            accepted = 0
            for pid, ref, p in job.polls:
                if p.stage == "Application" and p.accepted_B:
                    end = accepted+p.accepted_B
                    events.append((p.end_us, 2, w, p.stream, accepted, end, "accept", ref))
                    accepted = end
            if job.abandon_us is not None and accepted < job.size:
                events.append((job.abandon_us, 3, w, None, accepted, job.size, "abandon", None))
        actions = {6: "unsent", 7: "send", 8: "retry", 9: "ack", 10: "reset", 4: "dispose"}
        for at, pid, tag, sid, a, b, value, _ in self.rows:
            if sid not in self.locations or tag not in actions:
                continue
            ends, parts = self.locations[sid]
            if tag == 4:
                a, b = 0, ends[-1]
            for j in range(bisect_right(ends, a), len(parts)):
                lo, hi, w = parts[j]
                if lo >= b:
                    break
                if max(a, lo) < min(b, hi):
                    events.append((at, 1, w, sid, max(0, a-lo), min(hi, b)-lo, actions[tag], None))
        for seq, (at, _, w, sid, a, b, action, ref) in enumerate(sorted(events, key=lambda e: e[:2]), 1):
            yield c.RangeDelta(w, c.Order(at, seq, "transport"), sid, a, b, action, ref)

    def snapshot(self, at, media):
        integer(at, 0, self.through)
        buffers = defaultdict(Buffer)
        for when, _, tag, sid, a, b, _, _ in self.rows:
            if when > at:
                break
            if tag in (4, 6, 7, 8, 9, 10):
                buffers[sid].apply(tag, a, b)
        totals, spans, crossings = Counter(), [], []
        for job in self.jobs:
            if job.work.logical.media != media:
                continue
            accepted = 0
            for pid, ref, p in job.polls:
                if p.start.at_us <= at < p.end_us:
                    crossings.append(ref)
                if p.stage == "Application" and p.end_us <= at:
                    accepted += p.accepted_B
            if job.offered_us > at:
                continue
            suffix = job.size-accepted
            abandoned = suffix if job.abandon_us is not None and job.abandon_us <= at else 0
            writer = suffix-abandoned
            u = r = 0
            if accepted:
                sid, lo = self.starts[job.work]
                u, r = buffers[sid].pending(lo, lo+accepted)
                if u+r:
                    spans.append((sid, lo, lo+accepted, u, r))
            totals.update(offered=job.size, accepted=accepted, abandoned=abandoned,
                          writer=writer, unsent=u, retry=r, jobs=int(writer+u+r > 0))
        return totals, tuple(sorted(spans)), tuple(crossings)

    def verify_pending(self, at, media, summary, ranges):
        totals, spans, _ = self.snapshot(at, media)
        w, u, r = (totals[k] for k in ("writer", "unsent", "retry"))
        require(tuple(map(integer, summary)) == (w, u, r, w+u+r, totals["jobs"]) and
                tuple(sorted(tuple(map(integer, s)) for s in ranges)) == spans, "pending membership")
        return w+u+r

    def cut(self, media):
        totals, spans, crossings = self.snapshot(self.drain, media)
        h = sha256(encode(spans))
        seq = 0
        for row in self.deltas():
            if row.order.at_us > self.drain:
                break
            h.update(row.dumps())
            seq = row.order.seq
        return c.DCut(self.session, self.direction, media, self.drain, "sequenced_deltas", seq,
                      h.hexdigest(), totals["offered"], totals["accepted"], totals["writer"],
                      totals["abandoned"], totals["unsent"]+totals["retry"], crossings)


def settlement(inv, cuts, evidence, proxied):
    """Validate independent teardown refs after W5 resolves them to raw facts.

    Preserve established faults even if a different witness is missing.
    """
    require((evidence.session, evidence.direction) == (inv.session, inv.direction), "settlement scope")
    live = (evidence.live_tasks, evidence.live_bindings, evidence.live_writers,
            evidence.live_permits, evidence.live_leases)
    media = {"report"} if inv.direction == "viewer_to_relay" else {"tick", "visual"}
    missing = (len(cuts) != len(media) or {v.media for v in cuts.values()} != media or
               set(cuts) != set(evidence.cuts) or len(cuts) != len(evidence.cuts))
    backlog = False
    for ref, cut in cuts.items():
        if cut.method == "unknown":
            missing = True
        else:
            require(cut == inv.cut(cut.media), "wrong D reconstruction")
            backlog |= bool(cut.outstanding_B or cut.distinct_unsent_retry_B)
    required = [evidence.transport_disposal, evidence.terminal_fence, evidence.socket_fence,
                evidence.producer_close, evidence.child_joins, evidence.releases]
    if proxied:
        required.append(evidence.proxy_drain)
    missing |= None in live or None in required or not evidence.after_D_sha256
    fault = any(n for n in live) or any(inv.snapshot(inv.through, m)[0]["writer"] for m in media)
    return dict(status="fault" if fault else "unknown" if missing else "settled",
                missing=bool(missing), backlog_D=backlog)
