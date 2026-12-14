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
            require(row[7] & 65535 == len(out) and since <= row[0] <= actual and row[2] < 13,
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


class Fault(ValueError):
    """Contradiction in a complete transport trajectory."""


def credit(rows, server, polls, disposed, infrastructure=(), cancellations=None, *, prefix=False, history=None):
    """Join Open poll IDs to W3 Polls and unlabelled successes to registered
    WT/MoQT stream IDs. A pending wait requires acquisition or a dated end.
    """
    maximum = [16384, 16384]
    next_id = [0, 0]
    live, waits, intervals, infra = set(), {}, [], set()
    peak = refused = uni = 0
    seen, acquired = set(), set()
    buffers = defaultdict(Buffer)
    for at, poll, tag, raw, n, limit, value, _ in rows:
        if history is not None:
            history.append((peak, refused))
        if tag in (4, 6, 7, 8, 9, 10):
            buffers[raw].apply(tag, n, limit, value)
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
            stream = n*4+direction*2+value
            if tag:
                require((tag == 2) == (n >= limit), "false credit refusal")
            if poll:
                p = polls[poll]
                require(poll not in seen and isinstance(p, c.Poll) and p.stage == "Open"
                        and p.start.at_us <= at <= p.end_us and direction == 1
                        and p.result == ("error", "acquired", "pending")[tag]
                        and p.stream == (stream if tag == 1 else None), "open poll join")
                seen.add(poll)
                member = p.work
                require(member not in acquired, "duplicate physical open")
            else:
                require(stream in infrastructure, "unregistered infrastructure")
                member = ("infra", stream)
            if tag != 1:
                if tag == 2:
                    refused += 1
                    waits.setdefault(member, at)
                continue
            if member in waits:
                intervals.append((member, waits.pop(member), at))
            if not poll:
                infra.add(stream)
            acquired.add(member)
            live.add(stream)
            next_id[direction] += 1
            uni += direction
            peak = max(peak, uni)
    if history is not None:
        history.append((peak, refused))
    if not prefix:
        require(seen == set(polls) and infra == set(infrastructure), "open inventory")
        for member, end in (cancellations or {}).items():
            require(member in waits, "unmatched wait end")
            start = waits.pop(member)
            intervals.append((member, start, integer(end, start)))
        require(not waits, "unterminated credit wait")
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

    fin_sent: bool = False
    fin_ack: bool = False
    # Quinn retains its retransmit set separately from the ACK-trimmed Qv set.
    queued: list = field(default_factory=list)

    def apply(self, tag, a, b, value=0):
        require(not self.released, "branch after release")
        if tag == 4:
            if not self.reset and not (self.fin_ack and self.sent == self.end and
                                       (not self.end or self.ack == [(0, self.end)])):
                raise Fault("release without reset or full FIN ACK")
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
            require(not self.fin_sent and a == self.end, "noncontiguous append")
            self.end = b
        elif tag == 7:
            require(b <= self.end and (a == self.sent or b <= self.sent), "transmit range")
            if a < self.sent and not any(x <= a < b <= y for x, y in self.queued):
                raise Fault("retransmit outside loss set")
            self.queued = minus(self.queued, a, b)
            if integer(value, 0, 1):
                require(b == self.end, "FIN offset")
                self.fin_sent = True
            self.sent = max(b, self.sent)
            self.retry = minus(self.retry, a, b)
        else:
            require(b <= self.sent and tag in (8, 9), "retry/ack range")
            if tag == 8:
                self.queued = union(self.queued, a, b)
                self.retry = union(self.retry, a, b)
            else:
                if integer(value, 0, 1):
                    require(self.fin_sent and b == self.end, "unobserved FIN")
                    self.fin_ack = True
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
    offer_order: int | None = None
    abandon_order: int | None = None


class Inventory:
    """Use sealed, gap-free native inputs. W5 independently checks authorization."""
    def __init__(self, session, direction, jobs, rows, drain, through, *, terminal=None):
        self.session, self.direction, self.drain = session, direction, integer(drain)
        self.through = integer(through)
        require(through > drain or (terminal and isinstance(terminal[0], c.Ref)
                and 0 <= terminal[1] <= through), "unproved early disposal")
        self.jobs, self.rows = tuple(jobs), tuple(rows)
        self.server = direction == "relay_to_viewer"
        self.infrastructure = ()
        self.orders = []
        self.polls = {}
        self.opens = {}
        lock = 0
        writes, seen, refs, spans, poll_ids = {}, set(), set(), defaultdict(list), set()
        prior = 0
        for row in self.rows:
            at, poll, tag, stream, a, b, value, _ = map(integer, row)
            require(prior <= at <= through and tag < 13, "transport order")
            prior = at
            ordinal = row[7] >> 16
            require(ordinal > lock, "Quinn ordinal")
            lock = ordinal
            self.orders.append(ordinal)
            if tag == 6 and poll:
                require(poll not in writes, "duplicate append")
                writes[poll] = (at, stream, a, b, ordinal)
        self.starts = {}
        for job in self.jobs:
            w = job.work
            require(w.binding.session == session and w.binding.data_direction == direction
                    and w not in seen, "job identity")
            seen.add(w)
            prev, accepted = integer(job.offered_us, 0, through), 0
            integer(job.size, 1, 262144)
            order = integer(job.offer_order, 1)
            for pid, ref, p in job.polls:
                require(integer(pid, 1) not in poll_ids and ref not in refs and p.work == w and
                        prev <= p.start.at_us <= p.end_us <= through and
                        p.crosses_D == (p.start.at_us <= drain < p.end_us), "poll order")
                require(order < p.start.seq, "poll lock order")
                order = p.start.seq
                self.polls[pid] = p
                if p.stage == "Open":
                    self.opens[pid] = p
                prev = p.end_us
                refs.add(ref)
                poll_ids.add(pid)
                if p.stage == "Application":
                    require(p.offered_B > 0 and p.offered_B <= job.size-accepted and
                            (p.result == "progress") == (p.accepted_B > 0), "application result")
                if p.accepted_B and p.stage in ("Application", "Prefix", "Framing"):
                    at, sid, a, b, ordinal = writes.pop(pid, (None,)*5)
                    require(at is not None and ordinal < order and p.start.at_us <= at <= p.end_us and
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
                require(integer(job.abandon_order, 1) > order, "abandon order")
        ordered = [self.polls[i] for i in sorted(self.polls)]
        require(all(a.start.seq < b.start.seq and a.end_us <= b.start.at_us
                    for a, b in zip(ordered, ordered[1:])), "overlapping locked polls")
        application = {p.stream: p for p in self.opens.values() if p.result == "acquired"}
        require(all(p.stream in application and application[p.stream].start.seq < p.start.seq and
                    application[p.stream].work.binding == p.work.binding and
                    (p.work.logical.media != "visual" or application[p.stream].work == p.work)
                    for p in self.polls.values() if p.stage != "Open"), "unbound application stream")
        ordinals = self.orders + [p.start.seq for p in self.polls.values()]
        for j in self.jobs:
            ordinals.append(integer(j.offer_order, 1))
            if j.abandon_us is not None:
                ordinals.append(integer(j.abandon_order, 1))
        require(len(set(ordinals)) == len(ordinals), "duplicate lock order")
        require(not writes, "unmapped writer poll")
        self.locations = {}
        for sid, parts in spans.items():
            parts.sort(key=lambda x: x[0])
            require(all(x[1] <= y[0] for x, y in zip(parts, parts[1:])), "application overlap")
            self.locations[sid] = ([x[1] for x in parts], parts)

    def deltas(self):
        """Materialize half-open application offsets, preserving lock order on ties."""
        events, appends = [], {}
        for job in self.jobs:
            w = job.work
            events.append((job.offered_us, job.offer_order, w, None, 0, job.size, "offer", None))
            accepted = 0
            for pid, ref, p in job.polls:
                if p.stage == "Application" and p.accepted_B:
                    appends[pid] = ref
                    end = accepted+p.accepted_B
                    events.append((p.end_us, p.start.seq, w, p.stream, accepted, end, "accept", ref))
                    accepted = end
            if job.abandon_us is not None and accepted < job.size:
                events.append((job.abandon_us, job.abandon_order, w, None, accepted, job.size, "abandon", None))
        actions = {6: "unsent", 7: "send", 8: "retry", 9: "ack", 10: "reset", 4: "dispose"}
        for index, (at, pid, tag, sid, a, b, value, _) in enumerate(self.rows):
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
                    events.append((at, self.orders[index], w, sid,
                                   max(0, a-lo), min(hi, b)-lo, actions[tag], appends.get(pid) if tag == 6 else None))
        for seq, (at, _, w, sid, a, b, action, ref) in enumerate(sorted(events, key=lambda e: e[:2]), 1):
            yield c.RangeDelta(w, c.Order(at, seq, "transport"), sid, a, b, action, ref)

    def snapshot(self, at, media, prefix=None):
        integer(at, 0, max(self.through, self.drain))
        boundary, count = prefix or (None, len(self.rows))
        buffers = defaultdict(Buffer)
        for when, _, tag, sid, a, b, value, _ in self.rows[:count]:
            if when > at:
                break
            if tag in (4, 6, 7, 8, 9, 10):
                buffers[sid].apply(tag, a, b, value)
        totals, spans, crossings = Counter(), [], []
        for job in self.jobs:
            if job.work.logical.media != media:
                continue
            accepted = 0
            for pid, ref, p in job.polls:
                if p.start.at_us <= at < p.end_us:
                    crossings.append(ref)
                if boundary is not None and p.start.seq >= boundary:
                    continue
                if p.stage == "Application" and p.end_us <= at:
                    accepted += p.accepted_B
            if boundary is not None:
                if job.offer_order >= boundary:
                    continue
            if job.offered_us > at:
                continue
            suffix = job.size-accepted
            abandoned = suffix if (job.abandon_us is not None and job.abandon_us <= at
                                   and (boundary is None or job.abandon_order < boundary)) else 0
            writer = suffix-abandoned
            u = r = 0
            if accepted and at <= self.through:
                sid, lo = self.starts[job.work]
                u, r = buffers[sid].pending(lo, lo+accepted)
                if u+r:
                    spans.append((sid, lo, lo+accepted, u, r))
            totals.update(offered=job.size, accepted=accepted, abandoned=abandoned,
                          writer=writer, unsent=u, retry=r, jobs=int(writer+u+r > 0))
        return totals, tuple(sorted(spans)), tuple(sorted(crossings, key=lambda r: (r.role, r.seq)))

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
    amount = 0
    for ref, cut in cuts.items():
        if cut.method == "unknown":
            missing = True
        else:
            require(cut == inv.cut(cut.media), "wrong D reconstruction")
            amount += cut.outstanding_B + cut.distinct_unsent_retry_B
    required = [evidence.transport_disposal, evidence.terminal_fence, evidence.socket_fence,
                evidence.producer_close, evidence.child_joins, evidence.releases]
    if proxied:
        required.append(evidence.proxy_drain)
    incomplete = None in live or None in required or not evidence.after_D_sha256
    final = [inv.snapshot(inv.through, m)[0] for m in media]
    fault = any(n for n in live) or any(t["writer"] for t in final)
    queued = sum(t["unsent"]+t["retry"] for t in final)
    terminal = "fault" if fault else "unknown" if incomplete else "settled"
    return disposition(terminal, bool(missing or incomplete), None if missing else amount, queued)


def disposition(terminal, missing, amount, queued):
    explained = terminal == "settled" and bool(queued)
    return dict(status="fault" if terminal == "fault" else "unknown" if missing else terminal,
                terminal=terminal, missing=missing, gate_complete=not missing and terminal == "settled",
                backlog_D=None if amount is None else bool(amount), pending_D_B=amount,
                queued_at_disposal_B=queued, explained_backlog=explained)
