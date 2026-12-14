"""Join sealed journals to an independently supplied schedule and receiver inventories."""
from collections import defaultdict
from dataclasses import dataclass
from i1.common import digest, encode, require, tick_size
from i2 import schema as c
from i2.validity import Audit, scope
from .choice import g


def ref(e):
    return c.Ref(e.header.role, e.seq)


@dataclass(frozen=True)
class Journal:
    rows: tuple[c.Event | bytes, ...]
    seal: c.Seal | bytes | None
    seal_sha256: str | None


class Trace(Audit):
    """roles comes from the approved manifest, never from the surviving files."""
    def __init__(self, attempt, timeline, roles, journals):
        super().__init__()
        self.attempt, self.time = attempt, timeline
        self.spec = c.expectations(attempt.slot.fixture, attempt.slot.arm)
        require(self.spec.pictures and timeline.fixture == attempt.slot.fixture, "media fixture only")
        self.by_type, self.by_ref, self.seals = defaultdict(list), {}, {}
        self.check("identity", set(journals) <= set(roles), "foreign_role")
        for role in sorted(roles):
            header = c.Header.for_attempt(attempt, role)
            journal = journals.get(role)
            if not self.check("journal", True if journal else None, "lost_journal"):
                continue
            events = []
            for item in journal.rows:
                try:
                    e = c.Event.loads(item) if isinstance(item, bytes) else item
                    require(isinstance(e, c.Event), "event")
                    if not self.check("identity", e.header == header and e.producer != "W5",
                                      "manifest_or_derivative", ref(e)):
                        continue
                    events.append(e)
                    if self.check("journal", ref(e) not in self.by_ref, "duplicate_seq", ref(e)):
                        self.by_type[type(e.record)].append(e)
                        self.by_ref[ref(e)] = e
                except (ValueError, TypeError, KeyError, RecursionError):
                    self.check("journal", None, "schema")
            try:
                seal = c.Seal.loads(journal.seal) if isinstance(journal.seal, bytes) else journal.seal
                if (seal and seal.header == header and digest(seal.dumps()) == journal.seal_sha256
                        and seal.verify(events)):
                    self.seals[role] = seal
                else:
                    self.check("journal", None, "loss_or_trailer")
            except (ValueError, TypeError, KeyError, RecursionError):
                self.check("journal", None, "bad_seal")

    def __getitem__(self, kind):
        return self.by_type[kind]

    def resolve(self, address, kind):
        e = self.by_ref.get(address)
        return e if e and isinstance(e.record, kind) else None


def ledger(trace, frames):
    """Rebuild all keys including suppressed clones, independently of raw observations."""
    s = trace.spec
    pressure = s.fixture is c.Fixture.PRESSURE
    require(len(frames) == s.pictures, "catalogue length")
    slot_id, t0 = trace.attempt.slot.stable_id, trace.time.t0_us
    planned = {}
    for i, frame in enumerate(frames):
        if pressure:
            require(frame.sizes == ({} if i < 30 else dict.fromkeys(range(1, 11), 16416)),
                    "pressure catalogue")
        else:
            require(frame.occupied, "empty catalogue")
        for v in ((0,) if pressure else (None, 0, 1, 2)):
            if v is not None:
                planned[c.OpportunityKey(slot_id, v, "report", i)] = 32
            for j in range(3*i, 3*i+3):
                planned[c.OpportunityKey(slot_id, v, "tick", j)] = tick_size(j)
            for x, size in frame.sizes.items():
                planned[c.OpportunityKey(slot_id, v, "visual", i, x)] = size
    seen = set()
    for e in trace[c.Scheduled]:
        row = e.record
        k = row.schedule.key
        if k.media == "picture":
            valid = k.index < s.pictures and k.viewer < (1 if pressure else 3)
        else:
            valid = planned.get(k) == row.app_B
        valid &= k not in seen and row.schedule.t0_us == t0
        if valid and k.media in ("picture", "visual"):
            valid &= row.occupied == frames[k.index].occupied
        trace.check("shared", valid, "schedule", ref(e))
        seen.add(k)
    trace.check("shared", True if planned.keys() <= seen and sum(
        k.media == "picture" for k in seen) == s.pictures * (1 if pressure else 3) else None,
        "schedule_missing")
    return planned


def horizon_times(time, key):
    offset = key.index*1_000_000//90 if key.media == "tick" else g(key.index)
    return {"deadline": time.t0_us+offset+150_000, "O": time.observation_us, "D": time.drain_us}


def path(key):
    if key.viewer is None:
        return 0, "source_to_relay"
    return key.viewer+1, "viewer_to_relay" if key.media == "report" else "relay_to_viewer"


def inventory(events):
    """Canonical inventory of original event references and their content digests."""
    return digest(encode(sorted([e.header.role, e.seq, digest(e.dumps())] for e in events)))


def endpoint(session, direction):
    return f"v{session.connection-1}" if direction == "relay_to_viewer" else "relay"


def observation_scope(k, h, until):
    # Include the exact opportunity, even when every member shares O or D.
    name = f"l1.{k.viewer}.{k.media}.{k.index}.{k.tier}.{h}"
    return scope(k.viewer, path(k)[1], None, until, h, (name,), False)


def receive_scope(p, horizon=None):
    return scope(p[0]-1 if p[0] else None, p[1], horizon=horizon, dependents=("l1",), shared=False)


def raw_path(raw):
    return raw.session.connection, raw.direction


class Receiver:
    """Positive receipts survive unrelated gaps. Negative proof requires the full C2 join."""
    def __init__(self, trace, planned, bindings, sessions, settled=()):
        self.trace, self.positive = trace, defaultdict(list)
        self.covered = defaultdict(list)
        raw, completed, validated = (defaultdict(list) for _ in range(3))
        io, objects, valid = defaultdict(list), {}, defaultdict(list)
        broken = set()
        full_reads = set()
        for e in trace[c.RawIO]:
            r = e.record
            p = raw_path(r.raw)
            raw[p].append(e)
            io[r.raw].append(e)
            if not (sessions.get(p[0]) == r.raw.session and
                    (not r.binding or r.binding in bindings and r.binding.session == r.raw.session
                     and r.binding.data_direction == r.raw.direction)):
                broken.add(p)
                trace.check("identity", False, "raw_route", ref(e))
        from .choice import track
        increments = defaultdict(list)
        for k, size in planned.items():
            name = (track(k.tier) if k.media == "visual" else
                    f"view.v{k.viewer}" if k.media == "report" else "tick")
            increments[sessions.get(path(k)[0]), name].append((k.index, size))
        by_track = {}
        for pair, values in increments.items():
            cursor = 0
            offsets = set()
            for _, size in sorted(values):
                cursor = size if pair[1].startswith("pc.") else cursor + size
                offsets.add(cursor)
            by_track[pair] = offsets
        for stream, events in io.items():
            ordered = sorted(events, key=lambda e: e.record.io_seq)
            p = raw_path(stream)
            seen = set()
            previous = 0
            cursors = defaultdict(int)
            for n, e in enumerate(ordered, 1):
                r = e.record
                if r.binding:
                    seen.add(r.binding)
                if r.action in ("payload", "read", "header"):
                    if not r.binding or r.cursor_B != cursors[r.binding]:
                        broken.add(p)
                    cursors[r.binding] = r.cursor_B + r.length_B
                    if r.binding and r.action != "header":
                        sizes = by_track.get((r.binding.session, r.binding.track), ())
                        if (cursors[r.binding] in sizes and
                                (not r.binding.track.startswith("pc.") or n == len(ordered)
                                 or ordered[n].record.action in ("abort", "reset", "eof"))):
                            full_reads.add(ref(e))
                if (r.io_seq != n or (r.action == "accept") != (n == 1) or e.at_us < previous
                        or len(seen) > 1 or n < len(events) and r.action in ("reset", "abort", "eof")):
                    broken.add(p)
                previous = e.at_us
            if not seen and ordered[-1].record.action not in ("reset", "abort", "eof"):
                broken.add(p)
        for e in trace[c.ReceiveComplete]:
            r = e.record
            p = raw_path(r.raw)
            completed[p].append(e)
            objects[ref(e)] = e
            full_reads.discard(r.last_read)
        for address in full_reads:
            broken.add(raw_path(trace.by_ref[address].record.raw))
            trace.check("receipt", None, "unjoined_read", address,
                        affected=receive_scope(raw_path(trace.by_ref[address].record.raw)))
        for e in trace[c.Validation]:
            v = e.record
            rr, work = v.receipt, v.receipt.work
            k, b = work.logical, work.binding
            p = path(k)
            validated[p].append(e)
            valid[rr.complete].append(e)
            obj = objects.get(rr.complete)
            read = trace.resolve(obj.record.last_read, c.RawIO) if obj else None
            if not obj or not read:
                broken.add(p)
                trace.check("receipt", None, "orphan_validation", ref(e), affected=receive_scope(p))
                continue
            r = obj.record
            matched = (b in bindings and sessions.get(p[0]) == b.session and r.raw == read.record.raw
                       and r.raw == c.RawStream(b.session, b.data_direction, rr.stream)
                       and read.record.binding == b and read.record.action in ("payload", "read")
                       and read.record.length_B > 0 and read.at_us == rr.complete_us == obj.at_us
                       and obj.at_us >= horizon_times(trace.time, k)["deadline"]-150_000
                       and r.location == work.location and r.length_B == planned.get(k))
            if not trace.check("identity", matched and v.valid, "content_or_binding", ref(e)):
                broken.add(p)
                continue
            if not all(x.header.role in trace.seals for x in (read, obj, e)):
                broken.add(p)
                trace.check("receipt", None, "unsealed_read", ref(e), affected=receive_scope(p))
                continue
            self.positive[k].append((rr, ref(e)))
        for k, rows in self.positive.items():
            rows.sort(key=lambda pair: (pair[0].complete_us, pair[0].work.attempt_seq))
            trace.check("duplicate", len(rows) == 1, "duplicate_media", *(r for _, r in rows))
        for address, obj in objects.items():
            if len(valid[address]) != 1:
                broken.add(raw_path(obj.record.raw))
                trace.check("receipt", None, "validator_inventory", address,
                            affected=receive_scope(raw_path(obj.record.raw)))
        hashes = {}
        for e in trace[c.Coverage]:
            r = e.record
            s = r.session
            p = s.connection, ("relay_to_viewer" if r.endpoint != "relay" else
                               "viewer_to_relay" if s.connection else "source_to_relay")
            if p not in hashes:
                hashes[p] = tuple(inventory(rows[p]) for rows in (raw, completed, validated))
            terminal = trace.by_ref.get(r.irreversible_terminal)
            early = bool(terminal and terminal.at_us <= r.through_us and r.no_future_ingress
                         and r.settled in settled and terminal.header.role in trace.seals
                         and (getattr(terminal.record, "participant", None) == r.endpoint or
                              getattr(getattr(terminal.record, "binding", None), "session", None) == s)
                         and terminal.record.kind in ("Fence", "Entry")
                         and (getattr(terminal.record, "action", None) == "terminal" or
                              getattr(terminal.record, "cause", None) == "disconnect")
                         and all(x.at_us <= r.through_us for x in raw[p]+validated[p]))
            seal = trace.seals.get(e.header.role)
            ok = (s == sessions.get(p[0]) and r.endpoint == endpoint(s, p[1])
                  and p not in broken and r.clock_verified and r.contiguous
                  and all(x.at_us >= r.from_us for x in raw[p])
                  and r.through_us <= e.at_us and
                  r.from_us <= trace.time.t0_us and seal and seal.through_us >= r.through_us
                  and r.attempted == r.persisted == len(raw[p])
                  and hashes[p] == (r.raw_inventory, r.object_inventory, r.validations)
                  and all(x.header.role in trace.seals for x in raw[p]+completed[p]+validated[p])
                  and (not r.irreversible_terminal or early))
            if trace.check("coverage", True if ok else None, "false_seal", ref(e),
                           affected=receive_scope(p, r.horizon)):
                self.covered[p, r.horizon].append((e, early))

    def lookup(self, k, horizon, when):
        rows = self.positive.get(k, ())
        covers = self.covered[path(k), horizon]
        cover = next((ref(e) for e, early in covers if early or e.record.through_us >= when), None)
        if rows and rows[0][0].complete_us <= when:
            return "present", *rows[0], cover
        return ("missing" if cover else "unknown"), None, None, cover
