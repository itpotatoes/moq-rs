"""C2 receiver evidence, independent of sending, policy and ACKs.

W3 supplies decoded object boundaries (end-exclusive absolute raw offsets).
A raw read may contain multiple objects. Completion uses the first read reaching
the end of the declared body, even when parsing or validation finishes later.
"""
from dataclasses import dataclass

from i1.common import digest, encode, integer, require
from i2 import schema as c


@dataclass(frozen=True)
class Frame:
    work: c.PhysicalKey
    stream: int
    start: int
    size: int


@dataclass(frozen=True)
class Part:
    stream: int
    start: int
    end: int
    kind: str  # prefix, header, body, partial_prefix/header/body
    ref: c.Ref
    frame: Frame | None = None


@dataclass(frozen=True)
class Endpoint:
    """Independent W3 framing and opportunity ledger, pinned by W5."""
    session: c.Session
    direction: str
    through: int
    parts: tuple[Part, ...]
    # Empty bindings mean proved unbound, with the actual withdrawal/setup Ref.
    opportunities: tuple[tuple[c.OpportunityKey, tuple[c.Incarnation, ...], c.Ref], ...]

    def digest(self):
        return digest(encode([self.session.as_dict(), self.direction, self.through,
            [[p.stream, p.start, p.end, p.kind, p.ref.as_dict(),
              [p.frame.work.as_dict(), p.frame.stream, p.frame.start, p.frame.size] if p.frame else None]
             for p in self.parts],
            [[key.as_dict(), [b.as_dict() for b in bindings], ref.as_dict()]
             for key, bindings, ref in self.opportunities]]))


@dataclass(frozen=True)
class Fence:
    armed: int
    through: int
    attempted_io: int
    streams: tuple  # (raw id, final cursor) from W3 terminal inventory
    completed: int
    validated: int
    clock_verified: bool
    # Resolved by W5 against actual endpoint shutdown, join and terminal events.
    terminal: c.Ref | None = None
    irreversible_us: int | None = None
    settled: c.Ref | None = None
    settled_us: int | None = None
    ingress_through: int | None = None
    stop_cause: str | None = None
    native: tuple | None = None  # (native Ref, io_seq, stream, time, action, cursor, length, result)
    children_ok: bool = False


def valid_result(action, n, result):
    if action == "read":
        return n > 0 and result == "ok"
    return n == 0 and result in {"accept": ("ok",), "reset": ("drain", "withdrawal"), "eof": ("fin",),
                                 "abort": ("cancel", "drain", "read_error")}.get(action, ())


def track(key):
    if key.media == "visual":
        return f"pc.t{(key.tier-1)//2}.{'base' if key.tier % 2 else 'enh'}"
    return "tick" if key.media == "tick" else f"view.v{key.viewer}"


def _hash(rows):
    return digest(encode([[ref.as_dict(), at, r.as_dict()] for ref, at, r in rows]))


def raw(session, direction, x, binding=None):
    """Expand the W4 native reader observation with its original return time."""
    r = c.RawIO(c.RawStream(session, direction, x["stream"]), x["io_seq"], x["action"],
                x["cursor"], x["length"], binding, x["result"])
    return integer(x["actual"]), r


class Receiver:
    """One endpoint data direction. Incomplete proof never creates a negative."""
    def __init__(self, session, direction, expected_header, rows, seal, fence, frames, bindings, endpoint=None, endpoint_sha256=None, *, withdrawals=(), v1_resets=()):
        self.session, self.direction, self.header = session, direction, expected_header
        self.fence = f = fence
        self.errors = set()
        self.positive = {}
        self.bindings = set(bindings)
        require(expected_header.run == session.run and all(
            b.session == session and b.data_direction == direction for b in self.bindings),
            "receiver binding scope")
        require(integer(f.armed) <= integer(f.through), "receiver interval")
        self.ingress = f.through if f.ingress_through is None else integer(f.ingress_through, f.armed, f.through)
        if f.ingress_through is None or f.stop_cause not in ("drain", "closed") or not f.children_ok:
            self.errors.add("admission or child gap")
        self.opportunities = {}
        frames = tuple(frames)
        if (endpoint is None or (endpoint.session, endpoint.direction) != (session, direction)
                or endpoint.digest() != endpoint_sha256 or endpoint.through < f.through):
            self.errors.add("unsealed endpoint")
            endpoint = None
        else:
            for key, members, ref in endpoint.opportunities:
                require(key not in self.opportunities and isinstance(ref, c.Ref) and
                        all(b in self.bindings and b.track == track(key) for b in members),
                        "opportunity inventory")
                self.opportunities[key] = set(members)
        rows = tuple(rows)
        if seal is None or seal.header != expected_header or seal.through_us < f.through:
            self.errors.add("seal")
        else:
            try:
                if not seal.verify(rows):
                    self.errors.add("loss")
            except ValueError:
                self.errors.add("journal")
        io, bodies, validations = [], [], []
        for e in rows:
            if e.header != expected_header:
                self.errors.add("foreign")
                continue
            r = e.record
            if isinstance(r, c.RawIO):
                raw_stream, target = r.raw, io
            elif isinstance(r, c.ReceiveComplete):
                raw_stream, target = r.raw, bodies
            elif isinstance(r, c.Validation):
                b = r.receipt.work.binding
                raw_stream = c.RawStream(b.session, b.data_direction, r.receipt.stream)
                target = validations
            else:
                continue
            if (raw_stream.session, raw_stream.direction) != (session, direction):
                continue
            upper = self.ingress if isinstance(r, c.RawIO) and r.action == "accept" else f.through
            if not f.armed <= e.at_us <= upper:
                self.errors.add("clock")
            target.append((c.Ref(expected_header.role, e.seq), e.at_us, r))

        native_hash = digest(encode([[ref.as_dict(), *values] for ref, *values in f.native or ()]))
        self.inventory = (digest(encode([native_hash, _hash(io)])), _hash(bodies), _hash(validations))
        self.persisted = len(io)
        require(integer(f.attempted_io) >= self.persisted, "inverted IO counts")
        if (len(io), len(bodies), len(validations)) != (f.attempted_io, f.completed, f.validated):
            self.errors.add("counts")
        reads, cursors, ended, last, bindings_by_id = {}, {}, set(), {}, {}
        native = {fact[1]: fact for fact in f.native or ()}
        self.raw_refs = {}
        if f.native is None or len(native) != len(f.native) or len(native) != f.attempted_io:
            self.errors.add("native count")
        ambiguous = set()
        for i, (ref, at, r) in enumerate(io, 1):
            sid = r.raw.stream
            fact = native.get(r.io_seq)
            if (not fact or fact[0].role != self.header.role or
                    fact[2:] != (sid, at, r.action, r.cursor_B, r.length_B, r.result)):
                self.errors.add("native join")
                ambiguous.add(sid)
            else:
                self.raw_refs[ref] = fact[0]
            if not valid_result(r.action, r.length_B, r.result):
                self.errors.add("impossible return")
                ambiguous.add(sid)
            if r.result == "withdrawal" and not (
                    session.connection == 1 and direction == "relay_to_viewer" and
                    self.header.role == "v0" and (sid, r.cursor_B, at) in withdrawals):
                self.errors.add("unproved withdrawal")
                ambiguous.add(sid)
            proved = (r.result == "read_error" and self.header.fixture == c.Fixture.LIFE_B
                      and self.header.role == "v1" and session.connection == 2 and direction == "relay_to_viewer"
                      and r.cursor_B == 0 and (sid, 0, at) in v1_resets)
            if r.action == "abort" and r.result != "drain" and not proved:
                self.errors.add("child interrupted")
            if (i != r.io_seq or at < last.get(sid, 0) or sid in ended or
                    sid % 4 != (3 if direction == "relay_to_viewer" else 2)):
                self.errors.add("raw order")
                if at < last.get(sid, 0) or sid in ended or sid % 4 != (3 if direction == "relay_to_viewer" else 2):
                    ambiguous.add(sid)
            last[sid] = at
            if r.binding is not None:
                if r.binding not in self.bindings or bindings_by_id.setdefault(sid, r.binding) != r.binding:
                    self.errors.add("alias")
                    ambiguous.add(sid)
            if r.action == "accept":
                if sid in cursors or r.cursor_B or r.length_B:
                    self.errors.add("accept")
                    ambiguous.add(sid)
                cursors[sid] = 0
                continue
            if cursors.get(sid) != r.cursor_B:
                self.errors.add("cursor")
                ambiguous.add(sid)
            if r.action in ("reset", "abort", "eof"):
                if r.length_B:
                    self.errors.add("terminal cursor")
                ended.add(sid)
            elif not r.length_B:
                self.errors.add("empty read")
            else:
                reads[ref] = (sid, at, r.cursor_B, r.cursor_B+r.length_B)
                cursors[sid] = r.cursor_B+r.length_B
        if (set(cursors) != ended or len(f.streams) != len(cursors) or
                dict(f.streams) != cursors):
            self.errors.add("terminal inventory")

        # Every returned byte participates exactly once. Body offsets are
        # independently sealed by the parser, including a zero-byte suffix.
        offsets, stage, observed = {}, {}, []
        for part in endpoint.parts if endpoint else ():
            sid = part.stream
            kind = part.kind.removeprefix("partial_")
            partial = kind != part.kind
            x = part.frame
            end = cursors.get(sid)
            ok = (isinstance(part.ref, c.Ref) and end is not None and
                  stage.get(sid, "prefix") == kind and part.start == offsets.get(sid, 0) and
                  part.start <= part.end <= end and (not partial or part.end == end) and
                  (part.end > part.start or partial) and (x is not None) == (kind == "body"))
            # diagnostic_prefix() encodes the 2-byte WT uni stream type
            # (0x54) followed by the one-byte session varint 0.
            if kind == "prefix":
                ok &= part.end < 3 if partial else part.end == 3
            if x is not None:
                observed.append(x)
                ok &= ((x.stream, x.start) == (sid, part.start) and
                       (part.end < x.start+x.size if partial else part.end == x.start+x.size))
            if not ok:
                self.errors.add("partition")
                ambiguous.add(sid)
            offsets[sid] = part.end
            stage[sid] = "done" if partial else "body" if kind == "header" else "header"
        if tuple(observed) != frames:
            self.errors.add("frame join")
            ambiguous.update(x.stream for x in (*observed, *frames))
        if any(offsets.get(sid, 0) != cursor or stage.get(sid) == "body" for sid, cursor in cursors.items()):
            self.errors.add("partition tail")
        # The independent declared-object inventory includes partial suffixes.
        declared, ends = {}, {}
        for x in frames:
            b, sid = x.work.binding, x.stream
            key = sid, x.work.location
            if (b not in self.opportunities.get(x.work.logical, ()) or x.work.logical.slot_id != expected_header.slot_id or
                    key in declared or sid not in cursors or x.start < ends.get(sid, 0) or
                    x.start > cursors.get(sid, -1) or bindings_by_id.setdefault(sid, b) != b):
                self.errors.add("declaration")
                ambiguous.add(sid)
            ends[sid] = integer(x.start)+integer(x.size, 1, 262144)
            if ends[sid] <= cursors.get(sid, -1):
                declared[key] = x
        # A zero-byte pre-alias failure cannot conceal a complete object.
        # Any unexplained nonempty stream needs independent framing evidence.
        if any(cursor > ends.get(sid, 0) and stage.get(sid) != "done" for sid, cursor in cursors.items()):
            self.errors.add("unparsed bytes")
        complete = {}
        for ref, at, r in bodies:
            sid = r.raw.stream
            x = declared.pop((sid, r.location), None)
            q = reads.get(r.last_read)
            if (not x or not q or q[:2] != (sid, at) or x.size != r.length_B or
                    not q[2] < x.start+x.size <= q[3]):
                self.errors.add("last raw read")
                continue
            complete[ref] = c.ReceiptRef(x.work, sid, ref, at)
        if declared:
            self.errors.add("missing completion")
        for ref, at, v in validations:
            r = v.receipt
            if complete.get(r.complete) != r:
                self.errors.add("validation binding")
                continue
            complete.pop(r.complete)
            if (v.valid and not self.errors.intersection({"seal", "journal", "clock"})
                    and r.stream not in ambiguous and f.clock_verified):
                self.positive.setdefault(r.work.logical, []).append(r)
        if complete:
            self.errors.add("missing validation")
        if f.clock_verified is not True:
            self.errors.add("clock")
        self.irreversible = (f.terminal is not None and f.settled is not None and
                             f.terminal != f.settled and f.irreversible_us is not None and
                             f.settled_us is not None and f.stop_cause == "closed" and
                             f.armed <= f.irreversible_us <= self.ingress and f.irreversible_us <=
                             f.settled_us <= f.through and
                             all(at <= f.irreversible_us for _, at, r in io if r.action == "accept") and
                             all(at <= f.settled_us for _, at, _ in io+bodies+validations))
        if any(x is not None for x in (f.terminal, f.irreversible_us, f.settled, f.settled_us)) and not self.irreversible:
            self.errors.add("terminal proof")

    def horizon(self, schedule, timeline, name):
        key, f = schedule.key, self.fence
        cutoff = {"deadline": schedule.deadline_us, "O": timeline.observation_us, "D": timeline.drain_us}[name]
        require(key.slot_id == self.header.slot_id and timeline.fixture == self.header.fixture
                and key.media != "picture" and schedule.t0_us == timeline.t0_us and
                (0 if key.viewer is None else key.viewer+1) == self.session.connection and
                (key.media == "report") == (self.direction == "viewer_to_relay") and
                schedule.scheduled_us < timeline.observation_us-700000, "receiver opportunity")
        ok = (not self.errors and key in self.opportunities and f.armed <= schedule.scheduled_us and
              (self.ingress >= cutoff or self.irreversible))
        coverage = c.Coverage(self.session, self.header.role, name, f.armed, self.ingress,
                              f.attempted_io, self.persisted,
                              *self.inventory, f.terminal, f.settled, f.clock_verified,
                              ok, self.irreversible)
        hits = sorted(self.positive.get(key, ()), key=lambda r: r.complete_us)
        return coverage, tuple(hits), ("present" if hits and hits[0].complete_us <= cutoff
                                      else "missing" if ok else "unknown")

def native_fence(role, rows, seal, disposal=None):
    """Join W3's IO task and terminal cursors to W4's independent raw hooks.

    rows are (seq, at, kind, fields) for one verified local session. The
    actual admission stop precedes the task join. Disposal is a separate
    settlement witness and never dates an earlier end of admission.
    """
    one, accepts, cursors, starts, spans = {}, {}, {}, {}, {}
    submitted, returned, native = [], [], []
    previous = 0
    children_ok = True
    for seq, at, kind, x in rows:
        previous = integer(seq, previous+1)
        if kind in ("io_start", "io_end") and x["work"] != "uni":
            continue
        if kind in ("i2_arm", "io_start", "io_end", "i2_ingress_end",
                    "receiver_inventory", "connection_end", "i2_accept_stop"):
            require(kind not in one, "duplicate endpoint boundary")
            one[kind] = seq, at, x
        elif kind == "raw_accept":
            require(x["stream"] not in accepts, "duplicate raw accept")
            accepts[x["stream"]] = at
        elif kind == "input_span" and x["stream"] is not None:
            submitted.append((x["stream"], x["cursor"], x["read_at"], x["read"] or 0, x["error"]))
        elif kind == "i2_raw":
            sid = x["stream"]
            require(integer(x["io_seq"]) == len(native)+1 and integer(x["actual"]) <= at
                    and valid_result(x["action"], integer(x["length"]), x["result"]), "native result")
            native.append((c.Ref(role, seq), x["io_seq"], sid, x["actual"], x["action"],
                           x["cursor"], x["length"], x["result"]))
            if x["action"] == "accept":
                require(sid not in starts, "duplicate reader")
                starts[sid] = x["actual"]
            elif x["action"] != "abort" or x["result"] == "read_error":
                returned.append((sid, x["cursor"], x["actual"], x["length"],
                                 x["action"] in ("reset", "abort")))
            if x["action"] in ("abort", "reset", "eof"):
                require(sid not in spans, "duplicate read end")
                spans[sid] = x["cursor"]
        elif kind == "rx_terminal":
            require(x["stream"] not in cursors, "duplicate terminal")
            cursors[x["stream"]] = x["cursor"]
            children_ok &= not (x.get("error") or x.get("cancelled"))
        elif kind == "rx_aborted":
            raise ValueError("unsettled raw reader")
    require({"i2_arm", "io_start", "io_end", "i2_ingress_end", "receiver_inventory"} <= one.keys(),
            "missing endpoint boundary")
    _, armed, _ = one["io_start"]
    _, end, exit_row = one["io_end"]
    _, logged, stop = one.get("i2_accept_stop", (None, end, dict(actual=end, cause="missing")))
    admission = integer(stop["actual"], armed, end)
    require(admission <= logged <= end, "late admission boundary")
    children_ok &= not (exit_row.get("cancelled") or exit_row.get("error"))
    _, at, raw_end = one["i2_ingress_end"]
    _, last, inventory = one["receiver_inventory"]
    require(one["i2_arm"][1] <= armed <= end <= at <= seal["through"] and
            end <= last <= seal["through"] and
            seal["status"] in ("closed", "drain_stop", "reset") and not seal["lost"], "IO coverage")
    require(accepts.keys() == starts.keys() == cursors.keys() and cursors == spans and
            all(armed <= t <= end and armed <= starts[i] <= admission for i, t in accepts.items()) and
            sorted(submitted) == sorted(returned), "independent raw inventory")
    require(raw_end["streams"] == len(cursors) and raw_end["open"] == 0 and
            inventory["readers"] == inventory["validations"] == inventory["aliases"] == 0,
            "receiver resources")
    terminal = (None,)*4
    if disposal is not None:
        require("connection_end" in one, "terminal missing")
        n, terminal_at, terminal_row = one["connection_end"]
        require(terminal_row["closed"] is True and armed <= terminal_at <= disposal.at <= seal["through"]
                and disposal.ref.role == role and disposal.at >= max(at, last), "terminal order")
        if stop.get("closed_observed") is True and stop["cause"] == "closed":
            n, terminal_at = one["i2_accept_stop"][0], admission
        terminal = (c.Ref(role, n), terminal_at, disposal.ref, disposal.at)
    return Fence(armed, seal["through"], raw_end["attempted"], tuple(sorted(cursors.items())),
                 inventory["reads"], inventory["attested"], inventory["clock"] == "CLOCK_MONOTONIC",
                 *terminal, ingress_through=admission if "i2_accept_stop" in one else None, stop_cause=stop["cause"],
                 native=tuple(native), children_ok=children_ok)
