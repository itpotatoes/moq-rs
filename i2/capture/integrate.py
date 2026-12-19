"""Offline join of sealed I2 role journals. No authority or packet-to-media inference."""
import struct
from collections import Counter, defaultdict
from dataclasses import dataclass, replace
from hashlib import sha256

from i1.common import digest, encode, integer, require
from i2 import schema as c
from i2.replay import Journal
from i2.replay.sub import binding_digest, TIERS
from . import native, receiver, storage, telemetry, transport


def cancellation(cap, opened, cancelled):
    """Only a proved first raw v1 acquisition can fence lifecycle B."""
    from i2.replay.evidence import ref
    key = opened.record.opportunity
    if (cap.attempt.slot.fixture != c.Fixture.LIFE_B or key != cancelled.record.opportunity
            or key.viewer != 1 or key.media != "visual" or key.index < 4):
        return
    rows = cap.rows["relay"]

    def seq(event):
        return cap.native_ref[ref(event)].seq

    polls = [e for e in rows if isinstance(e.record, c.Poll)]
    acquired = [e for e in polls if e.record.stage == "Open" and e.record.result == "acquired"
                and e.record.work.logical.viewer == 1 and e.record.work.logical.media == "visual"
                and e.record.work.logical.index >= 4]
    if not acquired:
        return
    first = min(acquired, key=seq)
    target = first.record.work
    admissions = [e for e in rows if isinstance(e.record, c.Admission)]
    proof = [e for e in admissions if e.record.work == target]
    if not (target.logical == key and len(proof) == 1
            and seq(proof[0]) < seq(first) < seq(opened) < seq(cancelled)
            and proof[0].at_us <= first.record.start.at_us <= first.at_us <= opened.at_us <= cancelled.at_us
            and not any(e.record.work == target and e.record.stage == "Prefix" for e in polls)):
        return
    return first, admissions, polls


def prove_v1_reset(cap, sid, end, spans):
    """Reconcile a provisional v1 read error with the sealed sender reset."""
    from i2.replay.evidence import ref
    rows = cap.rows["relay"]
    signals = indexed(((e.record.signal, e) for e in rows if isinstance(e.record, c.Barrier)), "duplicate B signal")
    fence = signals.get("cancel_v1")
    opened = signals.get("open_before_prefix")
    result = opened and fence and cancellation(cap, opened, fence)
    require(result, "missing B cancellation")
    first, _, polls = result
    work = first.record.work
    require(sid == first.record.stream and work.binding.session.connection == 2
            and cap.physical.get((2, sid, 0, "relay_to_viewer")) == work
            and cap.bindings.get((2, work.binding.alias)) == work.binding, "B stream binding")
    resets = [e for e in polls if e.record.stage == "Reset" and e.record.stream == sid]
    sent = [(seq, x) for seq, _, kind, x in cap.links["relay", 2]
            if kind == "reset" and x["stream"] == sid]
    require(len(resets) == len(sent) == 1, "missing B reset")
    event, (seq, x) = resets[0], sent[0]
    r = event.record
    require(r.work == work and r.result == "reset" and r.cursor_B == x["cursor"] == x["object"] == 0
            and x["reset"] and x["code"] == 0x10c
            and cap.native_ref[ref(fence)].seq < cap.native_ref[ref(event)].seq < seq
            and fence.at_us <= r.start.at_us == x["issued"] <= end["actual"], "B reset sender")
    reads = [s for s in spans if s["stream"] == sid]
    require(len(reads) == 1 and reads[0]["reset_code"] == 0x10c and reads[0]["error"]
            and reads[0]["cursor"] == end["cursor"] == 0 and reads[0]["read_at"] == end["actual"]
            and end["action"] == "abort" and end["result"] == "read_error", "B reset receiver")
    return sid, 0, end["actual"]


def seal(header, events, through, status="closed"):
    counts = Counter(e.record.kind for e in events)
    h = sha256(header.dumps())
    for event in events:
        h.update(event.journal_row())
    n = len(events)
    s = c.Seal(header, n, n, tuple(c.KindCount(k, v, v) for k, v in sorted(counts.items())),
               (), through, h.hexdigest(), status)
    require(s.verify(events), "normalized seal")
    return Journal(tuple(events), s, digest(s.dumps()))


@dataclass(frozen=True)
class Native:
    rows: tuple
    seal: dict
    pin: str

    @classmethod
    def load(cls, path, attempt, role, pin, ledger=None):
        rows = []
        s = storage.native(path, attempt.run, role, pin, lambda *r: rows.append(r), audit_loss=True)
        if ledger is not None:
            files = []
            for child in sorted(path.iterdir()):
                require(child.is_file() and not child.is_symlink(), "native artifact")
                with child.open("rb") as file:
                    h = sha256()
                    while buf := file.read(1 << 20):
                        h.update(buf)
                    files.append([child.name, file.tell(), h.hexdigest()])
            ledger.finish_native(role, sum(f[1] for f in files), digest(encode(files)))
        return cls(tuple(rows), s, pin)


def indexed(items, reason):
    result = {}
    for key, value in items:
        require(key not in result, reason)
        result[key] = value
    return result


def endpoint(n):
    return f"v{n-1}" if n else "shared"


def direction(n, relay):
    return (("viewer_to_relay", "relay_to_viewer") if n else
            ("source_to_relay", "relay_to_source"))[relay]


def order(x, domain="relay"):
    return c.Order(x["order"]["at_us"], x["order"]["seq"], domain)


def disposal_digest(session, way, native_ref, at, tail):
    return digest(encode(["i2_disposal", session.as_dict(), way, native_ref.as_dict(), at, tail]))


def varint(n):
    integer(n, 0, 16383)
    return bytes([n]) if n < 64 else (0x4000 | n).to_bytes(2, "big")


def subscription(run, request, track, start, target):
    """Independent canonical draft-16 SUBSCRIBE including parameter ID deltas."""
    require(start in ("LargestObject", "AbsoluteStart"), "start filter")
    def field(value):
        return varint(len(value))+value
    where = b"\x02" if start == "LargestObject" else b"\x03"+varint(target)+b"\0"
    body = (varint(request)+b"\x03"+field(b"i2")+field(run.encode())+field(b"media")+
            field(track.encode())+bytes.fromhex("03100110408001")+field(where))
    return (b"\x03"+len(body).to_bytes(2, "big")+body).hex()


def groups(x):
    if type(x) is list:
        return tuple(x)
    bits = x["bits"]
    require(len(bits) == 14 and all(0 <= integer(w) < 2**32 for w in bits)
            and bits[-1] < 16, "availability bitmap")
    return tuple(i for i in range(420) if bits[i//32] & (1 << (i % 32)))


def loc(value):
    return None if value is None else c.Location(*value)


def native_binding(session, x):
    n = session.connection
    return c.Incarnation(session, direction(n, not n), direction(n, bool(n and not x["report"])),
                         x["id"], x["id"], x["inc"], x["track"])


def writer_ends(rows):
    following, stops, terminal = {}, {}, None
    for _, when, kind, fields in reversed(rows):
        if kind in ("revoke", "connection_end", "child_terminal"):
            terminal = fields.get("order", {}).get("at_us", when)
        stream = fields.get("stream")
        if stream is None:
            continue
        if kind == "poll":
            stop = stops.get(stream)
            if terminal is not None and (stop is None or terminal < stop):
                stop = max(fields["end"], terminal)
            following[fields["poll"]] = stop
            stops[stream] = fields["start"]
        elif kind == "sub_poll_span" and fields["stage"] in ("Finish", "Reset"):
            stops[stream] = fields["order"]["at_us"]
    return following


def complete_controls(rows, *, interrupted=False):
    """Check outgoing FIFO prefixes including the last unpaired enqueue.

    Reader decodes are reconciled independently across the two peers.
    One writer owns at most one message until the last byte is accepted.
    """
    from collections import deque
    queue = deque()
    active = offered = None
    for _, _, kind, x in rows:
        if kind == "control_offer" and x["cursor"]:
            if active is None or active[2] != x["wire"] or offered is not None:
                return False
            offered = x["length"]
        elif kind == "control_progress" and offered is not None:
            offered -= x["accepted"]
        elif kind == "control":
            stage = x["stage"]
            key = x["name"], x["request"], x["hex"]
            if stage == "enqueue":
                queue.append(key)
            elif stage == "dequeue":
                if active is not None or not queue or queue.popleft() != key:
                    return False
                active = key
            elif stage == "encoded":
                if active != key or offered != 0:
                    return False
                active = offered = None
            elif interrupted and stage == "encode_failed":
                if active != key or offered is None or offered <= 0:
                    return False
                active = offered = None
            elif interrupted and stage == "enqueue_failed":
                if active or queue:
                    return False
            elif stage != "decoded":
                return False
    return not queue and active is None


def reader_peak(rows):
    live = set()
    peak = 0
    for _, _, kind, x in rows:
        if kind == "raw_accept":
            require(x["stream"] not in live, "duplicate reader")
            live.add(x["stream"])
            peak = max(peak, len(live))
        elif kind in ("rx_end", "rx_aborted"):
            require(x["stream"] in live, "unowned reader")
            live.remove(x["stream"])
    require(not live and peak <= 16384, "reader capacity")
    return peak


class Capture:
    """Native ordinals address the sealed inputs. Dispatch has a dense prefix
    in each derivative. All other records have explicit native provenance.
    """

    def __init__(self, attempt, timeline, sources, *, auxiliary_failures=()):
        self.attempt, self.time, self.sources = attempt, timeline, sources
        self.spec = c.expectations(attempt.slot.fixture, attempt.slot.arm)
        self.connections = (1,) if attempt.slot.fixture == c.Fixture.PRESSURE else range(4)
        require(set(sources) == {"relay", *map(endpoint, self.connections)}, "role inventory")
        self.headers = {r: c.Header.for_attempt(attempt, r) for r in sources}
        from .loss import losses, auxiliary_loss
        self.losses = losses(attempt, sources) + tuple(
            auxiliary_loss(attempt, *row) for row in auxiliary_failures)
        require(len({x.role for x in self.losses}) == len(self.losses), "duplicate loss seal")
        self.incomplete = None
        self.unjoined = {}
        try:
            self._normalize(attempt, sources)
        except (ValueError, KeyError, IndexError) as exc:
            if not self.losses:
                raise
            # A prefix may end inside any cross-role join. Do not invent
            # downstream facts, or promote the prefix to a successful run.
            self.incomplete = str(exc) or type(exc).__name__

    def _normalize(self, attempt, sources):
        self.rows, self.addresses, self.sessions, self.bindings = {}, {}, {}, {}
        self.links, self.native_ref = defaultdict(list), {}
        self.dispatch, self.samples, self.fifo = [], {}, {}
        self.controls, self.requests, self.teardown = {}, {}, set()
        self.jobs, self.receipts, self.work = {}, {}, {}
        self.meters, self.physical, self.complete = {}, {}, {}
        self.installs, self.gates, self.joins = {}, {}, {}
        self.issues = []
        self.withdrawals = defaultdict(set)
        self.v1_resets = set()
        self.projected = set()
        for role, source in sources.items():
            require(source.seal["id"] == ["mv.i2.native.1", attempt.run, role], "source identity")
            count = 0
            for seq, at, k, x in source.rows:
                if "connection" in x:
                    n = x["connection"]
                    require(n in self.connections and role in ("relay", endpoint(n)), "connection scope")
                    self.links[role, n].append((seq, at, k, x))
                if "dispatch_seq" in x:
                    count += 1
                    require(x["dispatch_seq"] == count, "dispatch gap")
                    self.dispatch.append((role, seq, at, k, x))
                    if k == "ReportSample":
                        self.samples[x["viewer"], x["index"]] = x
                    elif k == "GateInput":
                        key = x["key"]
                        self.gates[key["viewer"], key["index"], key["tier"]] = c.Ref(**x["validation"])
                    elif k == "Join" and x["state"] == "activated":
                        self.joins[x["viewer"], x["picture"]] = c.Ref(role, count)
                if k == "sub_fifo":
                    require((role, x["ordinal"]) not in self.fifo, "duplicate FIFO")
                    self.fifo[role, x["ordinal"]] = x
            self.rows[role] = [None]*count
        self.pair()
        self.control_plane()
        for role, n, *problem in self.issues:
            if problem[0] == "control_unknown":
                continue
            # Make control loss visible to Wire even when replayed outside derive.
            seq, at, _, _ = self.links[role, n][-1]
            self.put(role, seq, at, c.Sample("safety", at, n, False,
                     digest(encode(problem)), c.Ref(role, seq)), producer="W4")
        self.serving()
        self.writers()
        self.readers()
        self.decisions()
        self.audit()

    def put(self, role, native_seq, at, record, seq=None, producer="W3"):
        rows = self.rows[role]
        if seq is None:
            rows.append(None)
            seq = len(rows)
        require(rows[seq-1] is None, "derivative collision")
        rows[seq-1] = c.Event(self.headers[role], seq, at, producer, record)
        ref = c.Ref(role, seq)
        self.native_ref[ref] = c.Ref(role, native_seq)
        return ref

    def journals(self):
        require(not self.losses, "incomplete native evidence")
        return self.derivatives()

    def derivatives(self):
        require(not getattr(self, "incomplete", None), "unjoined native prefix")
        result = {}
        for role, events in self.rows.items():
            s = self.sources[role].seal
            # The derivative contains the exact surviving prefix. Its seal
            # must retain the native failure and its independently scoped gap.
            loss = next((x for x in self.losses if x.role == role), None)
            journal = seal(self.headers[role], events, s["through"], "closed" if loss else s["status"])
            if loss:
                n = len(events)
                gap = replace(loss.gap, first_seq=n+1, last_seq=n+s["lost"])
                counts = journal.seal.counts + (c.KindCount("schema_error", s["lost"], 0),)
                failed = replace(journal.seal, attempted=gap.last_seq, losses=(gap,), counts=counts, status="failed")
                journal = Journal(journal.rows, failed, digest(failed.dumps()))
            result[role] = journal
        return result

    def pair(self):
        self.pair_links()
        transport.readbacks(self.attempt.slot, [e.record for rows in self.rows.values() for e in rows
                                               if e and isinstance(e.record, c.SessionReadback)])

    def pair_links(self):
        for n in self.connections:
            ids = []
            for role in (endpoint(n), "relay"):
                rows = self.links[role, n]
                sessions = [x["session"] for _, _, k, x in rows if k == "connection"]
                require(len(sessions) == 1 and all(x["session"] == sessions[0] for _, _, _, x in rows),
                        "local session")
                ids.append(sessions[0])
            session = self.sessions[n] = c.Session(self.attempt.run, n, *ids)
            sides = []
            for role in (endpoint(n), "relay"):
                self.addresses[role, ids[int(role == "relay")]] = n
                rows = self.links[role, n]
                bindings = indexed(((x["id"], native_binding(session, x)) for _, _, k, x in rows
                                    if k == "bind"), "duplicate incarnation")
                sides.append(bindings)
                only = indexed(((k, (seq, at, x)) for seq, at, k, x in rows
                                if k in ("sub_readback", "limits", "control_priority")), "duplicate setup")
                seq, at, x = only["sub_readback"]
                require(x["valid"] and x["relay"] == (role == "relay") and
                        only["control_priority"][2]["installed"] == 2147483647 and
                        x["limits"] == [only["limits"][2][k] for k in ("local", "peer_limit")], "readback")
                live = []
                for request, (incoming, track) in x["bindings"].items():
                    b = bindings[int(request)]
                    require(track == b.track and incoming == (b.data_direction == direction(n, role != "relay")),
                            "binding readback")
                    live.append(b)
                record = c.SessionReadback(session, "relay" if role == "relay" else "client",
                    *x["limits"], *x["grants"], len(x["namespace"]), len(x["media"]), len(x["publish"]),
                    binding_digest(live))
                self.put(role, seq, at, record)
            if sides[0].keys() != sides[1].keys():
                self.issues.append(("relay", n, "unpaired_binding"))
            require(all(sides[0][i] == sides[1][i] for i in sides[0].keys() & sides[1].keys()),
                    "binding disagreement")
            self.bindings.update({(n, i): b for i, b in (sides[0] | sides[1]).items()})


    def control_plane(self):
        messages, versions, setup = {}, {}, {}
        sent, decoded = defaultdict(list), defaultdict(list)
        self.control_bytes = {}
        self.accepted = {}
        for (role, n), rows in self.links.items():
            failed = [(seq, x) for seq, _, k, x in rows if k == "control"
                      and x["stage"] in ("encode_failed", "enqueue_failed")]
            interrupted = len(failed) == 1 and complete_controls(rows, interrupted=True)
            if not complete_controls(rows):
                if not interrupted:
                    self.issues.append((role, n, "control_prefix"))
            deltas = defaultdict(list)
            cursor = end = 0
            offers, outgoing = [], []
            teardown = False
            for seq, at, k, x in rows:
                if k == "control_offer":
                    require(x["cursor"] == cursor == end, "control offer cursor")
                    require(len(bytes.fromhex(x["wire"])) == x["length"], "encoded length")
                    end = cursor+x["length"]
                    if cursor:
                        offers.append((seq, cursor, end, x["wire"]))
                    if not cursor:
                        setup[n, role] = x["length"]
                elif k == "control_progress":
                    require(x["cursor"] == cursor and x["offered"] == end-cursor, "control progress")
                    amount = integer(x["accepted"], 0, end-cursor)
                    if offers and amount:
                        deltas[offers[-1][0]].append((c.Ref(role, seq), at, amount))
                    cursor += amount
                elif k == "sub_target":
                    teardown = x["teardown"]
                elif k == "sub_request":
                    self.requests[n, x["id"], x["action"]] = (x, teardown)
                elif k == "i2_decision":
                    versions[n, x["version"]["picture"]] = c.IntentVersion(**x["version"])
                elif k == "control" and x["stage"] == "decoded":
                    decoded[n, endpoint(n) if role == "relay" else "relay"].append(x["hex"])
                elif k == "control" and x["stage"] == "dequeue":
                    outgoing.append((x["name"], x["request"], x["hex"]))
                elif k == "control" and x["stage"] in ("encoded", "encode_failed"):
                    if x["stage"] == "encoded":
                        sent[n, role].append(x["hex"])

                elif k == "control" and x["stage"] in ("enqueue", "enqueue_failed"):
                    key = n, role, x["name"], x["request"]
                    require(key not in messages, "ambiguous control attempt")
                    messages[key] = (x["order"]["seq"], x["hex"])
            broken = interrupted and failed[0][1]["stage"] == "encode_failed"
            if interrupted:
                seq, failure = failed[0]
                peer = self.links[endpoint(n) if role == "relay" else "relay", n]
                prefix = failure["hex"][:2*(cursor-offers[-1][1])] if broken else ""
                terminals = [x for _, _, k, x in peer if k == "control_terminal"]
                closed = all(any(k == "connection_end" and x["closed"] for _, _, k, x in side)
                             for side in (rows, peer))
                revoked = any(i >= seq and k == "revoke" and x["cause"] == failure["stage"]
                              for i, _, k, x in rows)
                if terminals:
                    require(len(terminals) == 1 and terminals[0]["incomplete"] and
                            prefix.startswith(terminals[0]["prefix"]), "peer terminal prefix")
                if not (revoked and closed and (terminals or any(k == "control_eof"
                        and x["buffered"] == 0 for _, _, k, x in peer))):
                    self.issues.append((role, n, "control_unknown", seq))
            if cursor != end and not broken:
                self.issues.append((role, n, "partial control", cursor, end))
            if len(offers) != len(outgoing) or len(sent[n, role])+int(broken) != len(offers):
                self.issues.append((role, n, "control_inventory"))
            for (seq, lo, hi, raw), (name, request, expected) in zip(offers, outgoing):
                require(expected == raw, "control writer bytes")
                self.control_bytes[n, role, name, request] = (seq, tuple(deltas[seq]))
        for n, role in sent.keys() | decoded.keys():
            if sent[n, role] != decoded[n, role]:
                self.issues.append((role, n, "control_peer_order"))
        names = dict(Retire="retire", Subscribe="add", Unsubscribe="remove", Publish="publish", RequestError="error",
                     SubscribeOk="ok", PublishOk="ok", PublishDone="done", RequestOk="namespace",
                     PublishNamespace="namespace", PublishNamespaceDone="namespace",
                     PublishNamespaceCancel="namespace", RequestsBlocked="requests_blocked")
        for (role, n), rows in self.links.items():
            session = self.sessions[n]
            relay = role == "relay"
            for seq, at, k, x in rows:
                if k == "setup" and x["stage"] in ("encoded", "decoded"):
                    sender = "relay" if x["side"] == "server" else endpoint(n)
                    way = direction(n, sender == "relay")
                    ref = c.ControlRef(session, way, None, way, 1)
                    event = c.Control(None, None, None, "setup", "decode" if x["stage"] == "decoded" else "encoded",
                        c.Order(at, seq, "transport"), setup[n, sender], None, None, None, None, None, None, ref)
                    self.put(role, seq, at, event)
                    continue
                if k not in ("control", "allocate", "sub_terminal", "sub_tombstone", "refused"):
                    continue
                o = order(x, "relay" if relay else "viewer")
                if k == "allocate":
                    i, stage = x["id"], "allocate"
                    b = self.bindings.get((n, i))
                    name = "PublishNamespace" if not b else "Publish" if b.track.startswith("view.") else "Subscribe"
                elif k == "control":
                    i, name, stage = x["request"], x["name"], x["stage"]
                    stage = "decode" if stage == "decoded" else stage
                elif k == "sub_tombstone":
                    i, name, stage = x["id"], "Retire", "tombstone"
                elif k == "refused":
                    i, name, stage = x["limit"], "RequestsBlocked", "blocked"
                else:
                    i, name, stage = x["id"], "PublishDone" if x["cause"] == "terminal" else "Cancel", "terminal"
                sender = (endpoint(n) if relay else "relay") if stage == "decode" else role
                way = direction(n, sender == "relay")
                action = "cancel" if name == "Cancel" else names[name]
                b = None if action in ("namespace", "requests_blocked") else self.bindings.get((n, i))
                if b is None and action not in ("namespace", "requests_blocked"):
                    self.issues.append((role, n, "unbound_control", seq))
                    continue
                if stage in ("terminal", "blocked", "tombstone"):
                    number, wire = o.seq, ""
                else:
                    if (n, sender, name, i) not in messages:
                        self.issues.append((role, n, "unpaired_control", seq))
                        continue
                    number, wire = messages[n, sender, name, i]
                    require(x.get("hex", wire) == wire, "control bytes changed")
                initiator = b.initiator if b else "source_to_relay" if action == "namespace" else way
                reference = c.ControlRef(session, initiator, i, way, number+1)
                origin = {"ok": "add", "error": "add", "done": "remove"}.get(action, action)
                request, teardown = self.requests.get((n, i, origin), ({}, False))
                target = request.get("target") if not teardown else None
                if not request and action == "add" and b.track in TIERS:
                    target = 0
                version = versions.get((n, target)) if target and not teardown else None
                start = request.get("start") if action == "add" else None
                if start:
                    require(wire == subscription(self.attempt.run, i, b.track, start, target),
                            "SUBSCRIBE wire options")
                if action == "remove" and request:
                    raw = varint(i)
                    require(wire == (b"\x0a"+len(raw).to_bytes(2,"big")+raw).hex(), "UNSUBSCRIBE wire")
                requested = c.Location(target, 0) if start == "AbsoluteStart" else None
                if stage in ("enqueue", "enqueue_failed") and request and action == origin:
                    require(x["order"] == request["order"] and TIERS[b.track] == request["tier"],
                            "control enqueue binding")
                if stage == "decode" and action in ("ok", "error", "done"):
                    stage = "response"
                event = c.Control(b, target, version, action, stage, o, 0 if stage == "allocate" else len(bytes.fromhex(wire)),
                    None, start, requested, True if start else None, 128 if start else None,
                    "publisher" if start else None, reference)
                ref = self.put(role, seq, o.at_us, event)
                self.controls[n, i, action, stage] = ref
                if stage == "enqueue_failed":
                    self.accepted[ref] = ()
                if stage in ("encoded", "encode_failed") and (n, sender, name, i) in self.control_bytes:
                    self.accepted[ref] = self.control_bytes[n, sender, name, i][1]
                if teardown and stage == "encoded":
                    self.teardown.add(ref)

    def audit_sub(self, kinds):
        def stamp(x):
            return x["order"]["at_us"], x["order"]["seq"]
        def values(kind):
            return (x for _, _, x in kinds[kind])
        publications = defaultdict(list)
        for x in values("sub_publication"):
            publications[tuple(x["key"])].append(x)
        gates = indexed((((e["key"]["index"], e["key"]["tier"]), e)
                         for _, _, _, k, e in self.dispatch if k == "GateInput"
                         and e["key"]["viewer"] == 0 and e["valid"]), "duplicate visual gate")
        stages = ["ingress_registered", "empty_subgroup", "visible", "complete", "validated"]
        for key, events in publications.items():
            events.sort(key=stamp)
            require([x["stage"] for x in events] == stages[:len(events)] and
                    all(stamp(a) < stamp(b) for a, b in zip(events, events[1:])), "publication stages")
            if len(events) == len(stages):
                gate = gates.pop(key, None)
                at, seq = stamp(events[-1])
                require(gate and stamp(gate) == (at, seq+1), "publication gate")
                proof = self.rows["relay"][gate["validation"]["seq"]-1].record
                require(gate["validation"]["role"] == "relay" and isinstance(proof, c.Validation)
                        and proof.valid and proof.validated_us <= at
                        and proof.receipt.work.logical.viewer is None
                        and (proof.receipt.work.logical.index, proof.receipt.work.logical.tier) == key,
                        "publication validation")
        require(not gates, "missing publication")
        expected = {(x["id"], x["key"][0]): x for x in values("sub_admission")}
        eligible, offered = {}, {}
        for x in values("sub_offer"):
            if x["state"] in ("eligible", "offered"):
                index = eligible if x["state"] == "eligible" else offered
                key = x["id"], x["group"]
                require(key in expected and key not in index and x["tier"] == expected[key]["key"][1],
                        "offer identity")
                index[key] = stamp(x)
        require(eligible.keys() == offered.keys() == expected.keys(), "offered inventory")
        for key, x in expected.items():
            require(eligible[key] < offered[key] < stamp(x), "offer order")
        terminals = indexed(((x["id"], x) for x in values("sub_terminal")), "duplicate terminal")
        fences = {}
        for x in values("sub_fence"):
            fences[x["id"]] = stamp(x)
            if x["cause"] != "removal":
                cause = terminals.pop(x["id"], None)
                require(cause and cause["cause"] == x["cause"] and stamp(cause) < stamp(x),
                        "withdrawal cause")
        require(not terminals, "unfenced terminal")
        for x in values("sub_permission"):
            require(stamp(expected[x["id"], x["key"][0]]) < stamp(x)
                    and stamp(x) < fences.get(x["id"], (self.time.drain_us+1, 0))
                    and stamp(x)[0] <= self.time.drain_us, "permission interval")
        for x in values("sub_join"):
            if x["latched"]:
                ref = self.joins[0, x["group"]]
                join = self.rows[ref.role][ref.seq-1].record
                at, seq = stamp(x)
                require((join.order.at_us, join.order.seq) == (at, seq+1), "SUB activation")

    def serving(self):
        for seq, at, k, x in self.links.get(("relay", 1), ()):
            if k not in ("sub_publication", "sub_install", "sub_fence", "sub_offer"):
                continue
            o = order(x)
            if k == "sub_publication":
                group, tier = x["key"]
                r = c.Publication(self.attempt.run, tier, x["stage"], group, loc(x["location"]),
                                  loc(x["high"]), x["track_seq"], o)
            else:
                i = x["id"]
                b = self.bindings[1, i]
                if k == "sub_install":
                    require((1, i, "add") in self.requests and (1, i, "add", "decode") in self.controls,
                            "installation without decoded request")
                    request, _ = self.requests[1, i, "add"]
                    expected = [request["target"], 0] if request["start"] == "AbsoluteStart" else None
                    require(x["start"] == request["start"] and x["tier"] == TIERS[b.track] and
                            x["requested"] == expected, "SUB installation")
                    avail = self.put("relay", seq, o.at_us, c.Availability(b, x["track_seq"],
                                     groups(x["available"]), groups(x["skipped"])))
                    r = c.Install(b, request["target"], self.controls[1, i, "add", "decode"], x["start"],
                                  loc(x["high"]), loc(x["lower"]) or c.Location(0, 0), x["track_seq"], o, avail)
                elif k == "sub_fence":
                    cause = x["cause"]
                    action, stage = (("remove", "decode") if cause == "removal" else
                                     ("done" if cause == "terminal" else "cancel", "terminal"))
                    require((1, i, action, stage) in self.controls, "fence without control")
                    r = c.Fence(b, cause, self.controls[1, i, action, stage], o, x["track_seq"])
                else:
                    r = c.GroupOffer(b, x["group"], x["state"], "serving", o)
            ref = self.put("relay", seq, o.at_us, r)
            if k == "sub_install":
                self.installs[x["id"]] = ref

    def key(self, n, job, attempt):
        alias, group, obj = job
        b = self.bindings[n, alias]
        media = "tick" if b.track == "tick" else "visual" if b.track in TIERS else "report"
        logical = c.OpportunityKey(self.attempt.slot.stable_id, n-1 if n else None, media,
                                   group if media == "visual" else obj, TIERS.get(b.track))
        return c.PhysicalKey(logical, b, attempt, c.Location(group, obj))

    def writers(self):
        attempts = {}
        for role, _, _, k, x in self.dispatch:
            if k == "Admission":
                w = x["work"]
                n = w["binding"]["session"]["connection"]
                attempts[n, w["binding"]["alias"], w["location"]["group"]] = w["attempt_seq"]
        for (role, n), rows in self.links.items():
            for _, _, k, x in rows:
                if k == "sub_admission":
                    attempts[n, x["id"], x["key"][0]] = x["attempt"]
            spans = indexed(((x["poll"], x) for _, _, k, x in rows if k == "sub_poll_span"
                             and "poll" in x), "duplicate span")
            opened = indexed((((x["alias"], x["group"]), x["stream"]) for _, _, k, x in rows
                              if k == "open"), "repeated stream")
            offers, polls, abandoned, charges = {}, defaultdict(list), {}, {}
            # A pending application write is exposed only until the next
            # physical operation on this stream or a recorded cancellation.
            following = writer_ends(rows)
            for seq, at, k, x in rows:
                if k == "offer":
                    job = tuple(x["job"])
                    alias, group, obj = job
                    require(job not in offers, "duplicate offer")
                    w = self.key(n, job, attempts.get((n, alias, group), seq))
                    require(w.logical.media == x["class"] and w.binding.data_direction == direction(n, role == "relay"),
                            "writer route")
                    offers[job] = at, x["n"], x["lock_order"]
                    self.work[n, job] = w
                    if x["class"] == "visual" and (not n or self.spec.fixture == c.Fixture.PRESSURE):
                        o = order(x, "transport")
                        self.put(role, seq, o.at_us, c.Admission(w, None, None, None, o))
                elif k in ("open_cancel", "abandon"):
                    abandoned[tuple(x["job"])] = at, x["lock_order"]
                elif k == "sub_admission":
                    group, tier = x["key"]
                    w = self.work[n, (x["id"], group, 0)]
                    install = self.installs[x["id"]]
                    require(self.rows[role][install.seq-1].record.order == c.Order(**x["install"], domain="relay")
                            and w.logical.tier == tier, "installation identity")
                    o = order(x)
                    self.put(role, seq, o.at_us, c.Admission(w, install, self.joins[n-1, group],
                                                           self.gates[n-1, group, tier], o))
                elif k in ("writer_charge", "sub_charge"):
                    alias = x["alias"] if k == "writer_charge" else x["id"]
                    job = alias, x["group"], 0
                    w = self.work[n, job]
                    resource = "writer" if k == "writer_charge" else "sub_job"
                    o = order(x, "relay" if role == "relay" else "transport")
                    tag = resource, job
                    if k == "sub_charge":
                        require(x["bytes"] == offers[job][1] and w.attempt_seq == x["attempt"],
                                "SUB charge identity")
                    if x["action"] == "acquire":
                        require(tag not in charges and x.get("size", x.get("bytes")) == offers[job][1], "charge")
                        charges[tag] = seq
                        charge = seq
                    else:
                        charge = charges.pop(tag)
                    self.put(role, seq, o.at_us, c.Charge(w, resource, charge, x["action"], offers[job][1], o))
                elif k == "poll":
                    job = x["alias"], x["group"], x["object"]
                    w = self.work[n, job]
                    span = spans.pop(x["poll"])
                    require((span["stage"], span["cursor"], span["end"], span["order"]["at_us"],
                             span["id"], span["result"]) == (x["stage"], x["cursor"], x["end"], x["start"],
                              x["alias"], x["result"]), "span identity")
                    if span["key"] is not None:
                        require(tuple(span["key"]) == (job[1], w.logical.tier), "span key")
                    opening = x["stage"] == "Open"
                    state = x["result"]
                    if state == "positive":
                        state = "acquired" if opening else "progress"
                    sid = opened[job[:2]] if state == "acquired" else x["stream"]
                    accepted = 0 if opening else x["accepted"]
                    require(accepted == span["accepted"] and span["offered"] == (0 if opening else x["offered"]),
                            "span bytes")
                    if sid is not None:
                        require(opened[job[:2]] == sid, "acquired stream")
                        self.physical[n, sid, job[2], w.binding.data_direction] = w
                    o = order(span, "relay" if role == "relay" else "transport")
                    crossed = x["start"] <= self.time.drain_us < x["end"]
                    p = c.Poll(w, x["stage"], sid, o, x["end"], 0 if opening else x["cursor"],
                               span["offered"], accepted, state, crossed, accepted if crossed else 0)
                    # W4 consumes raw wire offsets and Quinn lock ordinals.
                    # W5 consumes the application cursor within this object.
                    used = sum(p.accepted_B for _, _, p in polls[job] if p.stage == "Application")
                    if x["stage"] == "Application":
                        p = replace(p, cursor_B=used)
                    ref = self.put(role, seq, p.end_us, p)
                    raw = replace(p, start=c.Order(x["start"], x["lock_order"] or seq, "transport"),
                                  cursor_B=x["cursor"], offered_B=x["offered"])
                    polls[job].append((x["poll"], ref, raw))
                    stop = following.get(x["poll"])
                    continuous = x["live"] and (p.result != "pending" or stop is not None)
                    for e in telemetry.exposures(ref, p, x["live"], stop, continuous):
                        self.put(role, seq, at, e, producer="W4")
                elif k == "sub_poll_span" and x["stage"] in ("Finish", "Reset"):
                    obj = x["object"]-int(x["stage"] == "Finish")
                    job = x["id"], x["group"], max(obj, 0)
                    if job not in offers and obj > 0:
                        job = (*job[:2], obj-1)
                    w = self.work[n, job]
                    p = c.Poll(w, x["stage"], x["stream"], order(x, "relay" if role == "relay" else "transport"),
                               x["end"], x["cursor"], 0, 0, x["result"], x["crosses_D"], 0)
                    self.put(role, seq, p.end_us, p)
                elif k == "reset":
                    for job in offers:
                        if opened.get(job[:2]) == x["stream"] and job[2] == x["object"]:
                            abandoned[job] = at, x["lock_order"]
            require(not spans and not charges, "unsettled writers")
            # A sealed abandonment proves precisely the unsubmitted suffix.
            # No send-failure inference for an accepted partial application.
            for seq, at, k, x in rows:
                if k not in ("abandon", "open_cancel", "reset"):
                    continue
                for job, end in abandoned.items():
                    w = self.work[n, job]
                    if end[0] != at or w.logical.media != "report" or (role, job[2]) not in self.fifo:
                        continue
                    if k == "reset" and (opened.get(job[:2]) != x["stream"] or job[2] != x["object"]):
                        continue
                    if k != "reset" and tuple(x["job"]) != job:
                        continue
                    if any(p.accepted_B for _, _, p in polls[job] if p.stage == "Application"):
                        continue
                    sample = self.samples[n-1, job[2]]
                    fail = c.ReportFailure(n-1, job[2], "send", k, c.Ref(role, sample["dispatch_seq"]))
                    self.put(role, seq, at, fail, producer="W2")
            self.jobs[role, n] = tuple(transport.Job(self.work[n, job], at, size, tuple(polls[job]),
                abandoned.get(job, (None,))[0], lock, abandoned.get(job, (None, None))[1])
                for job, (at, size, lock) in offers.items())

    def readers(self):
        ingress = indexed((((role, x["session"], x["stream"], x["object"]), x["dispatch_seq"])
                         for role, _, _, k, x in self.dispatch if k == "Ingress"), "repeated ingress")
        resets = indexed((((role, x["session"], tuple(x["key"])), x["dispatch_seq"])
                          for role, _, _, k, x in self.dispatch if k == "IngressReset"), "repeated reset")
        for (role, n), rows in self.links.items():
            session = self.sessions[n]
            way = direction(n, role != "relay")
            offsets, ordinal, previous = Counter(), Counter(), Counter()
            last, headers, reads = {}, {}, {}
            for seq, at, k, x in rows:
                sid = x.get("stream")
                if sid is None:
                    continue
                raw = c.RawStream(session, way, sid)
                if k == "i2_raw" and x["action"] != "read":
                    ordinal[sid] += 1
                    r = c.RawIO(raw, ordinal[sid], x["action"], offsets[sid], 0, None, x["result"])
                    dest = None
                    if n == 0 and role == "relay" and x["action"] in ("reset", "abort", "eof"):
                        h = headers.get((sid, 0))
                        if h and h["alias"] != 1:
                            binding = self.bindings[0, h["alias"]]
                            key = h["group"], TIERS[binding.track]
                            dest = resets.pop((role, x["session"], key), None)
                            if dest is not None:
                                require(previous[sid, 0] < h["length"] and (role, n, sid, 0) not in self.complete,
                                        "reset after complete body")
                                r = replace(r, binding=binding)
                    self.put(role, seq, x["actual"], r, dest)
                elif k == "i2_raw":
                    reads[sid] = x
                elif k == "header":
                    headers[sid, x["object"]] = x
                elif k == "payload":
                    obj = x["object"]
                    h = headers[sid, obj]
                    w = self.physical[n, sid, obj, way]
                    require(w.binding.alias == h["alias"] and w.location == c.Location(h["group"], obj)
                            and h["length"] == x["remaining"]+x["bytes"], "wire object")
                    length = x["bytes"]-previous[sid, obj]
                    previous[sid, obj] = x["bytes"]
                    end = h["body_start"]+x["bytes"]
                    read = reads[sid]
                    require(read["actual"] == x["read"] and length > 0 and
                            read["cursor"] <= end-length < end <= read["cursor"]+read["length"], "raw payload")
                    ordinal[sid] += 1
                    event = c.RawIO(raw, ordinal[sid], "payload", offsets[sid], length, w.binding, "ok")
                    last[sid, obj] = self.put(role, seq, x["read"], event)
                    offsets[sid] += length
                elif k == "receipt":
                    self.complete[role, n, sid, x["object"]] = (seq, x["read"])
            for (sid, obj), h in headers.items():
                key = role, n, sid, obj
                if key not in self.complete:
                    continue
                seq, at = self.complete[key]
                w = self.physical[n, sid, obj, way]
                read = last[sid, obj]
                require(previous[sid, obj] == h["length"] and self.rows[role][read.seq-1].at_us == at,
                        "body suffix")
                done = c.ReceiveComplete(c.RawStream(session, way, sid), w.location, read, at, h["length"])
                dest = ingress.pop((role, h["session"], sid, obj), None)
                ref = self.put(role, seq, at, done, dest)
                self.receipts[ref] = c.ReceiptRef(w, sid, ref, at)
                self.complete[key] = ref
            for seq, at, k, x in rows:
                if k not in ("attestation", "sub_validation"):
                    continue
                ref = self.complete[role, n, x["stream"], x.get("object", 0)]
                receipt = self.receipts[ref]
                valid = x["valid"] if k == "sub_validation" else x["error"] is None
                when = x.get("validated", at)
                require(receipt.complete_us == x["read"], "validator clock")
                self.put(role, seq, when, c.Validation(receipt, valid, "attested" if valid else "invalid", when))
        require(not ingress and not resets, "unjoined dispatch read")

    def decisions(self):
        commits, triggers = defaultdict(list), {}
        for role, _, _, k, x in self.dispatch:
            if k == "ReportCommit" and x["first"] is None:
                commits[role, x["viewer"]].append(dict(index=x["index"], order=x["order"],
                    record=dict(role=role, seq=x["dispatch_seq"])))
            if k == "DecisionTrigger":
                version = x["version"]
                triggers[role, version["viewer"], version["picture"]] = x
        for role, seq, at, k, fields in self.dispatch:
            x = dict(fields)
            i = x.pop("dispatch_seq")
            if k in ("ScheduleClose", "AnchorCoverage"):
                # Auxiliary dispatch witnesses retain their ordinals. Coverage
                # is evaluated from the sealed raw rows, never from this digest.
                self.put(role, seq, at, c.Sample("resource", at, None, True, digest(encode(fields)),
                         c.Ref(role, seq)), i, "W4")
                continue
            if k in ("Ingress", "IngressReset"):
                continue
            if k == "ReportValidation":
                rr = self.receipts[c.Ref(**x["receipt"])]
                valid = x["valid"]
                if valid:
                    report = x["record"]
                    sample = self.samples[x["viewer"], x["index"]]
                    require(sample["mask"] == report["mask"] and report["read_us"] == rr.complete_us and
                            report["run"] == int(self.attempt.run, 16), "report join")
                row = c.Validation(rr, valid, "attested" if valid else "invalid", at)
            elif k == "Validation":
                rr = self.receipts[c.Ref(**x["receipt"]["complete"])]
                require(rr.stream == x["receipt"]["stream"] and rr.complete_us == x["receipt"]["complete_us"],
                        "validation identity")
                w = rr.work
                require(x["receipt"]["work"] == dict(session=w.binding.session.relay_session,
                    job=[w.binding.alias, w.location.group, w.location.object]), "upstream work identity")
                row = c.Validation(rr, x["valid"], x["reason"], x["validated_us"])
            else:
                if k == "DecisionTrigger" and x["history"] is not None:
                    # W2 seals the entire immutable refresh prefix. Verify it
                    # before projecting W5's cutoff slice. Keep eligibility
                    # words unchanged for independent replay.
                    v = x["version"]["viewer"]
                    refresh = triggers[role, v, x["refresh"]]
                    h = x["history"]
                    full = sorted((r for r in commits[role, v] if r["order"]["seq"] <
                                   refresh["order"]["seq"]), key=lambda r: r["index"])

                    def prefix(records):
                        return dict(high_water_seq=max((r["order"]["seq"] for r in records), default=0),
                                    slice_sha256=digest(encode(records)))

                    require(h == refresh["history"] and h == dict(h, **prefix(full)), "native history")
                    filtered = [r for r in full if r["order"]["at_us"] <= x["cutoff_us"]]
                    x["history"] = dict(h, **prefix(filtered))
                if k == "Intent":
                    # Retain the more specific native lag label in the source journal.
                    reason = x["reason"]
                    if reason in ("full", "allbase", "blind"):
                        x["reason"] = reason.upper()
                    elif reason in ("lag0", "lag1", "lag2", "dated", "dated_recovery"):
                        x["reason"] = "usable"
                if k == "Generation":
                    key = x["schedule"]["key"]
                    if key["viewer"] is None and (key["media"] == "picture" or
                                                   self.spec.fixture == c.Fixture.PRESSURE):
                        # One source generation is shared by the scheduled clones.
                        for viewer in reversed(range(len(self.connections)-1 or 1)):
                            schedule = dict(x["schedule"], key=dict(key, viewer=viewer))
                            row = c.Generation.loads(encode(dict(kind=k, **dict(x, schedule=schedule))))
                            self.put(role, seq, at, row, i if not viewer else None, "W2")
                        continue
                if k in ("Admission", "Charge"):
                    w = x["work"]
                    b = w["binding"]
                    n = b["session"]["connection"]
                    actual = self.key(n, (b["alias"], w["location"]["group"], 0), w["attempt_seq"])
                    require(actual.logical.as_dict() == w["logical"] and actual.binding.request == b["request"]
                            and actual.binding.incarnation == b["incarnation"] and
                            actual.binding.session.relay_session == b["session"]["relay_session"], "dispatch work")
                    x["work"] = actual.as_dict()
                    if k == "Admission":
                        require(x["install"] == dict(role="persistent", seq=b["request"]+1), "persistent lease")
                        x["install"] = None
                        # W2 recorded both ends while holding the viewer. The
                        # independent replay verifies the actual last prerequisite.
                        ready = c.Order(**x.pop("ready"))
                        # Dispatch ordinals are independent of native meter ordinals.
                        evidence = c.Ref("dispatch."+role, i)
                        self.put(role, seq, at, c.Sample("writer", ready.at_us, n, True,
                                 digest(ready.dumps()), evidence), producer="W4")
                if k == "ReportCommit":
                    sample = self.samples[x["viewer"], x["index"]]
                    if x["receipt"] is not None:
                        x["generation"] = sample["generation"]
                    else:
                        fifo = self.fifo[role, x["index"]]
                        generation = self.rows[role][x["generation"]["seq"]-1].record
                        payload = struct.pack("<BBHIQQQ", 1, x["viewer"], sample["mask"], x["index"],
                                              int(self.attempt.run, 16), generation.schedule.scheduled_us,
                                              generation.generated_us)
                        require(bytes(fifo["bytes"]) == payload and order(fifo, "viewer").as_dict() == x["order"]
                                and x["validation"] == dict(role=role, seq=sample["dispatch_seq"]) and
                                self.fifo[role, x["index"]]["id"] == next(b.report_id for b in self.spec.bindings
                                    if b.viewer == x["viewer"] and b.report_id is not None),
                                "FIFO proof")
                require(k in {t.__name__ for t in c.PRODUCERS["W2"]}, "unknown dispatch event")
                row = getattr(c, k).loads(encode(dict(kind=k, **x)))
            self.put(role, seq, at, row, i, producer="W2")

    def receiver_fence(self, role, n):
        rows = self.links[role, n]
        closed = any(k == "i2_accept_stop" and x["cause"] == "closed" for _, _, k, x in rows)
        meter = self.meters.get((role, n))
        disposal = meter[0].disposal if closed and meter else None
        return receiver.native_fence(role, rows, self.sources[role].seal, disposal)

    def endpoint(self, role, n, opportunities):
        """Produce the pin candidate from the W3 parser, never from receive success."""
        src, rows = self.sources[role], self.links[role, n]
        way = direction(n, role != "relay")
        fence = self.receiver_fence(role, n)
        cursors, parts, offsets = dict(fence.streams), [], Counter()
        for seq, _, k, x in rows:
            if k not in ("prefix_read", "header"):
                continue
            sid = x["stream"]
            ref = c.Ref(role, seq)
            if k == "prefix_read":
                parts.append(receiver.Part(sid, 0, 3, "prefix", ref))
                offsets[sid] = 3
                continue
            start = x["body_start"]
            w = self.physical[n, sid, x["object"], way]
            require(w.binding.alias == x["alias"] and w.location.group == x["group"], "object declaration")
            frame = receiver.Frame(w, sid, start, x["length"])
            parts.append(receiver.Part(sid, offsets[sid], start, "header", ref))
            end = start + frame.size
            kind = "body" if end <= cursors[sid] else "partial_body"
            offsets[sid] = min(end, cursors[sid])
            parts.append(receiver.Part(sid, start, offsets[sid], kind, ref, frame))
        for seq, _, k, x in rows:
            if k != "sub_reset" and not (k == "rx_terminal" and x.get("drain_stop")
                    and not x.get("error") and x["cursor"] == cursors[x["stream"]]):
                continue
            sid = x["stream"]
            if offsets[sid] == cursors[sid] and offsets[sid] > 3:
                continue
            if k == "rx_terminal" and offsets[sid] == 0 and cursors[sid] >= 3:
                continue  # No independent complete WT prefix.
            phase = "partial_header" if offsets[sid] >= 3 else "partial_prefix"
            parts.append(receiver.Part(sid, offsets[sid], cursors[sid], phase, c.Ref(role, seq)))
        # Unexplained suffixes cannot prove an absence. Receiver checks all
        # offsets against the independent raw IO and terminal cursors.
        return receiver.Endpoint(self.sessions[n], way, fence.through, tuple(parts), tuple(opportunities))

    def receiver(self, role, n, endpoint, pin):
        """C2 uses raw WT offsets and the native session-wide IO ordinal.
        The W5 derivative uses per-stream ordinals and application offsets.
        """
        rows, src = self.links[role, n], self.sources[role]
        fence = self.receiver_fence(role, n)
        way, session = direction(n, role != "relay"), self.sessions[n]
        events, reads, completions = [], defaultdict(list), {}
        header = self.headers[role]

        def emit(at, record):
            events.append(c.Event(header, len(events)+1, at, "W4", record))
            return c.Ref(role, len(events))

        for _, _, k, x in rows:
            if k == "i2_raw":
                at, r = receiver.raw(session, way, x)
                ref = emit(at, r)
                if r.action == "read":
                    reads[r.raw.stream].append((r.cursor_B, r.cursor_B+r.length_B, ref))
        frames = []
        for seq, _, k, x in rows:
            if k != "header":
                continue
            sid = x["stream"]
            w = self.physical[n, sid, x["object"], way]
            frame = receiver.Frame(w, sid, x["body_start"], x["length"])
            frames.append(frame)
            ref = self.complete.get((role, n, sid, x["object"]))
            if ref is None:
                continue
            last, = [r for a, b, r in reads[sid] if a < frame.start+frame.size <= b]
            row = self.rows[role][ref.seq-1]
            completions[ref] = emit(row.at_us, replace(row.record, last_read=last))
        for e in self.rows[role]:
            r = e.record
            if isinstance(r, c.Validation) and r.receipt.complete in completions:
                receipt = replace(r.receipt, complete=completions[r.receipt.complete])
                emit(e.at_us, replace(r, receipt=receipt))
        journal = seal(header, events, fence.through, src.seal["status"])
        bindings = [b for b in self.bindings.values() if b.session == session and b.data_direction == way]
        return receiver.Receiver(session, way, header, events, journal.seal, fence, frames, bindings, endpoint, pin,
                                 withdrawals=self.withdrawals[role, n],
                                 v1_resets=self.v1_resets if (role, n) == ("v1", 2) else ())

    def coverage(self, role, n, rx, schedules):
        """Export path-wide coverage only after the complete C2 opportunity join."""
        from i2.replay.evidence import inventory, path
        way = direction(n, role != "relay")
        require((rx.session, rx.direction) == (self.sessions[n], way) and not rx.errors and
                len(rx.raw_refs) == rx.fence.attempted_io, "receiver proof")
        planned = [s for s in schedules if s.key.media != "picture" and path(s.key) == (n, way)]
        require({s.key for s in planned} == rx.opportunities.keys() and planned, "receiver denominator")
        groups = defaultdict(list)
        for e in self.rows[role]:
            r = e.record
            if isinstance(r, (c.RawIO, c.ReceiveComplete)):
                session, side = r.raw.session, r.raw.direction
            elif isinstance(r, c.Validation):
                b = r.receipt.work.binding
                session, side = b.session, b.data_direction
            else:
                continue
            if (session, side) == (rx.session, way):
                groups[type(r)].append(e)
        io, complete, valid = (groups[k] for k in (c.RawIO, c.ReceiveComplete, c.Validation))
        require(len(complete) == rx.fence.completed and len(valid) == rx.fence.validated, "C2 inventory")
        native_seq, = [seq for seq, _, k, _ in self.links[role, n] if k == "receiver_inventory"]
        early = {}
        if rx.irreversible:
            # Native IO, connection close and post-runtime disposal are
            # distinct witnesses. Translate both into derivative addresses.
            f = rx.fence
            for field, addr, at in (("irreversible_terminal", f.terminal, f.irreversible_us),
                                    ("settled", f.settled, f.settled_us)):
                pin = disposal_digest(rx.session, way, addr, at, field)
                early[field] = self.put(role, addr.seq, at, c.Sample("resource", at, n, True, pin, addr),
                                        producer="W4")
            early["through_us"] = f.settled_us
        for name in ("deadline", "O", "D"):
            coverage, _, _ = rx.horizon(max(planned, key=lambda s: s.deadline_us), self.time, name)
            if coverage.contiguous:
                record = replace(coverage, attempted=len(io), persisted=len(io), raw_inventory=inventory(io),
                                 object_inventory=inventory(complete), validations=inventory(valid), **early)
                self.put(role, native_seq, rx.fence.through, record, producer="W4")

    def meter(self, role, n, established, terminal, *, infrastructure=(), cancellations=None,
              witnesses, balances, proxied):
        """Replay writer and post-runtime tails. Missing lock or disposal is fatal."""
        from i2.replay.evidence import inventory
        require((role, n) not in self.projected, "repeated meter direction")
        way = direction(n, role == "relay")
        log = native.MeterLog(self.sessions[n], role, self.time.drain_us, infrastructure=infrastructure,
                              cancellations=cancellations)
        for row in self.sources[role].rows:
            if row[3].get("connection") == n or row[2] in ("i2_tail", "i2_disposal", "i2_disposals"):
                log.put(*row)
        jobs = self.jobs[role, n]
        early = (witnesses.get("terminal_fence"), witnesses.get("irreversible_us"))
        inv = log.inventory(way, jobs, early if early[1] is not None else None)
        grid = log.grid(inv, self.time.t0_us, established, terminal)
        if way != "relay_to_source":
            self.projected.add((role, n))
            classes, tail = defaultdict(list), []
            for delta in inv.deltas():
                ref = self.put(role, log.disposal.ref.seq, delta.order.at_us, delta, producer="W4")
                group = tail if delta.order.at_us > self.time.drain_us else classes[delta.work.logical.media]
                group.append(self.rows[role][ref.seq-1])
            cuts = {}
            for media in (("report",) if way == "viewer_to_relay" else ("visual", "tick")):
                cut = inv.cut(media)
                # Keep native spans and hash inside MeterLog. W5 independently
                # hashes its class-specific normalized events, including Refs.
                projected = replace(cut, ranges_sha256=inventory(classes[media]))
                ref = self.put(role, log.disposal.ref.seq, self.time.drain_us, projected, producer="W4")
                cuts[ref] = cut
            settlement, result = log.settlement(way, jobs, cuts, witnesses, balances, proxied)
            # Native sequence numbers are never derivative addresses. Keep
            # a distinct, direction-bound witness even for an empty cut.
            disposal = log.disposal
            witness = disposal_digest(self.sessions[n], way, disposal.ref, disposal.at, inventory(tail))
            target = self.put(role, disposal.ref.seq, disposal.at,
                              c.Sample("resource", disposal.at, n, True, witness, disposal.ref), producer="W4")
            settlement = replace(settlement, after_D_sha256=inventory(tail), transport_disposal=target)
            self.put(role, log.end_summary.seq, max(log.disposal.at, self.time.drain_us), settlement, producer="W4")
        else:
            require(not jobs, "media on control return")
            result = None
        self.meters[role, n] = log, inv, grid, result
        return self.meters[role, n]

    def writer_prefix(self, role, n):
        """Salvage directly observed offers/accepts without inferring Quinn
        occupancy, retry, disposal, D cuts or transport completeness.
        """
        require((role, n) not in self.projected, "repeated meter direction")
        self.projected.add((role, n))
        by_poll = {pid: ref for job in self.jobs[role, n] for pid, ref, _ in job.polls}
        serial = 0
        for seq, at, kind, x in self.links[role, n]:
            if kind == "offer":
                w = self.work[n, tuple(x["job"])]
                args = None, 0, x["n"], "offer", None
            elif kind == "poll" and x["stage"] == "Application" and x["accepted"]:
                ref = by_poll[x["poll"]]
                p = self.rows[role][ref.seq-1].record
                w, at = p.work, p.end_us
                args = p.stream, p.cursor_B, p.cursor_B+p.accepted_B, "accept", ref
            else:
                continue
            serial += 1
            delta = c.RangeDelta(w, c.Order(at, serial, "transport"), *args)
            self.put(role, seq, at, delta, producer="W4")

    def audit(self):
        """Reconcile supplemental native evidence without inventing W1 record kinds.
        Counts describe the full physical path, not just delivered objects.
        """
        self.lifecycle = {}
        # Joins below this point only check inventories. A missing release
        # on one failed producer must never suppress another owner's audit.
        # No prefix can certify its own terminal or authorize a clean result.
        failed = {x.role: x for x in self.losses}
        for role, source in self.sources.items():
            links = {k: v for k, v in self.links.items() if k[0] == role}
            try:
                self._inventory({role: source}, links)
            except (ValueError, KeyError, IndexError) as exc:
                if role not in failed:
                    raise
                self.unjoined[role] = str(exc) or type(exc).__name__
                for key in links:
                    self.lifecycle.pop(key, None)

    def _inventory(self, sources, links):
        for role, src in sources.items():
            starts = Counter(x["id"] for _, _, k, x in src.rows if k == "task_start")
            ends = Counter(x["id"] for _, _, k, x in src.rows if k == "task_end")
            require(starts == ends and all(v == 1 for v in starts.values()), "role task join")
            expected = Counter(x["work"] for _, _, k, x in src.rows if k == "task_start")
            permits = Counter(x["work"] for _, _, k, x in src.rows if k == "sub_task" and x["action"] == "birth")
            require(all(permits[k] == count for k, count in expected.items()), "owner permits")
            require(sum(n == role for n, _ in self.links) == permits["session"] and
                    sum(role in ("relay", endpoint(n)) for n, _ in self.bindings) <= 16384, "identity roster")
        for (role, n), rows in links.items():
            kinds = defaultdict(list)
            for seq, at, k, x in rows:
                kinds[k].append((seq, at, x))

            def values(k, key):
                return Counter(x[key] for _, _, x in kinds[k])

            def unique(k, key):
                return indexed(((x[key], x) for _, _, x in kinds[k]), "duplicate "+k)

            def balance(k, field, add):
                live, seen = set(), set()
                for _, _, x in kinds[k]:
                    i = x["id"]
                    if x[field] == add:
                        require(i not in seen, "duplicate owner")
                        live.add(i)
                        seen.add(i)
                    else:
                        require(i in live, "unowned release")
                        live.remove(i)
                require(not live, "outstanding owner")
                return len(seen)

            control_limit = c.Definitions().tasks_per_session
            tasks = balance("sub_task", "action", "birth")
            work, live, peak, owners = Counter(), Counter(), Counter(), {}
            for _, _, x in kinds["sub_task"]:
                category = x["uni"]
                born = x["action"] == "birth"
                if born:
                    owners[x["id"]] = category
                    work[x["work"]] += 1
                else:
                    require(x["action"] == "free" and owners.pop(x["id"]) == category, "task category")
                live[category] += 1 if born else -1
                peak[category] = max(peak[category], live[category])
                require(x["count"] == live[category] <= (16384 if category else control_limit), "task count")
            require(work["session"] == work["meter"] == 1 and
                    all(work[name] == count for name, count in values("io_start", "work").items()) and
                    work["writer"] >= len(kinds["open"]), "task roster")
            # The monitor outlives the IO meter. The upstream tick driver
            # owns three consumers even before any anchor has arrived.
            require(work["monitor"] == 1 and work["anchor"] == 3*int(role == "relay" and n == 0),
                    "background task roster")
            monitor, = [seq for seq, _, _ in kinds["i2_monitor_end"]]
            started, = [seq for seq, _, _ in kinds["i2_monitor_start"]]
            freed = {x["id"]: seq for seq, _, x in kinds["sub_task"] if x["action"] == "free"}
            for seq, _, x in kinds["sub_task"]:
                if x.get("work") in ("monitor", "session", "anchor", "generator", "relay_clock"):
                    require(freed[x["id"]] > monitor and (x["work"] != "monitor" or seq < started),
                            "early owner release")
            dynamic = n == 1 and self.attempt.slot.arm == c.Arm.SUB
            if role == "relay" and n and not dynamic and self.attempt.slot.fixture != c.Fixture.PRESSURE:
                require(values("PersistentInstall", "id") == Counter(range(2, 66, 2)), "persistent inventory")
            if dynamic and role == "v0":
                require(len(kinds["sub_retire"]) == 1 and
                        values("sub_response", "id") == Counter(x["request"] for _, _, x in kinds["control"]
                            if x["stage"] == "decoded" and x["name"] in ("SubscribeOk", "RequestError", "PublishDone")
                            and x["request"] not in (0, 18)), "response inventory")
            if dynamic and role == "relay":
                expected = Counter((v["picture"], "Anchor" if what == "Anchor" else "Catalogue")
                                   for _, _, _, what, v in self.dispatch
                                   if what in ("Anchor", "CatalogueCommit") and v["viewer"] == 0)
                require(expected == Counter((x["group"], x["input"]) for _, _, x in kinds["sub_join"]),
                        "prerequisite inventory")
                require(Counter(x["group"] for _, _, x in kinds["sub_join"] if x["latched"]) ==
                        Counter(i for v, i in self.joins if v == 0), "latch inventory")
                def orders(kind):
                    return Counter((x["id"], tuple(x["key"]), x["order"]["at_us"], x["order"]["seq"])
                                   for _, _, x in kinds[kind] if x["key"] and x.get("stage") != "Reset")
                require(orders("sub_permission") == orders("sub_poll_span"), "permission inventory")
                admitted = Counter((x["id"], x["key"][0], x["attempt"]) for _, _, x in kinds["sub_admission"])
                for act in ("acquire", "release"):
                    require(admitted == Counter((x["id"], x["group"], x["attempt"])
                            for _, _, x in kinds["sub_charge"] if x["action"] == act), "reservation inventory")
                require(Counter((i, j) for i, j, _ in admitted.elements()) ==
                        Counter((x["id"], x["group"]) for _, _, x in kinds["sub_offer"]
                                if x["state"] == "eligible"), "eligibility inventory")
                self.audit_sub(kinds)
            leases = balance("lease", "add", True)
            subscriptions = {b.request for (leg, _), b in self.bindings.items() if leg == n
                             and b.data_direction == direction(n, role != "relay")
                             and (b.track == "tick" or b.track in TIERS and not dynamic)}
            require({x["id"] for _, _, x in kinds["lease"] if x["add"]} == subscriptions,
                    "subscription lease roster")
            expected_children = sum(x["alias"] != 1 for _, _, x in kinds["header"]) if role == "relay" and not n else 0
            require(work["visual"] == expected_children, "visual child roster")
            producers = values("production_start", "owner")
            require(all(work[k] == producers[k] <= 1 for k in ("generator", "relay_clock")),
                    "generator roster")
            require(values("io_start", "work") == values("io_end", "work") and
                    values("producer_close", "id") == values("join", "id") == values("retire", "id")
                    and kinds["observer_join"] and all(not x["active"] and not x["failed"]
                        for _, _, x in kinds["observer_join"]), "child settlement")
            opened, priorities = unique("open", "stream"), unique("priority", "stream")
            finishes, resets = unique("fin", "stream"), unique("reset", "stream")
            require(unique("stopped", "stream").keys() == finishes.keys(), "observer roster")
            require(not finishes.keys() & resets.keys() and opened.keys() == finishes.keys() | resets.keys(),
                    "stream disposal")
            require(priorities.keys() <= opened.keys() and all(
                x["installed"] == 255-x["wire"] and not x["expiry"] for x in priorities.values()), "priority")
            completed = Counter()
            for _, _, x in kinds["poll"]:
                if x["stage"] == "Application" and x["accepted"]:
                    completed[x["stream"], x["object"]] += x["accepted"]
            require(Counter((sid, obj, count) for (sid, obj), count in completed.items() if sid in finishes)
                    == Counter((x["stream"], x["object"], x["length"]) for _, _, x in kinds["handoff"]
                               if x["stream"] in finishes), "handoff inventory")
            for _, _, x in kinds["handoff"]:
                sid = x["stream"]
                w = self.physical[n, sid, x["object"], direction(n, role == "relay")]
                require(x["priority"] == priorities[sid]["installed"] and
                        w.binding.alias == opened[sid]["alias"], "handoff")
            for sid, x in resets.items():
                code = x["code"]
                require((code == 0x10d and x["issued"] > self.time.drain_us) or code == 0x10c or
                        (code == 0x10e and role == "relay" and n == 1 and self.attempt.slot.arm == c.Arm.SUB
                         and self.bindings[n, opened[sid]["alias"]].track in TIERS), "reset class")
            for _, _, x in kinds["sub_permission"]:
                w = self.work[n, (x["id"], x["key"][0], 0)]
                require((w.attempt_seq, w.logical.tier) == (x["attempt"], x["key"][1]), "SUB poll job")
            fences = unique("sub_fence", "id")
            for _, _, x in kinds["sub_removal"]:
                prior = x["prior_fence"]
                require((prior is None or prior == fences[x["id"]]["order"]) and
                        x["opens"] == values("open", "alias")[x["id"]], "removal fence")
            for _, _, x in kinds["sub_response"]:
                b = self.bindings[n, x["id"]]
                require(x["tier"] == TIERS[b.track] and x["target"] == self.requests[n, b.request, "add"][0]["target"],
                        "SUB response")
                if x["done"] is not None:
                    sent = [o for _, _, kind, o in self.links["relay", n] if kind == "open" and o["alias"] == b.alias]
                    require(x["observed"] <= x["done"][0] == len(sent), "response stream count")
            for _, _, x in kinds["sub_retire"]:
                require(x["count"] == len(kinds["sub_tombstone"]), "retirement inventory")
            for _, _, x in kinds["sub_join"]:
                i = x["group"]
                require(any(what == ("Anchor" if x["input"] == "Anchor" else "CatalogueCommit")
                            and v["viewer"] == 0 and v["picture"] == i and (v["order"]["at_us"], v["order"]["seq"]) == (x["order"]["at_us"], x["order"]["seq"])
                            for _, _, _, what, v in self.dispatch), "SUB prerequisite")
                require(not x["latched"] or (0, i) in self.joins, "SUB latch")
            waiting = {}
            for _, _, x in kinds["sub_wait"]:
                key = tuple(x["key"])
                if x["action"] == "acquire":
                    require(key not in waiting, "double wait")
                    waiting[key] = x["id"]
                else:
                    require(waiting.pop(key) == x["id"], "wait release")
                require(x["refs"] == len(waiting) <= 160 and x["bytes"] <= 2*1024*1024, "wait balance")
            require(not waiting, "unsettled waits")
            self.lifecycle[role, n] = dict(tasks=tasks, reader_peak=reader_peak(rows), control_peak=peak[False], writer_peak=peak[True], leases=leases, opens=len(opened),
                                           resets=len(resets), joins=len(kinds["join"]))
            self.check_readers(role, n, kinds)

    def check_readers(self, role, n, kinds):
        """Cross-check the wire markers against the independent raw ordinal stream.
        A cancel can end an accepted stream before an alias or a header exists.
        """
        def records(k):
            return (x for _, _, x in kinds[k])

        def streams(k):
            return indexed(((x["stream"], x) for x in records(k)), "duplicate "+k)

        side, peer = ("server", "client") if role == "relay" else ("client", "server")
        limits, = records("limits")
        setup = [(x["side"], x["stage"], x["limit"], x["priority"]) for x in records("setup")]
        priority = 2147483647
        require(Counter(setup) == Counter([(side, "encode_start", limits["local"], priority),
            (side, "encoded", limits["local"], priority), (peer, "decoded", limits["peer_limit"], priority)]),
            "setup identity")
        require(Counter(x["work"] for x in records("io_start")) ==
                Counter(x["work"] for x in records("io_join")), "IO joins")
        closed, = records("connection_end")
        monitor, = records("i2_monitor_end")
        require(closed["closed"] and closed["terminal"] == monitor["terminal"], "monitor terminal")
        incoming = direction(n, role != "relay")
        expected = Counter(b.alias for b in self.bindings.values()
                           if b.session.connection == n and b.data_direction == incoming)
        require(expected == Counter(x["id"] for x in records("drained")), "validator drain")
        accepted, finished, aborted = streams("raw_accept"), streams("rx_end"), streams("rx_aborted")
        done, lookup = streams("rx_terminal"), streams("lookup")
        require(accepted.keys() == finished.keys() | aborted.keys() and not finished.keys() & aborted.keys()
                and done.keys() == finished.keys(), "reader lifetime")
        if aborted:
            self.issues.append((role, n, "aborted readers", tuple(sorted(aborted))))
        raw = list(records("i2_raw"))
        require(Counter(x["stream"] for x in raw if x["action"] == "accept") == Counter(accepted.keys()),
                "accept inventory")
        ends = indexed(((x["stream"], x) for x in raw if x["action"] in ("reset", "abort", "eof")),
                       "repeated reader terminal")
        require(ends.keys() == accepted.keys() and all(ends[sid]["cursor"] == x["cursor"]
                for sid, x in done.items()), "terminal cursor")
        spans = [x for x in records("input_span") if x["stream"] is not None]
        observed = [(x["stream"], x["cursor"], x["read_at"], x["read"] or 0, x["error"]) for x in spans]
        actual = [(x["stream"], x["cursor"], x["actual"], x["length"], x["action"] in ("abort", "reset"))
                  for x in raw if x["action"] in ("read", "eof", "reset") or x["result"] == "read_error"]
        # Distinct reader tasks can interleave after the meter lock is released.
        require(Counter(observed) == Counter(actual), "reader span")
        for sid, x in lookup.items():
            b = self.bindings[n, x["alias"]]
            require(sid in accepted and b.data_direction == incoming and b.incarnation == x["inc"]
                    and b.track.startswith("view.") == x["report"], "reader lookup")
        declared = indexed((((x["stream"], x["object"]), x) for x in records("header")), "duplicate header")
        for (sid, _), h in declared.items():
            require((h["alias"], h["group"]) == (lookup[sid]["alias"], lookup[sid]["group"]), "reader group")
        shown = Counter((x["stream"], x["object"]) for x in records("visible"))
        require(all(k in declared and count == 1 for k, count in shown.items()) and
                all((x["stream"], x["object"]) in shown for x in records("receipt")), "object visibility")
        if self.attempt.slot.fixture == c.Fixture.LIFE_B and role == "v1" and n == 2:
            for sid, x in done.items():
                if x["peer_reset"] and ends[sid]["result"] == "read_error":
                    self.v1_resets.add(prove_v1_reset(self, sid, ends[sid], spans))
        resets = streams("sub_reset")
        require(resets.keys() == {sid for sid, x in ends.items() if x["result"] == "withdrawal"},
                "SUB reset inventory")
        for sid, x in resets.items():
            sender = self.links["relay", n]
            sent = [z for _, _, kind, z in sender if kind == "reset" and z["stream"] == sid]
            opened = [z for _, _, kind, z in sender if kind == "open" and z["stream"] == sid]
            require(len(sent) == len(opened) == 1 and sent[0]["reset"] and sent[0]["code"] == 0x10e
                    and sent[0]["cursor"] >= ends[sid]["cursor"] and
                    lookup.get(sid, opened[0])["alias"] == opened[0]["alias"] and
                    any(kind == "sub_fence" and z["id"] == opened[0]["alias"] and
                        z["order"]["at_us"] <= sent[0]["issued"] for _, _, kind, z in sender),
                    "SUB reset sender")
            require(n == 1 and role == "v0" and self.attempt.slot.arm == c.Arm.SUB
                    and x["code"] == 0x10e and lookup.get(sid, {}).get("alias") != 0
                    and done[sid]["peer_reset"] and any(s["stream"] == sid and s.get("reset_code") == 0x10e
                    for s in spans), "SUB reset provenance")
            self.withdrawals[role, n].add((sid, ends[sid]["cursor"], ends[sid]["actual"]))
        for k in ("sub_duplicate", "sub_cancel", "sub_writer_terminal"):
            for seq, _, x in kinds[k]:
                if k == "sub_duplicate":
                    require(role == "v0" and n == 1 and self.attempt.slot.arm == c.Arm.SUB, "duplicate scope")
                    self.issues.append((role, n, k, seq, x["key"]))
                    continue
                w = self.work[n, (x["id"], x["key"][0], 0)]
                require(role == "relay" and n == 1 and w.logical.tier == x["key"][1], "terminal work")
                if k == "sub_writer_terminal":
                    self.issues.append((role, n, k, seq, w, x["class"], x["stop"], x["withdrawn"]))
