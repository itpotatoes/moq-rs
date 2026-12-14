"""Independent event replay for the Phase A virtual adapter.

The adapter's successful prefix and framing span one and four bytes. These
are test writer lengths only. No wire encoding or live recorder is assumed.
"""
from collections import Counter, defaultdict, deque
from dataclasses import dataclass, replace

from i1.common import TIMELY, g

POLL = {"open":"Open", "write":"Prefix", "frame":"Framing", "application":"Application"}


def same(actual, expected):
    """Structural equality for decoded evidence. JSON true is not the integer 1."""
    if type(actual) is not type(expected):
        return False
    if isinstance(expected, dict):
        return (actual.keys() == expected.keys() and
                all(same(actual[k], v) for k, v in expected.items()))
    if isinstance(expected, (tuple, list)):
        return (len(actual) == len(expected) and
                all(same(a, b) for a, b in zip(actual, expected)))
    return actual == expected


def without(record, *fields):
    return {k:v for k,v in record.items() if k not in fields}


@dataclass(frozen=True)
class Source:
    """One writer per key. Observers do not advance the source clock."""
    size: int
    last: int
    used: int = 0
    read: int | None = None
    valid: int | None = None
    failed: int | None = None

    def transition(self, op, at):
        if op == "attach":
            ready = self.failed if self.failed is not None else self.valid
            if ready is None:
                raise ValueError("missing_ingress")
            if at < ready:
                raise ValueError("ingress_order")
            return self
        if at < self.last:
            raise ValueError("ingress_order")
        if op == "reset":
            failed = at if self.read is None and self.failed is None else self.failed
            return replace(self, last=at, failed=failed)
        if self.valid is not None or self.failed is not None:
            raise ValueError("ingress_order")
        if op == "validate":
            if self.read is None:
                raise ValueError("ingress_order")
            return replace(self, last=at, valid=at)
        if op not in ("partial", "complete", "visual"):
            raise ValueError("source_operation")
        used = self.used + (1 if op == "partial" else self.size)
        if used > self.size:
            raise ValueError("ingress_order")
        return replace(self, last=at, used=used, read=at if used == self.size else None,
                       valid=at if op == "visual" else None)


def reconcile(planned, rows, actions):
    """Count missing, foreign and contradictory rows and physical events.

    A row's actions are (kind, sequence, ...evidence) tuples, ordered on one
    viewer clock. The short (key, kind) form can prove only the operation.
    """
    universe = set(planned)
    multiplicity = Counter(r["key"] for r in rows)
    unexpected = sum(n for k, n in multiplicity.items() if k not in universe)
    missing = len(universe-multiplicity.keys())
    unexplained = sum(n-1 for n in multiplicity.values())
    wanted, actual = [], []
    for row in rows:
        key = row["key"]
        if key not in universe:
            continue
        opened = row["open"] is not None
        items = row.get("actions", [("open",)] if opened else [])
        kinds = [item[0] for item in items]
        if (kinds.count("open") != int(opened) or
                kinds and (not row["selected"] or row["admit"] is None or kinds[0] != "open") or
                "receive" in kinds and ("write" not in kinds or kinds[-1] != "receive")):
            unexplained += 1
        wanted.extend((key, *item) for item in items)
    for action in actions:
        if action[0] not in universe:
            unexpected += 1
        else:
            actual.append(tuple(action))
    if wanted and all(len(item) >= 3 for item in wanted):
        wanted.sort(key=lambda item:item[2])
    expected, found = Counter(wanted), Counter(actual)
    missing += sum((expected-found).values())
    unexplained += sum((found-expected).values())
    if expected == found and wanted != actual:
        unexplained += 1
    return dict(unexpected=unexpected, unexplained=unexplained, missing=missing)


def physical(poll):
    return (tuple(poll["key"]), "open" if poll["kind"] == "Open" else "write",
            poll["seq"], poll["kind"], poll["start"], poll["end"],
            poll["cursor"], poll["accepted"])


def state(size):
    return dict(size=size, selected=None, complete=None, valid=None, failed_at=None, at_d=None,
                charge=None, release=None, earliest=None, admit=None, open=None, first=None,
                first_app=None, handoff=None, prefix=0, framing=0, application=0, cancel=None,
                stopped=False, job_releases=0, job_release_at=None, job_release_seq=None)


def result(c, join, deadline, sealed):
    if c["at_d"]:
        return c["at_d"]["result" if sealed else "unsealed"]
    if join["freeze"] is not None and join["freeze"] > deadline:
        return "missed_decision"
    if c["cancel"] is not None:
        return ("cancelled" if c["admit"] is None else "cancel_open" if c["open"] is None
                else "cancel_write" if c["first"] is None else "cancel_partial")
    if c["failed_at"] is not None:
        return "ingress_incomplete"
    if c["selected"] is False:
        return "suppress"
    if join["activation"] is None:
        if join["closed"] and join["freeze"] is not None:
            if join["anchor"] is not None:
                return "anchor_late"
            if c["stopped"] and sealed:
                return "anchor_missing"
        return "unknown"
    if c["stopped"]:
        return "drain_stop" if sealed or c["valid"] is not None else "unknown"
    return "admit" if c["admit"] is not None else "unknown"


class ViewerReplay:
    def __init__(self, run, v, t0, drain, planned):
        self.run, self.v, self.t0, self.drain = run, v, t0, drain
        self.states = {k:state(size) for k, size in planned.items()}
        self.by_picture = defaultdict(list)
        for key in sorted(planned):
            self.by_picture[key[0]].append(key)
        self.joins = {i:dict(version=None, version_seq=None, freeze=None, anchor=None,
                             activation=None, closed=False, first_byte=None) for i in self.by_picture}
        self.deadlines = deque((t0+g(i)+TIMELY, i) for i in self.by_picture)
        self.waiting, self.jobs, self.queue = {}, set(), {}
        self.layers = {}
        self.polls, self.charges, self.errors = [], [], []
        self.seq = self.inversions = 0
        self.last = t0
        self.drained = False
        self.unknown_selection = set()

    def balance(self):
        return [len(self.waiting), sum(self.waiting.values())]

    def charge(self, k, add):
        c = self.states[k]
        if add:
            self.waiting[k] = c["size"]
            c["charge"] = self.seq
        elif k in self.waiting:
            del self.waiting[k]
            c["release"] = self.seq
        else:
            return
        refs, size = self.balance()
        if refs > 160 or size > 2*1024*1024 or len({key[0] for key in self.waiting}) > 5:
            self.errors.append("reference_capacity")
        self.charges.append(dict(seq=self.seq, at=self.last, key=list(k), add=add, size=c["size"],
                                 refs=refs, bytes=size))

    def finish(self, k):
        self.charge(k, False)
        self.queue.pop(k, None)
        if k in self.jobs:
            self.jobs.remove(k)
            self.states[k]["job_releases"] += 1
            self.states[k].update(job_release_seq=self.seq, job_release_at=self.last)

    def disposition(self, k, sealed=True):
        return result(self.states[k], self.joins[k[0]], self.t0+g(k[0])+TIMELY, sealed)

    def advance(self, at):
        if at < self.last:
            self.errors.append("event_order")
        self.last = at
        while self.deadlines and self.deadlines[0][0] < at:
            _, i = self.deadlines.popleft()
            if self.joins[i]["activation"] is None:
                self.seq += 1
                self.joins[i]["closed"] = True
                for k in self.by_picture[i]:
                    self.finish(k)
        if at > self.drain and not self.drained:
            self.drained = True
            self.seq += 1
            for k, c in self.states.items():
                c["stopped"] = c["cancel"] is None and (
                    c["handoff"] is None or c["handoff"] > self.drain)
                cursor = c["prefix"]+c["framing"]+c["application"]
                if self.polls and self.polls[-1]["crossing"] and self.polls[-1]["key"] == list(k):
                    cursor = self.polls[-1]["cursor"]
                c["at_d"] = dict(result=self.disposition(k), unsealed=self.disposition(k, False),
                                 opened=c["open"] is not None and c["open"] <= self.drain, cursor=cursor)
                self.finish(k)
        self.seq += 1
        return self.seq

    def resolve(self, k):
        c, join = self.states[k], self.joins[k[0]]
        if (self.drained or join["closed"] or c["cancel"] is not None or not c["selected"]
                or c["valid"] is None or c["admit"] is not None):
            return
        if join["activation"] is None:
            if k not in self.waiting:
                self.charge(k, True)
            return
        self.charge(k, False)
        ready = max(join["activation"], c["valid"])
        c.update(earliest=ready, admit=ready)
        self.jobs.add(k)
        self.queue[k] = (ready, k[0], (k[1]-1-2*k[0]) % 32, self.seq)

    def join(self, i, op, at, layers=None):
        j = self.joins[i]
        if j[op] is not None or at < self.t0+g(i)+int(op == "freeze"):
            self.errors.append("join_order")
        j[op] = at
        if op == "freeze":
            j.update(version=[self.run, self.v, i], version_seq=self.seq)
            self.layers[i] = tuple(layers)
            if any(t % 2 == 0 and t-1 not in layers for t in layers):
                self.errors.append("dependency")
            for k in self.by_picture[i]:
                self.states[k]["selected"] = k[1] in layers
        if not j["closed"] and j["anchor"] is not None and j["freeze"] is not None:
            j["activation"] = max(j["anchor"], j["freeze"])
        for k in self.by_picture[i]:
            self.resolve(k)

    def ingress(self, k, complete, valid, failure=None):
        c = self.states[k]
        if (c["valid"] is not None or c["failed_at"] is not None or
                (failure is None and not self.t0+g(k[0]) <= complete <= valid)):
            self.errors.append("ingress_order")
            return
        c.update(complete=complete, valid=valid, failed_at=failure)
        self.resolve(k)

    def poll(self, k, op, at, end, accepted):
        c = self.states[k]
        if self.drained or k not in self.jobs:
            return False
        stages = (("open", int(c["open"] is not None), 1), ("write", c["prefix"], 1),
                  ("frame", c["framing"], 4), ("application", c["application"], c["size"]))
        stage, used, length = next(s for s in stages if s[1] < s[2])
        if op != stage:
            return False
        if not 0 <= accepted <= length-used or end < at:
            self.errors.append("invalid_poll")
            return False
        if op == "open" and k != min(self.queue, key=self.queue.get):
            self.inversions += 1
        self.last = end
        self.polls.append(dict(key=list(k), kind=POLL[op], seq=self.seq, start=at, end=end,
                               accepted=accepted, crossing=end>self.drain,
                               cursor=c["prefix"]+c["framing"]+c["application"]))
        if not accepted:
            return True
        if op == "open":
            c["open"] = end
            del self.queue[k]
        else:
            join = self.joins[k[0]]
            join["first_byte"] = join["first_byte"] or end
            c["first"] = c["first"] or end
            c[{"write":"prefix", "frame":"framing", "application":"application"}[op]] += accepted
            if op == "application":
                c["first_app"] = c["first_app"] or end
                if c["application"] == c["size"]:
                    c["handoff"] = end
                    self.finish(k)
        return True

    def step(self, e, stores, versions):
        k, at, op = tuple(e["key"]), e["at"], e["op"]
        self.advance(at)
        if k not in self.states:
            self.errors.append("unexpected_clone")
            return None
        c, polled = self.states[k], False
        if op in ("freeze", "anchor"):
            layers = e.get("layers")
            if op == "freeze" and versions is not None:
                expected = versions.get((self.run, self.v, k[0]))
                if expected is None:
                    self.errors.append("missing_version")
                    layers = []
                else:
                    if not same(layers, expected["layers"]) or at != expected["freeze"]:
                        self.errors.append("version_layers")
                    layers = expected["layers"]
            self.join(k[0], op, at, layers)
        elif op == "cancel":
            if not self.drained and c["handoff"] is None and c["cancel"] is None:
                c["cancel"] = at
            self.finish(k)
        elif op in POLL:
            polled = self.poll(k, op, at, e.get("end", at), e.get("n", 0))
        elif op != "timer":
            old = stores[k]
            try:
                source = old.transition(op, at)
            except ValueError as error:
                self.errors.append(str(error))
            else:
                stores[k] = source
                if op == "attach" or (old.valid, old.failed) != (source.valid, source.failed):
                    # Availability is viewer-local. Read and failure stamps are source facts.
                    self.ingress(k, source.read, at if source.valid is not None else None, source.failed)
        return dict(state=c, join=self.joins[k[0]], polled=polled, jobs=len(self.jobs),
                    waiting=self.balance(), result=self.disposition(k, at > self.drain))

    def verify(self, rows, log, journal=None):
        errors = self.errors
        gap = min(self.unknown_selection, default=420)
        if self.states and not self.drained:
            errors.append("unknown_coverage")
        if Counter(tuple(r.get("key", ())) for r in rows) != Counter(self.states.keys()):
            errors.append("clone_inventory")
            if len(rows) < len(self.states):
                errors.append("unknown_coverage")
        for row in rows:
            k = tuple(row.get("key", ()))
            if any(type(x) is not int for x in k):
                errors.append("clone_inventory")
            if k not in self.states:
                continue
            i = k[0]
            c, join = row.get("state") or {}, row.get("join") or {}
            expected, binding = self.states[k], self.joins[i]
            if i in self.unknown_selection:
                # The catalogue still fixes the ingress and join times. It
                # cannot establish selection-dependent writer activity.
                fields = ("size", "complete", "valid", "failed_at", "cancel")
                if any(not same(c.get(f), expected[f]) for f in fields):
                    errors.append("clone_state")
                binding, join = without(binding, "first_byte"), without(join, "first_byte")
            else:
                if expected["selected"] is False and any(c.get(f) is not None for f in
                                                         ("admit", "open", "first", "handoff")):
                    errors.append("unintended_forward")
                if i > gap:
                    clocks = ("charge", "release", "job_release_seq")
                    expected, c = without(expected, *clocks), without(c, *clocks)
                if not same(c, expected):
                    errors.append("clone_state")
                if row.get("result") != self.disposition(k):
                    errors.append("terminal")
            if i > gap:
                binding, join = without(binding, "version_seq"), without(join, "version_seq")
            if not same(row.get("v"), self.v) or not same(join, binding):
                errors.append("version_join")
            if self.joins[i]["version"] is None:
                errors.append("missing_version")
        log = log or {}
        for flag, values in (("log_identity", dict(run=self.run, v=self.v)),
                             ("balance", dict(waiting=self.balance(), jobs=len(self.jobs),
                                              inversions=self.inversions))):
            if not values.keys() <= log.keys():
                errors.append("unknown_coverage")
            if any(not same(log[k], val) for k, val in values.items() if k in log):
                errors.append(flag)
        channels = {}
        for name in ("charges", "polls", "receives"):
            if isinstance(log.get(name), list):
                channels[name] = log[name]
            else:
                errors.append("unknown_coverage")
        if "charges" in channels:
            charges = self.independent_actions(channels["charges"], gap)
            expected = self.independent_actions(self.charges, gap)
            if not same(charges, expected):
                errors.append("reference_lifetime")
            if len(charges) < len(expected):
                errors.append("unknown_coverage")
        if "polls" in channels:
            self.verify_polls(channels["polls"], gap)
        errors.extend(self.verify_receipts(channels.get("receives"), journal))
        return errors

    def independent_actions(self, rows, gap):
        """Keep ordered actions outside a missing mask's own picture.

        In the catalogue the number of poll locks depends on that mask.
        Use picture order for later actions instead of guessing a lock offset.
        """
        if not self.unknown_selection:
            return rows
        result = []
        for row in rows:
            key = tuple(row.get("key", ()))
            if key in self.states and key[0] in self.unknown_selection:
                continue
            if key and type(key[0]) is int and type(row.get("seq")) is int:
                row = dict(row, seq=(key[0], row["seq"] if key[0] <= gap else None))
            result.append(row)
        return result

    def verify_polls(self, polls, gap):
        errors = self.errors
        expected = self.independent_actions(self.polls, gap)
        polls = self.independent_actions(polls, gap)
        if not same(polls, expected):
            errors.append("raw_poll_inventory")
        if len(polls) < len(expected):
            errors.append("unknown_coverage")
        by_key = defaultdict(list)
        for poll in expected:
            if poll["accepted"]:
                key, *action = physical(poll)
                by_key[key].append(action)
        claims = [dict(key=k, selected=c["selected"], admit=c["admit"], open=c["open"],
                       actions=by_key[k]) for k,c in self.states.items()]
        actions = []
        for p in polls:
            if not {"key", "kind", "seq", "start", "end", "cursor", "accepted", "crossing"} <= p.keys():
                errors.append("unknown_coverage")
            elif p["accepted"]:
                actions.append(physical(p))
        counts = reconcile(self.states, claims, actions)
        for name, count in counts.items():
            errors.extend([name]*count)

    def verify_receipts(self, receipts, journal):
        """Join every raw visual completion (including shutdown races) to
        its typed read and a full write. No delivery is promised by handoff.
        """
        errors, expected = [], []
        if journal is None:
            if receipts:
                errors.append("unknown_coverage")
        else:
            if (int(journal.run, 16), journal.t0) != (self.run, self.t0):
                errors.append("journal_identity")
            errors.extend(name for name, member in journal.faults if member.viewer == self.v)
            for p in journal.pictures:
                if p.viewer != self.v:
                    continue
                if p.selected is None or p.index in self.unknown_selection:
                    errors.append("unknown_coverage")
                    continue
                if tuple(tier(t) for t in p.selected) != self.layers.get(p.index):
                    errors.append("journal_selection")
            covered = set()
            for member, data in journal.members.items():
                if member.viewer == self.v and member.token != "a":
                    key = (member.index, tier(member.token))
                    covered.add(key)
                    if data.through+member.pts < self.drain-self.t0 or data.holes:
                        errors.append("unknown_coverage")
            if self.states and not self.states.keys() <= covered:
                errors.append("unknown_coverage")
            for frame in journal.frames.values():
                if frame.viewer == self.v and frame.kind == "ReceiveComplete" and frame.token != "a":
                    expected.append(dict(key=[frame.index, tier(frame.token)],
                                         seq=frame.seq, at=frame.time_us))
            expected.sort(key=lambda r:r["seq"])
        if receipts is not None and journal is not None and not same(receipts, expected):
            errors.append("receipt_inventory")
            if len(receipts) < len(expected):
                errors.append("unknown_coverage")
        # Keep all conflicting claims for the inventory comparison. Count a
        # causal fault only once per endpoint event, even across both logs.
        faults = set()
        for read in (receipts or []) + expected:
            if (not isinstance(read, dict) or not isinstance(read.get("key"), list)
                    or len(read["key"]) != 2 or any(type(n) is not int for n in
                                                 (*read["key"], read.get("at"), read.get("seq")))):
                errors.append("unknown_coverage")
                continue
            c = self.states.get(tuple(read["key"]))
            if c is None:
                faults.add((read["seq"], "unexpected"))
            elif read["key"][0] in self.unknown_selection:
                errors.append("unknown_coverage")
            elif c["selected"] is False:
                faults.add((read["seq"], "unintended_forward"))
            elif c["handoff"] is None or c["handoff"] > read["at"]:
                faults.add((read["seq"], "receipt_without_handoff"))
        errors.extend(name for _, name in sorted(faults))
        return errors


def tier(token):
    return 1+2*int(token[1], 16)+int(token[0] == "e")
