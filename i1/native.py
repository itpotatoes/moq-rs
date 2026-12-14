"""Streaming replay of native I1 writer, branch and receiver events.

Input is an independently reconstructed opportunity inventory. Keys are
(connection, alias, group, on-stream object), including a separate connection
number 0 for shared upload. No arrival-order or alias-only joins.
"""
from collections import Counter, defaultdict

from i1.accounting import Credit
from i1.common import integer, require, encode, g
from i1.schema import limits, ports
from i1.records import replay


def planned(ledger):
    objects = {}

    def register(connection, alias, item):
        key = (connection, alias, item["group"], item["object"])
        require(key not in objects, "duplicate ledger member")
        objects[key] = item

    if ledger["kind"] != "pressure":
        for item in ledger["source"]:
            register(0, item["tier"]*2+1, item)
    for clone in ledger["clones"]:
        obj = ledger["source"][clone["source_id"]]
        register(clone["viewer"]+1, obj["tier"]*2, obj)
    for report in ledger["reports"]:
        register(report["viewer"]+1, 66, report)
    return objects


class Native:
    def __init__(self, ctx, ledger):
        require(ctx.run == ledger["run"] and ctx.kind == ledger["kind"], "inventory")
        self.ctx = ctx
        self.port = ports(ctx.kind, ctx.profile)
        self.end = ctx.t0_us+limits(ctx.kind)["D_us"]
        self.objects = planned(ledger)
        self.ledger = ledger
        self.selection = {}
        self.faults, self.gaps = [], []
        self.seals, self.tags, self.bindings = {}, {}, {}
        self.readers, self.writers, self.seen = {}, {}, set()
        self.opened, self.released = set(), set()
        self.marks = defaultdict(dict)
        self.credit = defaultdict(Credit)
        self.next_branch, self.cursors, self.samples = Counter(), Counter(), {}
        self.counts = defaultdict(Counter)
        self.polls, self.branches = {}, {}
        self.coverage = set()
        self.dispositions = {}
        self.history = defaultdict(dict)
        self.report_reads = defaultdict(set)
        self.uncertain_commits = defaultdict(set)
        self.uncommitted = {}
        self.snapshot_refs = {}
        self.join_refs = {}
        self.snapshots = {}
        self.occupied = {(p["viewer"], p["index"]): p["occupied"] for p in ledger["pictures"]}
        self.joins = {}
        self.raw = set()
        self.retired = set()
        self.witness = defaultdict(set)
        self.terminal = []
        self.charge_sets = defaultdict(dict)
        self.charge_seen = set()
        self.identities = set()
        self.live_tasks = set()
        self.snap_times = defaultdict(set)
        self.diagnostics = []
        self.loaded=set()
        from i1.evidence import Evidence
        self.evidence = Evidence(self)

    def role(self, connection):
        return "shared" if connection == 0 else f"v{connection-1}"

    def sender(self, key):
        return self.role(key[0]) if key[0] == 0 or key[1] == 66 else "relay"

    def add(self, role, c, at, label, n):
        for bin_id in ("final", "pre" if at < self.ctx.t0_us else (at-self.ctx.t0_us)//100000):
            self.counts[role, c, bin_id][label] += n
        if at <= self.end:
            self.counts[role, c, "D"][label] += n

    def load(self, path, role):
        self.loaded.add(role)
        def receive(row):
            try:
                self.evidence.take(role,row)
            except (TypeError, KeyError, IndexError) as exc:
                self.evidence.reject_bin(role,row)
                self.gaps.append((role,row[0],str(exc)))
            except ValueError as exc:
                self.evidence.reject_bin(role,row)
                self.faults.append((role,row[0],str(exc)))
            try:
                self.read(role, row)
            except (TypeError, KeyError, IndexError) as exc:
                self.evidence.reject_bin(role,row)
                self.gaps.append((role, row[0], str(exc)))
            except ValueError as exc:
                self.evidence.reject_bin(role,row)
                self.faults.append((role, row[0], str(exc)))

        try:
            seal = replay(path, self.ctx.run, role, receive)
            self.seals[role] = seal
            if any(seal["balances"].values()):
                self.faults.append((role, None, "leak"))
        except (OSError, TypeError, KeyError, IndexError, ValueError, RecursionError):
            self.gaps.append((role, "continuity"))

    def stamp(self, key, stage, at, seq):
        m = self.marks[key]
        require(key in self.objects and stage not in m, "duplicate "+stage)
        require(at >= self.objects[key]["schedule_us"], "early "+stage)
        m[stage] = at
        m[stage+"_ref"] = seq

    def read(self, role, row):
        seq, at, kind, scope, x = row
        require(role == scope and role in self.port, "role")
        if kind=="tick_generation":
            key=(1,0,0,x["index"]) if self.ctx.kind=="pressure" else (0,1,0,x["index"])
            require(role==self.sender(key) and x["scheduled"]==self.objects[key]["schedule_us"]
                    and integer(x["slip"])==at-x["scheduled"],"tick generation stamp")
            self.stamp(key,"generation",at,seq)
            self.marks[key]["generation_slip_us"]=x["slip"]
            return
        if kind == "validated" and role == "relay":
            i, tier = x["key"]
            key = (0, 1+2*tier, i if tier else 0, 0 if tier else i)
            require(self.objects[key]["schedule_us"] <= x["gen"] <= x["read"] <= at, "relay attestation")
            self.stamp(key, "validated", at, seq)
            self.marks[key]["attested_read"] = x["read"]
            self.marks[key]["gen"] = x["gen"]
            return
        if kind == "snapshot":
            require(role == "relay", "selector role")
            data = x["data"].copy()
            ident = data["viewer"], data["index"]
            bitmap = data["eligible"]
            require(ident in self.occupied and ident not in self.snapshots and len(bitmap) == 14
                    and all(integer(n, 0, 2**32-1) >= 0 for n in bitmap), "snapshot identity")
            data["eligible"] = [j for j in range(448) if bitmap[j//32] >> (j % 32) & 1]
            self.snapshots[ident] = data
            self.snapshot_refs[ident]=seq
            return
        if kind == "join_state":
            ident = x["viewer"], x["index"]
            require(role == "relay" and ident in self.occupied and ident not in self.joins, "join")
            self.joins[ident] = x["data"]
            self.join_refs[ident]=seq
            return
        if kind == "clone_state":
            i, tier = x["key"]
            key = x["viewer"]+1, 2*tier, i, 0
            require(role == "relay" and key in self.objects and key not in self.dispositions, "clone")
            self.dispositions[key] = x["data"]
            return
        if kind == "charge":
            r, v = x["data"], x["viewer"]
            key = tuple(r["key"])
            members = self.charge_sets[v]
            obj = self.objects[v+1, 2*key[1], key[0], 0]
            require(obj["app_B"] == r["size"], "reference bytes")
            if r["add"]:
                require((v, key) not in self.charge_seen, "duplicate charge")
                self.charge_seen.add((v, key))
                members[key] = r["size"]
            else:
                require(members.pop(key, None) == r["size"], "bad release")
            require(len(members) == r["refs"] <= 160 and sum(members.values()) == r["bytes"] <= 2097152
                    and len({k[0] for k in members}) <= 5, "reference balance")
            return
        if kind == "balance":
            require(x["jobs"] == 0 and x["waiting"] == [0, 0], "gate leak")
            return
        if "connection" not in x:
            # Gate and lease records are routed to their own replay.
            return
        c = integer(x["connection"], 0, 3)
        tag = role, c
        session = integer(x["session"], 1)
        peer = self.role(c) if role == "relay" else "relay"
        require(role in ("relay", self.role(c)) and peer in self.port, "connection")
        expected_port = self.port["proxy" if c == 1 and "proxy" in self.port else peer]
        require(x["peer"] == expected_port and self.tags.setdefault(tag, session) == session, "session")
        if kind == "connection":
            require(tag not in self.identities, "reconnection")
            self.identities.add(tag)
            if "remote" in x:
                require(x["remote"]==f"127.0.0.1:{expected_port}","peer tuple")
            else:
                self.gaps.append((tag,"remote tuple"))
            require(x["mapping"] == "moqt-v2" and x["cc"] == ("cubic" if role == "relay" else "bbr")
                    and x["protocol"] == "moqt-16" and x["path"] == "/" and not x["timeouts"]
                    and not x["limiter"], "installed")
        elif kind == "priority":
            require(x["installed"] == 255-x["wire"] and x["wire"] in (0, 1) and
                    not x["permit"] and not x["expiry"], "priority")
        elif kind == "io_start":
            require((tag, x["work"]) not in self.live_tasks, "task duplicate")
            self.live_tasks.add((tag, x["work"]))
        elif kind == "io_end":
            require((tag, x["work"]) in self.live_tasks, "task end")
            self.live_tasks.remove((tag, x["work"]))
        elif kind == "io_stopped":
            require(x["active"] == 0, "outstanding streams")

        elif kind in ("reset", "partial_reset", "disconnect") and "stream" not in x:
            self.terminal.append((role, at, kind))
        elif kind == "bind":
            alias = integer(x["id"], 0, 66)
            binding = tag, alias
            require(binding not in self.bindings and (alias == 66) == x["report"]
                    and (c != 0 and alias % 2 == 0 or c == 0 and alias % 2 == 1), "binding")
            tier = alias//2
            name = f"view.v{c-1}" if alias == 66 else "tick" if not tier else (
                f"pc.t{(tier-1)//2}."+("base" if tier % 2 else "enh"))
            ns = f"/i1/{self.ctx.run}/"+("reports" if alias == 66 else "media")
            require(x["track"] == name and x["namespace"] == ns and x["in"] == (role != self.sender((c, alias))), "track")
            self.bindings[binding] = integer(x["inc"], 1)
        elif kind == "raw_accept":
            raw = tag, x["stream"]
            require(raw not in self.raw, "duplicate raw stream")
            self.raw.add(raw)
        elif kind == "rx_end":
            raw = tag, x["stream"]
            require(raw in self.raw and raw not in self.retired, "orphan stream end")
            self.retired.add(raw)
        elif kind == "retire":
            require((tag, x["id"]) in self.bindings, "retirement")
            self.witness[tag].add(x["id"])
        elif kind in ("open", "lookup"):
            alias, group, stream = x["alias"], x["group"], x["stream"]
            key = (c, alias, group, 0)
            require(key in self.objects and (tag, alias) in self.bindings, "unbound stream")
            require(stream % 4 == (3 if self.sender(key) == "relay" else 2)
                    and (kind == "open") == (role == self.sender(key)), "direction")
            stream_key = tag, stream
            table = self.writers if kind == "open" else self.readers
            require(stream_key not in table, "stream reuse")
            if kind == "lookup":
                require(stream_key in self.raw and self.bindings[tag, alias] == x["inc"], "incarnation")
            else:
                self.opened.add(stream_key)
                self.stamp(key, "opened", at, seq)
            table[stream_key] = key[:3]
        elif kind == "report_sample":
            j=integer(x["ordinal"],0,419)
            key=c,66,0,j
            m=self.marks[key]
            require(key in self.objects and role==self.sender(key) and "sample_ref" not in m and
                    self.objects[key]["schedule_us"]==integer(x["sample"])<=integer(x["generation"])<=at,
                    "report sample")
            require(m.get("generation",x["generation"])==x["generation"],"report generation mismatch")
            m.update(sample=x["sample"],generation=x["generation"],ordinal=j,sample_ref=seq)
        elif kind == "offer":
            key = (c, *x["job"])
            obj = self.objects[key]
            require(role == self.sender(key) and obj["app_B"] == x["n"] and obj["kind"] == x["class"], "offer")
            self.stamp(key, "offered", at, seq)
            self.add(role, c, at, "offered", x["n"])
        elif kind == "poll":
            key = c, x["alias"], x["group"], x["object"]
            require(key in self.objects,"unexpected poll")
            m = self.marks[key]
            start, end, result = x["start"], x["end"], x["result"]
            require(m["offered"] <= start <= end <= at and start <= self.end, "poll time")
            poll = tag, integer(x["poll"], 1)
            require(poll not in self.polls and role == self.sender(key), "poll identity")
            self.polls[poll] = (key, start, end, result)
            n, offered = integer(x["accepted"]), integer(x["offered"], 1)
            require(result in ("positive", "pending", "error") and (n > 0) == (result == "positive")
                    and n <= offered, "poll result")
            stage = x["stage"]
            if stage == "Open":
                require(offered == 1 and (not n or start <= m["opened"] <= end), "open poll")
                return
            stream = tag, x["stream"]
            require(self.writers[stream] == key[:3] and self.cursors[stream] == x["cursor"]
                    and not m.get("handoff") and stream not in self.released, "writer cursor")
            require(stage in ("Prefix", "Framing", "Application"), "writer stage")
            prior = m.get("stage", "Prefix" if not key[3] else "Framing")
            require(stage == prior, "span order")
            if stage == "Application":
                require(n+m.get("accepted", 0) <= self.objects[key]["app_B"], "overrun")
                m.setdefault("first_poll",dict(id=x["poll"],start=start,end=end,ref=seq))
                if n:
                    m["last_positive"]=[start,end]
                m["accepted"] = m.get("accepted", 0)+n
                if n and "first_app" not in m:
                    self.stamp(key, "first_app", end, seq)
            elif n == offered:
                m["stage"] = "Framing" if stage == "Prefix" else "Application"
            if n and "committed" not in m:
                self.stamp(key, "committed", end, seq)
            if start <= self.end < end:
                m["crossing"] = [seq, start, end, x["cursor"], n]
            self.add(role, c, end, stage, n)
            self.cursors[stream] += n
        elif kind in ("control_offer", "control_progress", "input_span"):
            token = (tag, "control") if kind != "input_span" else (tag, "rx", x["stream"])
            require(self.cursors[token] == x["cursor"], "control/input cursor")
            if kind == "control_offer":
                require(not self.cursors[tag, "suffix"], "overlap")
                self.cursors[tag, "suffix"] = integer(x["length"], 1)
            else:
                if kind == "control_progress":
                    require(x["offered"] == self.cursors[tag, "suffix"], "control suffix")
                    n = integer(x["accepted"], 1, x["offered"])
                    self.cursors[tag, "suffix"] -= n
                else:
                    n = integer(x["read"] or 0)
                self.add(role, c, at, kind, n)
                self.cursors[token] += n
        elif kind == "handoff":
            key = (*self.writers[tag, x["stream"]], x["object"])
            require(self.marks[key]["accepted"] == x["length"] == self.objects[key]["app_B"], "handoff")
            self.stamp(key, "handoff", at, seq)
        elif kind in ("fin", "reset"):
            stream = tag, x["stream"]
            require(stream in self.writers and stream not in self.released and
                    self.cursors[stream] == x["cursor"], "terminal")
            self.released.add(stream)
            if kind == "reset":
                self.terminal.append((role, at, kind))
        elif kind in ("header", "payload", "receipt", "attestation", "report"):
            obj = x["record"]["j"] if kind == "report" else x["object"]
            key = (*self.readers[tag, x["stream"]], obj)
            m = self.marks[key]
            size = self.objects[key]["app_B"]
            if kind == "header":
                require(x["length"] == size and x["alias"] == key[1] and x["group"] == key[2], "length")
                self.stamp(key, "header", at, seq)
            elif kind == "payload":
                require(m["header"] <= at and m.get("bytes", 0) < x["bytes"] <= size and
                        x["bytes"]+x["remaining"] == size, "partial")
                m["bytes"] = x["bytes"]
            elif kind == "receipt":
                require(m["header"] <= x["read"] <= at, "receipt order")
                self.stamp(key, "read", x["read"], seq)
            else:
                read = x["record"]["read_us"] if kind == "report" else x["read"]
                require(m["read"] == read and read <= at, "attestation")
                if kind == "report":
                    from i1.report_audit import report_faults
                    require(not list(report_faults([x["record"]], int(self.ctx.run, 16), c-1)), "report truth")
                    record=x["record"]
                    require(record["sample_us"]==self.objects[key]["schedule_us"]<=record["generation_us"]<=read
                            and obj==len(self.report_reads[c-1]),"report sequence or time")
                    self.report_reads[c-1].add(obj)
                    require(m.get("generation",record["generation_us"])==record["generation_us"],"report generation mismatch")
                    m.update(generation=record["generation_us"],sample=record["sample_us"],ordinal=obj)
                    self.stamp(key,"validated",at,seq)
                    self.uncertain_commits[c-1].add(obj)
                    self.uncommitted[c-1,obj]=record
                    if x.get("commit") is not None:
                        commit = x["commit"]
                        require(read <= commit["commit_us"] <= at and commit["record"] == x["record"], "commit")
                        m["commit_seq"]=integer(commit["seq"],1)
                        self.stamp(key, "commit", commit["commit_us"], seq)
                        self.uncertain_commits[c-1].discard(obj)
                        self.uncommitted.pop((c-1,obj))
                        self.history[c-1][obj] = dict(at=commit["commit_us"], report=x["record"], seq=integer(commit["seq"],1))
                    else:
                        self.gaps.append((key,"missing commit"))
                else:
                    if x["error"] is not None:
                        self.stamp(key, "invalid", at, seq)
                        raise ValueError("invalid content")
                    require(self.objects[key]["schedule_us"] <= x["gen"] <= read, "generation")
                    m["gen"] = x["gen"]
                    self.stamp(key, "validated", at, seq)
        elif kind == "quinn_branch":
            self.branch(tag, x)
        elif kind == "stats":
            require(x["a6"][:4] == [16384]*4, "installed grants")
            if x["lost"]:
                self.gaps.append((role, "branch overflow"))
            old = self.samples.get(tag, [0]*16)
            require(len(x["cumulative"]) == 16 and [integer(a-b) for a, b in zip(x["cumulative"], old, strict=True)]
                    == x["delta"], "delta")
            self.samples[tag] = x["cumulative"]
            if x.get("inventory") is False:
                scheduled, actual = x["scheduled"], x["actual"]
                require((scheduled-self.ctx.t0_us)%10000 == 0 and scheduled <= actual <= at, "sample alignment")
                if (scheduled in self.snap_times[tag] or x["missed"] or x["duplicate"] or
                        actual >= scheduled+10000 or x.get("cwnd") is None):
                    self.diagnostics.append((tag, at, "sampler coverage"))
                self.snap_times[tag].add(scheduled)

    def branch(self, tag, fields):
        at, poll, op, raw, nxt, maximum, value, _ = fields["event"]
        self.next_branch[tag] += 1
        require(self.next_branch[tag] == fields["seq"], "branch sequence")
        if op == 5:
            require(1 <= value <= 7 or value in (8, 16), "block causes")
            self.add(*tag, at, "blocked_"+str(value), 1)
            return
        if op == 0:
            return
        side = int(tag[0] == "relay")
        direction = (raw >> 1) & 1 if op == 4 else integer(raw, 0, 1)
        credit = self.credit[tag, direction]
        require(credit.next == nxt and credit.grant == maximum, "branch credit")
        if op in (1, 2):
            if poll:
                require((tag,poll) not in self.evidence.correlated,"branch duplicate")
                self.evidence.correlated.add((tag,poll))
            require(value == side, "initiator")
            if poll:
                key, start, end, result = self.polls[tag, poll]
                require((tag,poll) in self.evidence.open_polls and start <= at <= end and result == ("positive" if op == 1 else "pending"), "branch poll")
            else:
                # WT opens one uni each and the client opens CONNECT and MoQT
                # control bidi streams. Branches may be flushed after setup.
                limit=1 if direction else 0 if side else 2
                if nxt>=limit:
                    self.gaps.append((tag,"unattributed infrastructure open"))
                key = ("infra", direction, nxt)
            credit.event(at, "open" if op == 1 else "refused", nxt, maximum, key, poll or fields["seq"])
            if op == 1:
                self.branches[tag, 4*nxt+direction*2+side] = key
        elif op == 3:
            credit.event(at, "update", value, maximum)
        elif op == 4:
            require(raw == 4*value+direction*2+side, "release id")
            credit.event(at, "release", value, maximum)
        else:
            raise ValueError("branch")

    def reconcile(self):
        # A broken transport row cannot suppress a separately provable gate fault.
        try:
            self.evidence.audit()
        except (TypeError, KeyError, IndexError, ValueError, OverflowError):
            self.gaps.append(("transport","malformed audit"))
        if self.live_tasks or any(self.charge_sets.values()):
            self.faults.append(("relay", None, "resource leak"))
        for stream in self.opened:
            if self.branches.get(stream) != (*self.writers[stream], 0):
                self.gaps.append((stream, "open correlation"))
            if stream not in self.released:
                self.gaps.append((stream, "writer terminal"))
        for identity, credit in self.credit.items():
            if credit.live or credit.waits:
                self.gaps.append((identity, "credit settlement"))
        for tag in self.tags:
            role, c = tag
            if tag not in self.samples:
                self.gaps.append((tag, "transport"))
            if role not in self.seals:
                continue
            required = {alias for conn, alias, _, _ in self.objects
                        if conn == c and self.sender((conn, alias)) != role}
            # Empty visual tracks are obligations too, including pressure.
            if c and role!="relay":
                required=set(range(0,66,2))
            elif not c and role=="relay":
                required=set(range(1,66,2))
            raw = {k for k in self.raw if k[0] == tag}
            sealed = self.seals[role]
            settled = all(self.marks[key].get("validated") is not None or self.marks[key].get("invalid") is not None
                          for key in self.objects if key[0] == c and self.sender(key) != role and "read" in self.marks.get(key, {}))
            balances = sealed["balances"]
            if (self.evidence.covered(tag,required,raw) and required <= self.witness[tag] and raw <= self.retired and settled and
                    all(balances.get(k) == 0 for k in ("readers", "validations", "aliases"))
                    and not any(f[0] == role for f in self.faults)):
                self.coverage.add(tag)
        if self.ctx.kind == "pressure":
            return
        from i1.native_gate import gates
        gates(self)

    def materialize(self):
        """One row per ledger opportunity even when a whole role is unavailable."""
        for key, obj in self.objects.items():
            m = self.marks.get(key, {})
            sender = self.sender(key)
            receiver = "relay" if sender != "relay" else self.role(key[0])
            out = dict(key=key, planned=True, size=obj["app_B"], schedule=obj["schedule_us"],
                       sender=sender, receiver=receiver, **m)
            if "validated" in m and (m.get("bytes") != obj["app_B"] or m.get("read") is None
                    or m.get("attested_read", m["read"]) != m["read"]):
                self.faults.append((receiver, key, "incomplete validation join"))
            for label in ("deadline","O", "D"):
                h = (obj["schedule_us"]+150000 if label=="deadline" else
                     self.ctx.t0_us+limits(self.ctx.kind)[label+"_us"])
                valid = ("validated" in m and m.get("read", h+1) <= h and m.get("bytes") == obj["app_B"]
                         and m.get("attested_read", m.get("read")) == m.get("read"))
                tag=receiver,key[0]
                covered = tag in self.coverage and (self.seals.get(receiver, {}).get("through", -1) >= h or
                        self.evidence.observed.get(tag,{}).get("irreversible") is True)
                if valid:
                    out[label] = "valid"
                elif not covered:
                    out[label] = "unknown"
                elif m.get("read", h+1) > h:
                    out[label] = "not_observed_by_cutoff"
                else:
                    out[label] = "invalid" if "invalid" in m else "unknown"
            yield out


    def score_input(self, master, private, *, fixture=False):
        """Adapt smoke-only L1 evidence to the frozen Phase A scoring semantics."""
        from i1.common import SCHEMA, digest
        from i1.journal import Journal
        require(master["t0_us"] == self.ctx.t0_us and master["run"] == self.ctx.run
                and digest(encode(self.ledger)) == master["hashes"]["opportunities.json"]
                and digest(encode(private)) == master["hashes"]["truth.json"], "private inventory")
        journal = Journal.from_plan(master, self.ledger, private, self.selection)
        def frames():
            seqs = Counter()
            for key, obj in self.objects.items():
                if not key[0] or key[1] == 66:
                    continue
                v = key[0]-1
                role = f"v{v}"
                tier = obj["tier"]
                token = "a" if tier == 0 else ("b" if tier%2 else "e")+format((tier-1)//2, "x")
                common = dict(schema=SCHEMA, run=self.ctx.run, viewer=v, token=token,
                              pts_us=obj["pts_us"], event=obj["event"], index=obj["index"])
                m = self.marks.get(key, {})
                for stage, name in (("opened", "opened"), ("admit", "admitted"), ("join", "join"),
                                    ("committed", "committed"), ("handoff", "handoff")):
                    if m.get(stage) is not None:
                        seqs[v] += 1
                        yield dict(**common, seq=seqs[v], time_us=m[stage], kind="stage", stage=name)
                if "read" in m:
                    seqs[v] += 1
                    yield dict(**common, seq=seqs[v], time_us=m["read"], kind="ReceiveComplete")
                    if "invalid" in m or "validated" in m and m.get("bytes") == obj["app_B"]:
                        seqs[v] += 1
                        invalid = "invalid" in m
                        yield dict(**common, seq=seqs[v], ref=seqs[v]-1, kind="invalid" if invalid else "valid",
                                   time_us=m["invalid" if invalid else "validated"])
                if fixture and (role, key[0]) in self.coverage and self.seals[role]["through"] >= obj["schedule_us"]:
                    seqs[v] += 1
                    yield dict(**common, seq=seqs[v], time_us=self.seals[role]["through"], kind="seal")
        journal.read(frames())
        if not fixture:
            # A clean observed read bounds its own earliest time. Never seal a negative.
            for member,data in journal.members.items():
                if data.receipts and (f"v{member.viewer}",member.viewer+1) in self.coverage:
                    data.observed_first=True
        return journal

    def sender_complete(self,c):
        tag="relay",c
        e=self.evidence
        return ("relay" in self.seals and self.seals["relay"]["through"]>=self.end
                and c-1 in e.balances and all((tag,a) in e.fences for a in range(0,66,2))
                and all(k in self.dispositions and self.marks.get(k,{}).get("selected") is not None
                        for k in self.objects if k[0]==c and 0<k[1]<66)
                and tag in e.observer_joins and tag in e.stopped and tag in e.settlement.watermarks
                and not self.faults and not self.gaps and not any(k[0]==c for k in e.totals))

    def paths(self):
        """Direct exercise witnesses are joined on one actual version and clone."""
        bits = {}
        complete={c:self.sender_complete(c) for c in (1,2,3)}
        for v in range(3):
            bits[f"v{v}_isolation"] = v in self.evidence.isolation
            bits[f"v{v}_join"] = bits[f"v{v}_tick"] = bits[f"v{v}_suppression"] = False
        for key, obj in self.objects.items():
            c, alias, group, ordinal = key
            if not c or alias == 66:
                continue
            v, i = c-1, obj["index"]
            m = self.marks.get(key, {})
            upload = self.marks.get((0, alias+1, group, ordinal), {})
            if not alias:
                if all(all(stage in k for stage in ("offered","first_app","read","validated","gen")) for k in (upload,m)) and upload["gen"]==m["gen"]:
                    bits[f"v{v}_tick"] = True
                continue
            if m.get("selected") is False and "opened" not in m and "header" not in m and complete[c]:
                bits[f"v{v}_suppression"] = True
            snap = self.snapshots.get((v, i))
            if not snap or (v, i) not in self.selection or snap.get("winner") is None:
                continue
            sample = self.marks.get((c, 66, 0, snap["winner"]), {})
            if (m.get("selected") and all(m.get(k) is not None for k in ("admit", "first_app", "validated"))
                    and all(k in sample for k in ("offered", "first_app", "read", "commit"))
                    and all(k in upload for k in ("offered","first_app","read","validated","gen"))
                    and m.get("gen")==upload["gen"] and "read" in m):
                bits[f"v{v}_join"] = True
        return bits


def summarize(rows, t0, pictures):
    """Timing and availability by scheduled cohort, with the last three outside the ratio."""
    from i1.reductions import tails
    series = defaultdict(list)
    for row in rows:
        c, alias, _, j = row["key"]
        if alias in (0, 1, 66):
            series[c, alias].append((j, row))
    result = {}
    for key, items in series.items():
        items.sort()
        report = key[1] == 66
        expected = pictures if report else 3*pictures
        require([j for j, _ in items] == list(range(expected)), "cohort")
        ages, commits, arrivals, waits = [], [], [], []
        reasons = Counter()
        for j, m in items:
            if "validated" in m and "read" in m:
                arrivals.append(m["read"])
                ages.append(m["read"]-m["schedule"])
            if "commit" in m:
                commits.append(m["commit"]-m["schedule"])
            if "first_app" in m and "offered" in m:
                waits.append(m["first_app"]-m["offered"])
            if report and j+3 < pictures:
                due = t0+g(j+3)
                if "commit" in m and m["commit"] <= due:
                    reasons["available"] += 1
                elif m.get("read", due+1) <= due:
                    reasons["validation" if "commit" in m else "unknown"] += 1
                elif m["D"] in ("unknown","not_observed_by_cutoff"):
                    reasons["unknown"] += 1
                else:
                    reasons["late" if "read" in m else "absent"] += 1
        result[key] = dict(read=tails(ages, expected), commit=tails(commits, expected) if report else None,
                           gaps=tails([b-a for a, b in zip(arrivals, arrivals[1:])], expected-1),
                           queue=tails(waits, expected), reasons=dict(reasons))
    return result
