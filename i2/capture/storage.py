"""Capacity proof and append-only retention accounting. No launcher."""
from collections import Counter
from dataclasses import asdict, dataclass
from threading import RLock
from hashlib import sha256
from math import ceil

from i1.common import decode, digest, encode, integer, require
from i1.records import CAP, line, shape
from i2 import schema as c

MIB = 1 << 20
GIB = 1 << 30
WIDTH = 1792
ATTEMPT = 12*GIB
RESERVE = 9*MIB  # five media roles, proxy, launcher, guard, sampler
SHARD = 65536
SLOTS = 32768
# Total bytes are enforced separately from max row width. Charge both ends
# of each shard and all breaks, even for an aborted partial stage.
JOURNAL = sum(n*1024 + 2*WIDTH*ceil(n/SHARD) for n in CAP.values())
LIMITS = dict(journal=JOURNAL, seal=RESERVE, launcher=32*MIB, guard=32*MIB,
              proxy=64*MIB, failed_stage=128*MIB, private_archive=256*MIB,
              export=1536*MIB, input=256*MIB, score=1024*MIB, other=256*MIB)
COMMON = 256*MIB
MEDIA = 2140*MIB  # RECORD 22 changes only Q13 M, including its upper bound.

# Q13 append, 2026-12-15. Existing category ceilings and 12 GiB hard
# limit remain in force even when a smaller aggregate reservation is used.
@dataclass(frozen=True)
class Caps:
    setup: int = 320*MIB
    media: int = MEDIA
    suite: int = 512*MIB
    common: int = COMMON

    def __post_init__(self):
        integer(self.setup, RESERVE, 320*MIB)
        integer(self.media, self.setup, MEDIA)
        integer(self.suite, RESERVE, 512*MIB)
        integer(self.common, 0, COMMON)


@dataclass(frozen=True)
class Remaining:
    """W8 rebuilds from locked history including this attempt. The three
    counts are eligible slots with 3, 2 or 1 starts left respectively.
    """
    eligible: tuple = (161, 0, 0)
    lifecycle: int = 2
    suites: int = 6

    def bound(self, caps):
        a, b, c_ = (integer(n, 0, 161) for n in self.eligible)
        require(a+b+c_ <= 161, "slot inventory")
        media = a+b+c_+integer(self.lifecycle, 0, 2)
        return (media*caps.media + (2*a+b)*caps.setup +
                integer(self.suites, 0, 6)*caps.suite + caps.common)


def concurrent(caps=Caps()):
    """Simultaneous maximum packed batches, with no drain credit.

    The byte cap per retained role applies independently of the line ceiling.
    Count branch, range and disposal batches separately. Even this subset
    of the concurrent producers can exhaust admission under an extended stall.
    """
    by_role = {}
    for role, n in CAP.items():
        sessions = 4 if role == "relay" else 0 if role in ("proxy", "launcher") else 1
        chunks = sessions*(2*ceil(32768/6)+ceil(13496/10))
        # Maximum u64s including a full sequence, timestamps and session.
        u = (1 << 64)-1
        def width(tag, **fields):
            return len(encode([n, u, tag, role, fields]))
        base = dict(connection=3, session=u, actual=u, peer=47805, lock_order=u)
        branches = width("i2_branches", **base, first=u, data="f"*(6*8*16))
        pending = width("i2_pending", **base, data="f"*(10*5*16))
        tail = width("i2_tail", observer=u, data="f"*(6*8*16))
        require(max(branches, pending, tail) <= WIDTH, "packed width")
        batch = sessions*((branches+tail)*ceil(32768/6)+pending*ceil(13496/10))
        framing = 2*WIDTH*ceil(n/SHARD)
        by_role[role] = dict(rows=n, queue_B=SLOTS*WIDTH, batch_rows=chunks, batch_B=batch,
                             empty_queue_slots=ceil(batch/WIDTH), framing_B=framing,
                             retained_B=n*1024+framing+MIB)
    # Charge all admitted journal bytes, shards and seals. Auxiliary
    # categories include writes for partial attempts, corrections and exports.
    native = sum(r["retained_B"] for r in by_role.values())
    outer = sum(LIMITS.values())
    require(native <= JOURNAL+RESERVE and outer <= ATTEMPT, "outer bound")
    # Producers may make one byte of Application progress per poll. This
    # finite counterexample already exceeds the relay row budget. Pending
    # polls are additional and have no lower bound on spacing.
    polls = 3*11816*64
    return dict(roles=by_role, native_B=native, outer_B=outer,
                one_byte_polls=polls, remaining_media_B=caps.media-native,
                lossless=native <= caps.media and polls <= CAP["relay"])


def worksheet(caps=Caps(), remaining=Remaining()):
    memory = SLOTS*(WIDTH+128)+2*WIDTH
    total = sum(LIMITS.values())
    require(memory <= 64*MIB and total <= ATTEMPT, "capacity")
    from .burst import bounded
    wave = bounded(WIDTH, SLOTS)
    return dict(bursts=wave, queue_B=memory, encoded_B=total, margin_B=ATTEMPT-total,
                series_B=remaining.bound(caps), required_free_B=remaining.bound(caps)+13*GIB+RESERVE,
                 combined_burst_proved=all(v["margin_B"] > 0 for v in wave.values()))


def burst(role, occupied_slots, producers, expected):
    """Admission test for a W2/W3/W4 producer census. Supply sealed maximum
    concurrent counts, and each actual full-width encoded native line.
    Occupied slots include any partially filled tail. No assumed drain.
    """
    required = {"i2_branches", "i2_pending", "i2_counters", "i2_stats", "writer_interval",
                "i2_tail", "i2_disposal", "poll_totals", "terminal", "control", "shutdown"}
    if role == "relay":
        required.update(("gate", "input_span"))
    if role.startswith("v"):
        required.add("input_span")
    require(role in CAP and required <= expected.keys() == producers.keys(), "producer census")
    from .burst import packed_size
    rows = size = raw = 0
    for name, lines in producers.items():
        count = 0
        for buf in lines:
            require(type(buf) is bytes and len(buf) <= WIDTH and buf.endswith(b"\n"), "record width")
            seq, at, kind, owner, fields = shape(*decode(buf))
            require(owner == role and encode([seq, at, kind, owner, fields]) == buf and
                    (name in ("gate", "terminal", "control", "shutdown") or kind == name), "burst encoder")
            raw += len(buf)
            size += packed_size(seq, kind, fields, len(buf))
            count += 1
        require(count == integer(expected[name], 1), "producer multiplicity")
        rows += count
    peak = integer(occupied_slots, 0, SLOTS)+ceil(size/WIDTH)
    require(peak <= SLOTS and rows <= CAP[role], "stalled queue overflow")
    return dict(peak_slots=peak, burst_B=size, raw_B=raw, rows=rows, carry_in=occupied_slots)


def native(path, run, role, retained_seal_sha256, emit, *, audit_loss=False):
    """Strict streaming check. Unverified prefixes may be audited, never sealed."""
    identity = ["mv.i2.native.1", run, role]
    chain = digest(encode(identity))
    count, n, size, latest = Counter(), 0, 0, 0
    files = sorted(path.glob("*.i1"))
    require(len(files) <= ceil(CAP[role]/SHARD), "shard cap")
    for i, filename in enumerate(files):
        require(filename.name == f"{i:05}.i1", "shard order")
        with filename.open("rb") as f:
            header, buf = line(f, WIDTH)
            first = n+1
            require(buf == encode(identity+[i, first, chain]), "chain")
            h = sha256(buf)
            while True:
                item, buf = line(f, WIDTH)
                if item[0] == "end":
                    require(first <= n < first+SHARD and (i == len(files)-1 or n % SHARD == 0)
                            and buf == encode(["end", first, n, start, at, h.hexdigest()])
                            and not f.read(1), "trailer")
                    chain = digest(buf)
                    break
                seq, at, kind, owner, fields = shape(*item)
                require(seq == n+1 and owner == role and seq <= CAP[role], "sequence")
                latest = max(latest, at)
                if first == seq:
                    start = at
                n = seq
                h.update(buf)
                count[kind] += 1
                size += len(buf)
                emit(seq, at, kind, fields)
    with (path/"seal").open("rb") as f:
        (s, checksum), buf = line(f, MIB)
        require(not f.read(1) and digest(buf) == retained_seal_sha256 and
                digest(encode(s)) == checksum, "seal digest")
    for field in ("shards", "last", "through", "lost", "slot_B", "cap", "queue", "shard", "encoded_B"):
        integer(s[field])
    require(s["id"] == identity and s["chain"] == chain and s["shards"] == len(files)
            and s["last"] == n and s["through"] >= latest and s["error"] is None and
            encode(count) == encode(s["persisted"]), "native coverage")
    if "queued_B" in s or "drained_B" in s or s["lost"]:
        require(integer(s.get("queued_B"), s["bytes_high"], size) == integer(s.get("drained_B")),
                "native queue drain")
    if audit_loss and s["lost"]:
        require(isinstance(s["first_loss"], list) and len(s["first_loss"]) == 4, "native loss fields")
        first, when, owner, cause = s["first_loss"]
        attempts = Counter({k: integer(v, 1) for k, v in s["attempted"].items()})
        require(s["status"] == "failed" and owner == role and integer(first) == n+1
                and cause in ("queue", "reservation", "quota or schema", "width")
                and (when is not None or cause == "quota or schema")
                and integer(s.get("earliest_loss_us")) <= integer(when or 0) <= s["through"]
                and attempts >= count and sum(attempts.values()) == n+s["lost"]
                and (cause != "queue" or s["high"] == SLOTS and s["bytes_high"] > (SLOTS-1)*WIDTH), "native loss")
    else:
        require(s["first_loss"] is None and s["lost"] == 0 and s.get("earliest_loss_us") is None
                and s["status"] in ("closed", "reset", "drain_stop") and
                encode(s["attempted"]) == encode(count), "native coverage")
    require((s["slot_B"], s["cap"], s["queue"], s["shard"]) == (WIDTH, CAP[role], SLOTS, SHARD)
            and s["encoded_B"] == size <= CAP[role]*1024 and
            MIB+size+2*WIDTH*len(files) <= integer(s["reserved_B"], MIB, ATTEMPT) and
            integer(s["bytes_high"], int(n > 0), size) <= integer(s["high"], int(n > 0), SLOTS)*WIDTH,
            "native quota")
    return s


class Storage:
    """Serialized, single-attempt reservations. W8 persists the exact ledger
    and supplies fresh host and history evidence. A failed sink poisons the
    ledger and keeps its full reservation, even for partial output.
    """
    def __init__(self, caps=Caps(), *, suite=False, common_used=0, block=4096):
        self.caps = caps
        self.stage = "suite" if suite else "setup"
        self.lock = RLock()
        self.block = integer(block, 1)
        self.used = integer(common_used, 0, caps.common)
        self.charged = self.seals = 0
        self.totals = Counter()
        self.files = {}
        self.frozen = set()
        self.inventory = sha256(encode([self.stage, caps.setup, caps.media, caps.suite,
                                        caps.common, common_used, block]))
        self.remaining = self.raw = None
        self.failed = False
        self.pending = {}
        self.operations = []
        self.sink = None
        self.initial = dict(caps=asdict(caps), suite=suite, common_used=common_used, block=self.block)

    def record(self, op, **fields):
        row = dict(op=op, inventory=self.inventory.hexdigest(), stage=self.stage,
                   charged=self.charged, common=self.used, **fields)
        if self.sink:
            self.sink(row)
        else:
            self.operations.append(row)

    def quota(self, remaining_including_current, free, available, rss, *, release=False, allocated_B=0):
        """Invoke before first write and again immediately BEFORE any possible
        publication. The media reservation includes setup. No downgrade.
        """
        with self.lock:
            r = remaining_including_current
            require(not self.failed and isinstance(r, Remaining) and
                    (self.remaining is None or self.remaining == r), "remaining inventory")
            full = r.bound(self.caps)
            require(r.suites if self.stage == "suite" else sum(r.eligible)+r.lifecycle, "no remaining slot")
            # A reservation or rounded ledger charge need not occupy any
            # blocks yet. Subtract only independently allocated bytes.
            remaining = full-integer(allocated_B, 0, self.charged+self.used)
            q = c.Quota(self.inventory.hexdigest(), self.charged, self.used, self.caps.common,
                        remaining, RESERVE, free, available, rss)
            require(free >= q.launch_free_min_B+remaining+RESERVE and available >= q.memory_min_B
                    and rss <= q.rss_limit_B and self.charged <= q.attempt_limit_B, "insufficient capacity")
            if release:
                require(self.remaining is not None and self.stage == "setup", "release reservation")
                self.stage = "media"
            self.remaining = r
            self.record("quota", remaining=asdict(r), host=[free, available, rss], release=release,
                        allocated_B=allocated_B, result=q.as_dict())
            return q

    def _limit(self, ok, reason):
        if not ok:
            self.failed = True
            raise ValueError(reason)

    def _charge(self, category, n, ledger):
        require(self.remaining is not None and not self.failed, "inactive storage")
        # Reserve a whole allocation unit even for small or partial appends,
        # including the ledger itself. W8 adds observed metadata overhead.
        def allocated(size):
            return max(1, (size+self.block-1)//self.block)*self.block
        cost = allocated(n)+allocated(len(ledger))
        if category == "common":
            self._limit(self.used+cost <= self.caps.common, "common quota")
            self.used += cost
        else:
            cap = getattr(self.caps, self.stage)
            seal = self.seals + (n if category == "seal" else 0)
            self._limit(seal <= RESERVE and self.charged+cost+RESERVE-seal <= cap, "attempt quota")
            self.seals = seal
            self.charged += cost
        self.inventory.update(ledger)
        self.record("charge", category=category, amount=n, ledger=ledger.hex())

    def reserve_native(self, artifact, n):
        """Reserve one complete native role file set including its seal before
        Journal::start_i2. W8 must bind the final retained directory digest.
        """
        with self.lock:
            require(self.raw is None and artifact not in self.files and artifact not in self.pending,
                    "immutable artifact")
            integer(n, MIB, ATTEMPT)
            self._limit(self.totals["journal"]+n <= LIMITS["journal"], "journal allocation")
            self._charge("journal", n, encode(["reserve", artifact, n]))
            self.totals["journal"] += n
            self.pending[artifact] = n

    def extend_native(self, artifact, n):
        """Reserve the delta under the release barrier before Journal.extend_i2."""
        with self.lock:
            require(self.stage == "media" and artifact in self.pending, "media reservation")
            old = self.pending[artifact]
            integer(n, old+1, ATTEMPT)
            self._limit(self.totals["journal"]+n-old <= LIMITS["journal"], "journal allocation")
            self._charge("journal", n-old, encode(["extend", artifact, old, n]))
            self.totals["journal"] += n-old
            self.pending[artifact] = n

    def finish_native(self, artifact, retained_bytes, directory_sha256):
        with self.lock:
            require(not self.failed and artifact in self.pending, "native reservation")
            if not 0 <= retained_bytes <= self.pending[artifact]:
                self.failed = True
                raise ValueError("native growth")
            row = c.Storage("journal", artifact, retained_bytes, retained_bytes, directory_sha256, None)
            self._charge("journal", 0, row.dumps())
            self.files[artifact] = directory_sha256, retained_bytes, "journal"
            self.frozen.add(artifact)
            del self.pending[artifact]
            return row

    def cancel_native(self, artifact, proof):
        """Proved non-creation only. Preserve the full charge."""
        with self.lock:
            require(artifact in self.pending and not self.failed and self.raw is None
                    and len(proof) == 64 and bytes.fromhex(proof).hex() == proof, "cancellation")
            self._charge("journal", 0, encode(["cancel", artifact, self.pending[artifact], proof]))
            self.frozen.add(artifact)
            del self.pending[artifact]

    def raw_inventory(self):
        return {name: h if isinstance(h, str) else h.hexdigest()
                for name, (h, _, category) in self.files.items() if category not in ("export", "score")}

    def append(self, category, artifact, chunk, *, write=None):
        with self.lock:
            require(artifact not in self.frozen, "immutable artifact")
            if category == "score":
                require(self.raw is None and not self.pending and self.raw_inventory(), "first score inventory")
                raw = self.raw_inventory()
                row = self._append(category, artifact, encode(dict(raw=raw))+chunk, write)
                self.raw = raw
                self.frozen.update((*raw, artifact))
                return row
            require(self.raw is None or category == "export", "immutable raw inventory")
            return self._append(category, artifact, chunk, write)

    def _append(self, category, artifact, chunk, write):
        require(artifact not in self.frozen and artifact not in self.pending, "immutable artifact")
        h, old, kind = self.files.get(artifact, (sha256(), 0, category))
        require(kind == category and type(chunk) is bytes, "artifact type")
        limit = self.caps.common if category == "common" else LIMITS[category]
        self._limit(len(chunk)+self.totals[category] <= limit, "storage quota")
        prev = h.hexdigest() if artifact in self.files else None
        new = h.copy()
        new.update(chunk)
        row = c.Storage(category, artifact, len(chunk), old+len(chunk), new.hexdigest(), prev)
        self._charge(category, len(chunk), row.dumps())
        self.totals[category] += len(chunk)
        if write is not None:
            self.failed = True
            written = write(row, old, chunk)
            require(type(written) is int and written == len(chunk), "partial storage write")
            self.failed = False
        self.files[artifact] = new, old+len(chunk), kind
        return row

    def correction(self, previous, artifact, raw_digests, review, score, *, write=None):
        with self.lock:
            require(artifact not in self.files and previous in self.frozen and self.files[previous][2] == "score"
                    and len(review) == 64 and bytes.fromhex(review).hex() == review, "versioned correction")
            require(self.raw and self.raw == raw_digests == self.raw_inventory(), "changed raw evidence")
            prior = self.files[previous][0].hexdigest()
            link = encode(dict(previous=previous, previous_sha256=prior, raw=raw_digests, review=review))
            row = self._append("score", artifact, link+score, write)
            self.frozen.add(artifact)
            return row


def media_plan(items, history=2048, skips=0):
    """One full-copy store, declared sizes including partially received work."""
    require(history == 2048 and skips == 0, "history")
    pictures, counts, sizes = Counter(), Counter(), Counter()
    seen = set()
    for key, size in items:
        require(key not in seen and key.media in ("tick", "report", "visual"), "duplicate member")
        seen.add(key)
        counts[key.media] += 1
        sizes[key.media] += integer(size, 1)
        if key.media == "visual":
            require(32 < size <= 262144+32, "visual payload")
            pictures[key.index] += size
            require(pictures[key.index] <= 256*1024, "picture capacity")
        elif key.media == "report":
            require(size == 32, "report length")
        else:
            require(size == (208 if key.index % 9 == 0 else 210), "tick length")
    require(counts["visual"] <= 11816 and counts["tick"] <= 1260 and counts["report"] <= 420
            and counts["visual"]+counts["tick"] <= 13076 and sizes["tick"] <= 512*1024
            and sizes["report"] <= 32*1024 and sizes["visual"]+sizes["tick"] <= 96*MIB, "store")
    return counts, sizes


def charges(rows, expected):
    """One role. Charge ID is unique within (session, resource).
    expected maps (physical key, resource, charge_id) to independently declared B.
    End and cancellation keep ownership through actual join/release.
    """
    limits = dict(identity=(16384, None), control=(c.Definitions().tasks_per_session, None), incoming=(16384, None),
                  outgoing=(16384, None), visual=(11816, 96*MIB), store=(13076, 96*MIB),
                  preanchor=(160, 2*MIB), tick=(1260, 512*1024), report=(420, 32*1024))
    live, seen, prior, peaks, occupancy = {}, set(), {}, Counter(), Counter()
    identities = set()
    waiting = {}
    for r in rows:
        resource, b = r.resource, r.work.binding
        count, size = limits[resource]
        scope = (resource, None if resource in ("identity", "store") else b.session)
        key = r.work, resource, r.charge_id
        member = (scope, r.charge_id)
        order = (b.session, r.order.domain)
        then, seq = prior.get(order, (0, 0))
        require(r.order.at_us >= then and r.order.seq > seq, "charge order")
        prior[order] = r.order.at_us, r.order.seq
        require(expected.get(key) == r.bytes_B, "charge identity")
        if r.action == "acquire":
            require(member not in seen, "duplicate charge")
            if resource == "identity":
                identities.add(member)
                require(len(identities) <= 16384, "retained identities")
            seen.add(member)
            live[member] = key
            sign = 1
        else:
            require(live.pop(member, None) == key, "release once")
            sign = -1
        if resource == "preanchor":
            pictures = waiting.setdefault(scope, Counter())
            pictures[r.work.logical.index] += sign
            if not pictures[r.work.logical.index]:
                del pictures[r.work.logical.index]
            require(len(pictures) <= 5, "pre-anchor pictures")
        for unit, value, cap in (("count", 1, count), ("B", r.bytes_B, size)):
            k = scope, unit
            occupancy[k] += sign*value
            require(0 <= occupancy[k] and (cap is None or occupancy[k] <= cap), "resource capacity")
            peaks[k] = max(peaks[k], occupancy[k])
    require(not live and len(seen) == len(expected), "charge inventory")
    return peaks
