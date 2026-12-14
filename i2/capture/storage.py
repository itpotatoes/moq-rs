"""Capacity proof and append-only retention accounting. No launcher."""
from collections import Counter
from hashlib import sha256
from math import ceil

from i1.common import digest, encode, integer, require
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


def worksheet():
    # Byte counts include maximum tags, 20-digit sequence/time fields, LF,
    # peer/connection identity and framing. See w4_aggregate_and_burst.
    mix = [(4*ceil(32768/6), 768), (4*ceil(13496/10), 800), (12, 1300),
           (6720, 256), (53564, 64), (53564, 64)]
    burst = sum(n*(size+202) for n, size in mix)
    peak = ceil(burst/WIDTH)
    # Native slots + len, bounded sync channel, two streaming scratch slots.
    memory = SLOTS*(WIDTH+128)+2*WIDTH
    total = sum(LIMITS.values())
    require(peak <= SLOTS and memory <= 64*MIB and total <= ATTEMPT, "capacity")
    return dict(peak_slots=peak, queue_B=memory, encoded_B=total, margin_B=ATTEMPT-total,
                burst_B=burst, rows=sum(n for n, _ in mix), series_B=491*total+COMMON)


def native(path, run, role, retained_seal_sha256, emit):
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
            s["first_loss"] is None and s["lost"] == 0 and
            s["status"] in ("closed", "reset", "drain_stop") and
            encode(s["attempted"]) == encode(count) == encode(s["persisted"]), "native coverage")
    require((s["slot_B"], s["cap"], s["queue"], s["shard"]) == (WIDTH, CAP[role], SLOTS, SHARD)
            and s["encoded_B"] == size <= CAP[role]*1024 and
            integer(s["bytes_high"], int(n > 0), size) <= integer(s["high"], int(n > 0), SLOTS)*WIDTH,
            "native quota")
    return s


class Storage:
    """W8 serializes calls including all writes. Feed original chunks exactly once.
    No file replacing or truncation API. Replay retained chunks to verify digests.
    """
    def __init__(self):
        self.totals = Counter()
        self.files = {}
        self.frozen = set()
        self.inventory = sha256()

    def append(self, category, artifact, chunk):
        require(artifact not in self.frozen, "immutable artifact")
        h, old, kind = self.files.get(artifact, (sha256(), 0, category))
        require(kind == category and type(chunk) is bytes, "artifact type")
        limit = COMMON if category == "common" else LIMITS[category]
        require(len(chunk)+self.totals[category] <= limit, "storage quota")
        prev = h.hexdigest() if artifact in self.files else None
        new = h.copy()
        new.update(chunk)
        row = c.Storage(category, artifact, len(chunk), old+len(chunk), new.hexdigest(), prev)
        self.inventory.update(row.dumps())
        self.totals[category] += len(chunk)
        self.files[artifact] = new, old+len(chunk), kind
        return row

    def correction(self, previous, artifact, raw_digests, review, score):
        """W8 supplies the signed-off raw inventory and review identifier.
        Keep original bytes immutable and retain an explicit provenance link.
        """
        require(artifact not in self.files and self.files[previous][2] == "score"
                and raw_digests and len(review) == 64 and bytes.fromhex(review).hex() == review,
                "versioned correction")
        for name, pin in raw_digests.items():
            h, _, category = self.files[name]
            require(category in ("journal", "input", "private_archive", "seal") and
                    h.hexdigest() == pin, "changed raw evidence")
        prior = self.files[previous][0].hexdigest()
        link = encode(dict(previous=previous, previous_sha256=prior, raw=raw_digests, review=review))
        row = self.append("score", artifact, link+score)
        self.frozen.update((*raw_digests, previous, artifact))
        return row

    def quota(self, remaining_including_current, free, available, rss):
        """Remaining includes failed/partial setup and all unused suite tries."""
        n = integer(remaining_including_current, 1, 491)
        common = self.totals["common"]
        used = sum(self.totals.values())-common
        remaining = n*worksheet()["encoded_B"]-used+COMMON-common
        q = c.Quota(self.inventory.hexdigest(), used, common, COMMON, remaining, RESERVE,
                    free, available, rss)
        require(free >= max(q.launch_free_min_B, remaining+RESERVE) and available >= q.memory_min_B
                and rss <= q.rss_limit_B and used <= q.attempt_limit_B, "insufficient capacity")
        return q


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
    limits = dict(identity=(16384, None), control=(256, None), incoming=(16384, None),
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
