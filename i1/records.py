"""Bounded, non-blocking producer and streaming reader for I1 v1 shards."""
from collections import Counter
from hashlib import sha256
import os
from threading import Condition, Thread

from i1.common import RUN, decode, digest, encode, integer, require
from i1.schema import LIMITS as L, MIB

VERSION = "mv.i1.records.1"
WIDTH = 1024                    # includes framing, numeric fields, tags and LF
CAP = {"launcher": 65536, "relay": 2097152, "proxy": 2097152,
       **{r: 1048576 for r in ("shared", "v0", "v1", "v2")}}
AUX = dict(inputs=64*MIB, inventory=32*MIB, reductions=2048*MIB, spill=0,
           summaries=256*MIB, supervisor=32*MIB)
KINDS = 128
QUEUE = 32768


def worksheet(ceiling=WIDTH, extras=None):
    roles = {k: dict(rows=v, shards=(v+65535)//65536, max_B=v*ceiling,
                     headers_B=2*WIDTH*((v+65535)//65536), reserve_B=MIB)
             for k, v in CAP.items()}
    extra = AUX if extras is None else extras
    require(set(extra) == set(AUX) and all(integer(v) >= 0 for v in extra.values()), "auxiliary")
    total = sum(r["max_B"]+r["headers_B"]+r["reserve_B"] for r in roles.values())+sum(extra.values())
    require(WIDTH <= ceiling <= L["record_B"] and total <= L["output_B"], "storage")
    require(QUEUE*(ceiling+128) <= L["queue_B"], "producer")
    # One contiguous bytearray, no queue of Python dicts or per-slot metadata.
    return dict(roles=roles, aux=extra, total_B=total, margin_B=L["output_B"]-total,
                queue_B=QUEUE*ceiling, native_queue_budget_B=QUEUE*(ceiling+128), burst=QUEUE, max_B=ceiling,
                proxy=dict(datagrams=L["proxy_datagrams"], other=L["proxy_edges"]))


def checked_line(data):
    raw = encode(data)
    require(len(raw) <= WIDTH and decode(raw) == data, "record")
    return raw


def shape(seq, at, kind, scope, fields):
    integer(seq, 1)
    integer(at)
    for tag in kind, scope:
        require(type(tag) is str and 0 < len(tag) <= 48 and tag.isascii(), "tag")
    require(type(fields) is dict, "fields")
    return [seq, at, kind, scope, fields]


class Recorder:
    """One directory and one consumer per process. On loss retain the prefix."""
    def __init__(self, path, run, role, cap=None, queue=QUEUE, shard=65536):
        require(RUN.fullmatch(run) and role in CAP, "binding")
        self.cap = integer(CAP[role] if cap is None else cap, 1, CAP[role])
        self.shard = integer(shard, 1, 65536)
        self.size = integer(queue, 1, QUEUE)
        self.ring = bytearray(WIDTH*self.size)
        self.cv = Condition()
        self.path = path
        self.path.mkdir(mode=0o700)
        self.id = [VERSION, run, role]
        self.reserved = (path/"seal").open("xb")
        os.posix_fallocate(self.reserved.fileno(), 0, MIB)
        self.seen = Counter()
        self.written = Counter()
        self.high = self.bytes_high = self.bytes = 0
        self.attempts = self.head = self.tail = self.persisted = 0
        self.first_loss = self.error = None
        self.closing = False
        self.chain = digest(encode(self.id))
        self.shards = 0
        self.thread = Thread(target=self._consume, daemon=True)
        self.thread.start()

    def put(self, at, kind, scope, **fields):
        with self.cv:
            require(not self.closing, "producer closed")
            self.attempts += 1
            n = self.attempts
            try:
                row = shape(n, at, kind, scope, fields)
                require(kind in self.seen or len(self.seen) < KINDS, "kind overflow")
            except (ValueError, TypeError):
                kind, scope, at = "schema_error", "all", 0
                row = None
            self.seen[kind] += 1
            if self.first_loss:
                return False
            try:
                require(row and n <= self.cap, "quota or schema")
                if self.id[2] == "proxy":
                    count = self.seen["datagram"]
                    require(max(count, n-count) <= 1048576, "proxy quota")
                require(self.tail-self.head < self.size, "queue")
                raw = checked_line(row)
                i = (self.tail % self.size)*WIDTH
                self.ring[i:i+len(raw)] = raw
                self.tail += 1
                self.bytes += len(raw)
                self.high = max(self.high, self.tail-self.head)
                self.bytes_high = max(self.bytes_high, self.bytes)
                self.cv.notify()
                return True
            except (ValueError, TypeError, OverflowError, RecursionError) as exc:
                self.first_loss = [n, at, scope, str(exc)[:80]]
                return False

    def _consume(self):
        try:
            while True:
                with self.cv:
                    self.cv.wait_for(lambda: self.head < self.tail or self.closing)
                    if self.head == self.tail:
                        return
                path = self.path/f"{self.shards:05}.i1"
                with path.open("xb") as f:
                    start = self.head+1
                    h = sha256()
                    hdr = checked_line(self.id+[self.shards, start, self.chain])
                    f.write(hdr)
                    h.update(hdr)
                    for pos in range(self.shard):
                        with self.cv:
                            self.cv.wait_for(lambda: self.head < self.tail or self.closing)
                            if self.head == self.tail:
                                break
                            i = (self.head % self.size)*WIDTH
                            end = self.ring.index(10, i, i+WIDTH)+1
                            raw = bytes(self.ring[i:end])
                            self.bytes -= len(raw)
                            self.head += 1
                        seq, at, kind, _, _ = decode(raw)
                        if not pos:
                            first = at
                        f.write(raw)
                        h.update(raw)
                        self.written[kind] += 1
                        self.persisted = seq
                    end = checked_line(["end", start, seq, first, at, h.hexdigest()])
                    f.write(end)
                    f.flush()
                    os.fsync(f.fileno())
                    self.chain = digest(end)
                    self.shards += 1
        except Exception as exc:
            with self.cv:
                self.error = type(exc).__name__
                self.first_loss = [self.persisted+1, None, "all", self.error]

    def close(self, through, balances, status="closed", timeout=2):
        with self.cv:
            require(not self.closing, "double close")
            self.closing = True
            self.cv.notify()
        self.thread.join(timeout)
        require(not self.thread.is_alive(), "writer join")
        seal = dict(id=self.id, cap=self.cap, queue=self.size, shard=self.shard, shards=self.shards,
                    attempted=dict(self.seen), persisted=dict(self.written), last=self.persisted,
                    lost=self.attempts-self.persisted, first_loss=self.first_loss,
                    chain=self.chain, high=self.high, bytes_high=self.bytes_high,
                    through=integer(through), balances=balances, status=status, error=self.error)
        raw = encode([seal, digest(encode(seal))])
        require(len(raw) <= MIB, "seal capacity")
        with self.reserved as f:
            f.write(raw)
            f.truncate()
            f.flush()
            os.fsync(f.fileno())
        return seal


def line(f, limit=WIDTH):
    raw = f.readline(limit+1)
    require(0 < len(raw) <= limit, "line length")
    obj = decode(raw)
    require(raw == encode(obj), "canonical line")
    return obj, raw


def replay(path, run, role, receive, cap=None, queue=QUEUE, shard=65536):
    """Deliver even a surviving prefix for audit. A return value proves continuity."""
    source = iterate(path, run, role, cap, queue, shard)
    while True:
        try:
            row = next(source)
        except StopIteration as done:
            return done.value
        receive(row)


def iterate(path, run, role, cap=None, queue=QUEUE, shard=65536):
    """The final return value is the seal. Partial iteration never proves continuity."""
    expected = [VERSION, run, role]
    count = Counter()
    chain = digest(encode(expected))
    n = 0
    files = sorted(path.glob("*.i1"))
    quota = CAP[role] if cap is None else integer(cap, 1, CAP[role])
    require(len(files) <= (quota+shard-1)//shard, "extra shards")
    for index, p in enumerate(files):
        require(p.name == f"{index:05}.i1", "shard gap")
        with p.open("rb") as f:
            start = n+1
            header, raw = line(f)
            require(raw == encode(expected+[index, start, chain]), "header")
            h = sha256(raw)
            while True:
                row, raw = line(f)
                if row[0] == "end":
                    require(n >= start and (index+1 == len(files) or n-start+1 == shard), "short shard")
                    require(raw == encode(["end", start, n, first, at, h.hexdigest()]), "trailer")
                    require(not f.read(1), "trailing data")
                    chain = digest(raw)
                    break
                seq, at, kind, scope, fields = shape(*row)
                require(n < quota and seq == n+1 and seq < start+shard, "sequence")
                if seq == start:
                    first = at
                n = seq
                h.update(raw)
                count[kind] += 1
                yield row
    with (path/"seal").open("rb") as f:
        (s, checksum), _ = line(f, MIB)
        require(not f.read(1) and checksum == digest(encode(s)), "seal checksum")
    require(set(s) == set("id cap queue shard shards attempted persisted last lost first_loss chain high bytes_high through balances status error".split()), "seal schema")
    require(s["id"] == expected and s["chain"] == chain and integer(s["shards"]) == len(files)
            and integer(s["cap"]) == quota and integer(s["queue"]) == queue and integer(s["shard"]) == shard
            and integer(s["last"]) == n and s["error"] is None, "seal identity")
    integer(s["through"])
    require(integer(s["high"], int(n > 0), min(n, queue))*WIDTH >= integer(s["bytes_high"])
            and encode(dict(count)) == encode(s["persisted"]) == encode(s["attempted"])
            and s["first_loss"] is None and integer(s["lost"]) == 0, "recorder gap")
    require(s["status"] in ("closed", "reset", "drain_stop") and isinstance(s["balances"], dict), "close")
    if role == "proxy":
        require(max(count["datagram"], n-count["datagram"]) <= 1048576, "proxy")
    return s
