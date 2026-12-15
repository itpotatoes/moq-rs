"""One W4 owner in the original parent, with a durable charge chain and bounded fork RPC."""
from hashlib import file_digest
from contextlib import contextmanager
import os
import select
import socket

from i1.common import decode, digest, encode, integer, now, require
from i1.launch import immutable, load, sync
from i2 import plan, schema as c
from i2.capture.storage import Caps, Remaining, Storage, native

VERSION = "mv.i2.settlement.1"
WAL = "w4.ledger"
LIMIT = 128 << 10


def binding(ctx, number):
    return dict(slot=ctx.slot.stable_id, number=number, run=ctx.run, B=ctx.launch_us)


class History:
    def __init__(self, ctx, number, owner):
        self.path = ctx.directory/WAL
        self.identity = binding(ctx, number)
        self.prev = "0"*64
        self.seq = 0
        self.before = None
        with self.path.open("xb") as f:
            os.posix_fallocate(f.fileno(), 0, LIMIT)
        sync(ctx.directory)
        self.offset = 0
        self._batch = None
        # These precomputed charges have no intervening dependent writes.
        # Sync the entire prefix before exposing any reservation or starting
        # supervision, without spending a separate flush per role before B.
        self._append((dict(op="open", initial=owner.initial), *owner.operations))
        owner.sink = self.add

    def add(self, operation):
        if self._batch is None:
            self._append((operation,))
        else:
            self._batch.append(operation)

    @contextmanager
    def extension(self):
        # Intent is already durable. This sole-owner RPC mutates only the
        # in-memory charge. Flush it and its result before the caller can
        # publish the request, retaining any partial charge on error.
        require(self._batch is None, "nested extension")
        self._batch = []
        try:
            yield
        finally:
            rows, self._batch = self._batch, None
            if rows:
                self._append(rows)

    def _append(self, operations):
        offset, seq, prev, before = self.offset, self.seq, self.prev, self.before
        with self.path.open("r+b", buffering=0) as f:
            for operation in operations:
                seq += 1
                line = encode(dict(version=VERSION, attempt=self.identity, seq=seq, previous=prev,
                                   before=before, operation=operation))
                require(offset+len(line) <= LIMIT, "W4 ledger cap")
                require(os.pwrite(f.fileno(), line, offset) == len(line), "W4 short ledger")
                offset += len(line)
                prev = digest(line)
                before = operation.get("inventory", before)
            os.fsync(f.fileno())
        self.offset, self.seq, self.prev, self.before = offset, seq, prev, before


def recover(ctx, number, expected=None):
    raw = (ctx.directory/WAL).read_bytes()
    require(len(raw) == LIMIT, "W4 incomplete ledger")
    prev, before, owner = "0"*64, None, None
    closed, extensions = False, {}
    applied = []
    for seq, line in enumerate(raw.rstrip(b"\0").splitlines(keepends=True), 1):
        require(not closed, "operation after settlement")
        row = decode(line)
        op = row["operation"]
        require(line == encode(dict(version=VERSION, attempt=binding(ctx, number), seq=seq,
                                    previous=prev, before=before, operation=op)), "W4 history")
        if seq == 1:
            require(op["op"] == "open", "W4 bootstrap")
            init = dict(op["initial"])
            init["caps"] = Caps(**init["caps"])
            owner = Storage(**init)
        elif op["op"] in ("intent", "complete", "failed", "settled"):
            require(op["op"] != "failed" and op["inventory"] == owner.inventory.hexdigest()
                    and op["stage"] == owner.stage and op["charged"] == owner.charged
                    and op["common"] == owner.used, "W4 failure")
            if op["op"] == "settled":
                closed = True
                owner.settlement = op["roles"]
            if op["op"] == "intent":
                require(not getattr(owner, "active", None), "W4 partial")
                owner.active = op["action"]
            if op["op"] == "complete":
                require(getattr(owner, "active", None) == op["action"], "W4 orphan completion")
                if owner.active["op"] == "extend":
                    role = owner.active["role"]
                    require(role in extensions and extensions[role] == owner.inventory.hexdigest()
                            and owner.active["amount"] == owner.pending[role], "W4 extension result")
                    applied.append(role)
                elif owner.active["op"] == "archive":
                    require(op["result"] == digest((ctx.directory/"archive.json").read_bytes()), "W4 archive digest")
                elif owner.active["op"] == "quota":
                    require(op["result"] == owner.operations[-1]["result"], "W4 quota result")
                else:
                    raise ValueError("W4 action")
                owner.active = None
        else:
            if op["op"] == "quota":
                r = op["remaining"]
                owner.quota(Remaining(tuple(r["eligible"]), r["lifecycle"], r["suites"]),
                            *op["host"], release=op["release"], allocated_B=op["allocated_B"])
            else:
                require(op["op"] == "charge", "W4 operation")
                data = decode(bytes.fromhex(op["ledger"]))
                if isinstance(data, list):
                    action, role = data[:2]
                    if action == "reserve":
                        owner.reserve_native(role, data[2])
                    elif action == "extend":
                        require(role not in extensions, "duplicate extension")
                        owner.extend_native(role, data[3])
                        extensions[role] = owner.inventory.hexdigest()
                    else:
                        require(action == "cancel", "W4 native phase")
                        owner.cancel_native(role, data[3])
                else:
                    row = c.Storage.loads(encode(data))
                    if row.category == "journal":
                        owner.finish_native(row.artifact, row.total_B, row.sha256)
                    else:
                        path = ctx.directory/row.artifact
                        require(path.resolve() == path and ctx.directory in path.parents, "W4 path")
                        owner.append(row.category, row.artifact, path.read_bytes())
            require(encode(owner.operations[-1]) == encode(op), "W4 inventory mismatch")
        before, prev = op.get("inventory", before), digest(line)
    require(owner and not getattr(owner, "active", None) and (expected is None or expected == prev), "W4 partial")
    require(applied == sorted(extensions), "incomplete extension history")
    if closed and (ctx.directory/"release.json").is_file():
        publication = load(ctx.directory/"release.json")
        quotas = [op["result"] for op in owner.operations if op["op"] == "quota" and op["release"]]
        require(quotas == [publication["quota"]], "release allocation")
        for role, sha in extensions.items():
            require(load(ctx.directory/(role+".extend"))["ledger"] ==
                    load(ctx.directory/(role+".extended"))["ledger"] == sha, "extension receipt drift")
    return owner


class Client:
    def __init__(self, sock):
        self.sock = sock
        self.inventory = self

    def call(self, op, **kw):
        self.sock.sendall(encode(dict(op=op, **kw)))
        with self.sock.makefile("rb") as reader:
            response = decode(reader.readline(65536))
        require("error" not in response, response.get("error"))
        self.sha = response["inventory"]
        return response["result"]

    def hexdigest(self):
        return self.sha

    def extend_native(self, role, amount):
        self.call("extend", role=role, amount=amount)

    def quota(self):
        return self.call("quota")


class Owner:
    """The guard supervises independently while this process handles ordered charges."""
    def __init__(self, ctx, number, storage, precheck, reservations, bound):
        self.ctx, self.storage, self.precheck = ctx, storage, precheck
        self.history = History(ctx, number, storage)
        self.number, self.bound = number, bound
        self.due = [r for r, x in sorted(reservations.items()) if x["media_B"] > x["budget_B"]]
        self.docs = reservations
        self.server, other = socket.socketpair()
        self.client = Client(other)
        other.settimeout(18)
        self.archived = self.promoted = False

    def request(self, doc):
        from .live import retain
        op = doc["op"]
        action = {k: v for k, v in doc.items() if k != "documents"}
        self.storage.record("intent", action=action)
        if op == "archive":
            require(not self.archived, "archive repeat")
            documents = {name: bytes.fromhex(data) for name, data in doc["documents"].items()}
            validate(self.ctx, self.number, doc["manifest"], documents)
            record = retain(self.ctx.directory, self.storage, documents, self.bound)
            require(record["status"] == "retained", "archive refused")
            self.archived = True
            result = digest(encode(record))
        elif op == "quota":
            require(self.archived and not self.promoted, "quota phase")
            result = self.precheck()
            self.promoted = True
        else:
            require(op == "extend" and self.promoted and self.due and self.due[0] == doc["role"]
                    and self.docs[doc["role"]]["media_B"] == doc["amount"], "extension order")
            with self.history.extension():
                self.storage.extend_native(self.due.pop(0), doc["amount"])
                self.storage.record("complete", action=action, result=None)
            return None
        self.storage.record("complete", action=action, result=result)
        return result

    def serve(self):
        self.client.sock.close()
        with self.server as sock:
            sock.settimeout(2)
            with sock.makefile("rb") as reader:
                for _ in range(len(self.docs)+2):
                    # A reviewed comparison B may be well ahead of the guard.
                    # Idle waiting before B does not consume the setup RPC window.
                    wait = 21+max(0, self.ctx.launch_us-now())/1_000_000
                    if not select.select([sock], [], [], wait)[0]:
                        return
                    line = reader.readline(self.bound*2+4096)
                    if not line:
                        return
                    try:
                        result = self.request(decode(line))
                        response = dict(result=result, inventory=self.storage.inventory.hexdigest())
                    except Exception as exc:
                        response = dict(error=str(exc)[:128])
                        self.storage.record("failed", **response)
                    sock.sendall(encode(response))
                    if "error" in response:
                        return


def validate(ctx, number, manifest, docs):
    master = decode(docs["master.json"])
    names = {"master.json", "opportunities.json", "truth.json"} | {r+".json" for r in plan.topology(ctx.slot)}
    require(set(docs) == names and master["run"] == ctx.run and master["slot_id"] == ctx.slot.stable_id
            and master["timeline"] == ctx.timeline.as_dict() and master["number"] == number
            and master["hashes"] == {k: digest(v) for k, v in docs.items() if k != "master.json"}
            and digest(docs["master.json"]) == manifest and all(docs.values()), "private archive identity")


def native_inventory(path, role, emit=lambda *_: None):
    run = path.name
    reserved = load(path/(role+".reserved"))
    require(set(reserved) == {"role", "run", "budget_B", "media_B", "bound_B", "rows"}
            and reserved["role"] == role and reserved["run"] == run
            and integer(reserved["media_B"]) >= integer(reserved["budget_B"], 1), "native identity")
    completion = load(path/(role+".completion"))
    require(set(completion) == {"version", "run", "role", "at", "seal_sha256", "reserved_B", "encoded_B"}
            and completion["version"] == "mv.i2.completion.1" and completion["role"] == role
            and completion["run"] == run and integer(completion["at"]) > 0, "native completion")
    root = path/role
    require(root.is_dir() and root.resolve() == root, "native directory")
    seal = native(root, run, role, completion["seal_sha256"], emit)
    budget = reserved["media_B"] if (path/(role+".extended")).exists() else reserved["budget_B"]
    require(integer(completion["reserved_B"]) == seal["reserved_B"] == budget
            and integer(completion["encoded_B"]) == seal["encoded_B"]
            and completion["at"] >= seal["through"] and "queued_B" in seal and "drained_B" in seal, "native seal")
    files = sorted(root.iterdir())
    require({x.name for x in files} == {"seal", *(f"{i:05}.i1" for i in range(seal["shards"]))}, "native files")
    manifest = []
    for p in files:
        require(p.is_file() and not p.is_symlink() and p.stat().st_nlink == 1, "native file")
        st = p.stat()
        with p.open("rb") as f:
            manifest.append([role+"/"+p.name, st.st_size, max(st.st_size, 512*st.st_blocks),
                             file_digest(f, "sha256").hexdigest()])
    return dict(files=manifest, held=sum(x[2] for x in manifest), digest=digest(encode(manifest)),
                reserved_B=budget, seal=completion["seal_sha256"], at=completion["at"])


def settle(owner, audit):
    storage, path = owner.storage, owner.ctx.directory
    results = {}
    for role, doc in owner.docs.items():
        try:
            if role in audit.never_started and not (path/role).exists() and audit.journal_intact:
                proof = immutable(path/(role+".cancelled"), dict(run=path.name, role=role,
                                  reason="never_started", launcher=digest((path/"launcher"/"seal").read_bytes())))
                storage.cancel_native(role, proof)
                results[role] = dict(cancelled=proof)
            else:
                record = native_inventory(path, role)
                require(record["reserved_B"] == storage.pending[role] and record["at"] <= audit.exits[role][0],
                        "applied native reservation")
                storage.finish_native(role, record["held"], record["digest"])
                results[role] = record
        except (OSError, TypeError, KeyError, IndexError, ValueError) as exc:
            results[role] = dict(failed=str(exc)[:128], charged=storage.pending.get(role))
            audit.issues.add(role, None, "gap", "native settlement")
    storage.record("settled", roles=results)
    immutable(path/"w4.settled", dict(version=VERSION, attempt=owner.history.identity, roles=results,
                                     head=owner.history.prev, inventory=storage.inventory.hexdigest()))
    recovered = recover(owner.ctx, owner.number, owner.history.prev)
    require(recovered.settlement == results and not storage.pending and not storage.failed and not recovered.pending
            and recovered.inventory.hexdigest() == storage.inventory.hexdigest()
            and recovered.raw_inventory() == storage.raw_inventory(), "W4 settlement")
    storage.sink = None
