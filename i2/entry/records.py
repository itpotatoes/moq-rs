"""Normalized W8 records: schema.Entry and schema.Exposure events under a W8
derivative header (role ``ROLE``), sealed for the W5 and W7 inventories.

Every row is read from primary evidence only: the launcher journal, the
participant control documents, the publication files, the guard end record and
samples, the series veto folder and the consumed authorization. The launcher's
attempt.json summary is never read. An unproved Exposure field stays "unknown".
Safety is verified against the guard's 100 ms series.
Other observations commit to the primary inputs. W5 may use them only after
review.verify independently reconciles the corresponding native records.

The records certify only the start they describe: the launch intent and any
consumed authorization must name this attempt (LD F15). A failed derivative
export never erases the independently proved entry fact: it is written first
and carried by `ExportGap` (LD F16).
"""
from collections import Counter
from dataclasses import asdict
import os
from pathlib import Path

from i1.common import decode, digest, encode, integer, require
from i1.launch import immutable, load, sync
from i1.records import replay as launcher_rows
from i2 import plan, schema as c
from i2.capture import safety
from i2.replay.evidence import Journal
from . import authority, retention
from .release import VERSION as RELEASE_VERSION

ROLE = "w8.entry"
ROWS, SEAL, FACTS = "w8.entry.rows", "w8.entry.seal", "w8.entry.facts"
ATTEST = 32                # sample references per attestation row (row <= 2,048 B)
PERIOD = safety.PERIOD     # the guard's 100 ms grid from B
BAD = (OSError, TypeError, KeyError, IndexError, ValueError, AttributeError)


class ExportGap(ValueError):
    """The derivative export failed. Carries the entry fact the caller proved
    independently, so an export gap is never read as an unknown entry."""
    def __init__(self, entry, cause):
        super().__init__("derivative export: "+cause)
        self.entry, self.cause = entry, cause


def _doc(path):
    return load(path) if path.is_file() else None


OBSERVATIONS = {
    "pins": ("archive.json", "release.json"), "tasks": ("guard.end",),
    "clock": ("guard.end", "release.json"), "priority": ("archive.json",),
    "socket": ("guard.end",), "resource": ("guard.end", "w4.settled"),
    "capture": ("w4.settled",), "generation": ("archive.json", "release.json"),
    "terminal": ("guard.end", "w4.settled"), "isolation": ("archive.json", "guard.end"),
    "control": ("release.json",), "transport": ("w4.settled",), "link": ("proxy.inventory",),
}


def stamp(name, run, events):
    """W5's attestation digest (i2.replay `attested`)."""
    return digest(encode([name, run, [digest(e.compact()) for e in events]]))


def _authorized(attempt, series_root, sha):
    """The consumed authorization names this attempt's try and slot."""
    spent = load(authority.folder(series_root)/"consumed"/sha)
    a = authority.load(series_root, sha)
    require(spent["authorization"] == sha and spent["attempt"] == a.attempt == attempt.number
            and spent["action"] == a.action and spent["target"] == a.target
            and authority.names_slot(a, attempt.slot), "consumed authorization")
    return spent


def read_samples(directory):
    samples = []
    with (directory/"guard.samples").open("rb") as source:
        for line in source:
            sample, row = decode(line)
            s = c.Sample.loads(encode(sample))
            require(encode([sample, row]) == line and s.inventory_sha256 == digest(encode(row)),
                    "safety sample inventory")
            samples.append((s, row))
    return samples


def complete(guard, samples, B):
    """The guard's series covers every 100 ms bin from B through its end, and
    each sample's W4 validity recomputes from its own row (LD F14)."""
    try:
        end = integer(guard["end"])
        require(guard["B"] == B and end >= B, "series epoch")
        n = (end-B)//PERIOD+1
        require([s.scheduled_us for s, _ in samples] == [B+k*PERIOD for k in range(n)], "series grid")
        seen = {}
        for s, row in samples:
            due, at, done = s.scheduled_us, integer(row["actual_us"]), integer(row["end_us"])
            require(tuple(row["owner"]) == tuple(guard["owner"]), "ledger owner pin")
            require(tuple(row.get("controller", ())) == tuple(guard.get("controller", ())), "dispatcher pin")
            ok = (row["skipped"] == 0 and due <= at <= done < due+PERIOD and done <= end
                  and safety.safe(row))
            if ok:
                for name, r in row["processes"].items():
                    identity = r["pid"], r["start"]
                    ok &= seen.setdefault(name, identity) == identity
            require(s.valid is True and ok is True, "sample validity")
        if guard.get("controller") is not None:
            require(guard["controller_last"] == row["processes"]["controller"], "dispatcher tail")
        return True
    except BAD:
        return False


def _release_verified(release, attempt):
    try:
        body = {k: v for k, v in release.items() if k != "id"}
        return (digest(encode(body)) == release["id"] and body["run"] == attempt.run
                and body["manifest"] == attempt.manifest_sha256 and body["version"] == RELEASE_VERSION)
    except BAD:
        return False


def events(attempt, directory, series_root, *, authorization=None):
    """(header, events) for one attempt directory. Raises on unreadable primary
    evidence and on evidence of a different start."""
    header = c.Header.for_attempt(attempt, ROLE)
    run = attempt.run
    roles = tuple(plan.topology(attempt.slot))
    media = [r for r in roles if r != "proxy"]
    rows = []
    launcher_rows(directory/"launcher", run, "launcher", rows.append)
    begins = [data for _, _, kind, _, data in rows if kind == "begin"]
    require(len(begins) == 1 and begins[0]["manifest"] == attempt.manifest_sha256
            and begins[0]["slot"] == attempt.slot.stable_id and begins[0]["number"] == attempt.number,
            "launch intent")
    B = integer(begins[0]["B"])
    pending = []           # (at_us, record)

    def entry(action, participant, at, generation=0, permission=None):
        pending.append((integer(at), c.Entry(action, participant, integer(generation), permission, ())))

    if authorization is not None:
        spent = _authorized(attempt, series_root, authorization)
        entry("authorize", "launcher", spent["at"], spent["attempt"], authorization)
    release = _doc(directory/"release.json")
    spawned = set()
    for _, at, kind, _, data in rows:
        if kind == "begin":
            entry("launch_intent", "launcher", at, data["number"], data["manifest"])
        elif kind == "spawn":
            spawned.add(data["role"])
            entry("spawn", data["role"], at, data["start"])
        elif kind == "never_started":
            entry("never_started", data["role"], at)
        elif kind == "publish":
            require(release is not None and data["release"] == release["id"], "publication row")
            entry("publish", "launcher", at, 0, release["id"])
    withheld = _doc(directory/"withheld")
    if withheld:
        entry("withhold", "launcher", withheld["at"])
    staged = _doc(directory/"release.staged")
    if staged:
        entry("stage", "launcher", staged["at"], 0, staged["id"])
    sealed, contradicted = set(), False
    for role in roles:
        for name in ("observed", "closed", "revoked"):
            doc = _doc(directory/f"{role}.{name}")
            if doc is None:
                continue
            if name == "observed":
                entry("observe", role, doc["at"], 0, doc["release"])
            elif name == "closed":
                # A zero-production seal counts only for this run and role.
                if (release is None and not (directory/f"{role}.observed").exists()
                        and not (directory/f"{role}.end").exists() and doc.get("run") == run and doc.get("role") == role and doc.get("released") is False
                        and doc.get("generated") == 0):
                    sealed.add(role)
                    entry("zero_production", role, doc["at"], permission=digest(encode(doc)))
                else:
                    contradicted = True
            else:
                entry("terminal" if doc["post"] else "revoke", role, doc["at"], doc["generation"])
    for name in authority.vetoes(series_root):
        raw = (Path(series_root)/"veto"/name).read_bytes()
        entry("veto", "series", decode(raw)["at"], 0, digest(raw))
    guard = _doc(directory/"guard.end")
    if guard:
        entry("reap", "guard", guard["end"], len(guard["reaped"]))
    pending.sort(key=lambda x: x[0])
    out = []

    def emit(record, at):
        out.append(c.Event(header, len(out)+1, at, "W8", record))
        return out[-1]

    entries = [emit(r, at) for at, r in pending]
    # Safety attestation from the guard's own 100 ms series, only when complete.
    samples = read_samples(directory) if guard and (directory/"guard.samples").is_file() else []
    ok = (bool(guard) and guard["clean"] is True and guard["sampler"] is True and guard["stop"] is None
          and guard["reaped"] == [] and bool(samples) and complete(guard, samples, B))
    sampled = [emit(s, integer(row["actual_us"])) for s, row in samples]
    if ok:
        # One attestation per block of samples keeps each row inside the 2,048 B
        # native slot; W5 requires every certified reference to verify.
        for i in range(0, len(sampled), ATTEST):
            block = sampled[i:i+ATTEST]
            emit(c.Entry("observe", "safety", 0, stamp("safety", run, block),
                         tuple(c.Ref(ROLE, e.seq) for e in block)), guard["end"])
    ends, valid = {}, {}
    for role in media:
        doc = _doc(directory/f"{role}.end")
        if doc is not None:
            ends[role] = doc
            if (doc.get("run") == run and doc.get("role") == role and doc.get("released") is True
                    and type(doc.get("generated")) is int and doc["generated"] >= 0):
                valid[role] = doc
    producers = spawned & set(media)
    if release is None:
        production = ("no" if producers and producers <= sealed and not contradicted and not staged
                      and not ends else "unknown")
    elif (not contradicted and _release_verified(release, attempt) and producers and producers <= valid.keys()
          and valid.keys() == ends.keys()):
        production = "yes" if any(valid[r]["generated"] for r in producers) else "no"
    else:
        production = "unknown"
    possible = release is not None or staged is not None
    # The digest also includes transport-only proxy ends. Never count proxy sends as Generation.
    for role in roles:
        for ext in ("end", "closed", "observed", "revoked"):
            path = directory/f"{role}.{ext}"
            if path.is_file():
                emit(c.Entry("observe", role+"."+ext, 0, digest(path.read_bytes()), ()),
                     guard["end"] if guard else 0)
    # These commit to the raw input sets for independent W5 verification.
    # A digest observation alone is never a certification.
    if ok and release and (directory/"w4.settled").is_file():
        at = guard["end"]
        origins = {}
        for name in ["archive.json", "w4.settled", "guard.end", "release.json", "proxy.inventory",
                     *(r+"/seal" for r in media)]:
            path = directory/name
            if path.is_file():
                origins[name] = emit(c.Entry("observe", name.replace("/", "."), 0,
                                             digest(path.read_bytes()), ()), at)
        files = [r+"/seal" for r in media]
        for name, extra in OBSERVATIONS.items():
            if name == "link" and "proxy" not in roles:
                continue
            sources = [origins.get(n) for n in (*files, *extra)]
            if all(sources):
                emit(c.Entry("observe", name, 0, stamp(name, run, sources),
                             tuple(c.Ref(ROLE, e.seq) for e in sources)), at)
    evidence = tuple(c.Ref(ROLE, e.seq) for e in entries
                     if e.record.action in ("publish", "stage", "withhold", "zero_production", "reap"))
    at = guard["end"] if guard else max((e.at_us for e in out), default=0)
    emit(c.Exposure(attempt.manifest_sha256, "W8", "unknown", "unknown", possible, production, "unknown",
                    evidence), at)
    return header, out


def seal(header, rows):
    counts = Counter(e.record.kind for e in rows)
    n = len(rows)
    s = c.Seal(header, n, n, tuple(c.KindCount(k, v, v) for k, v in sorted(counts.items())), (),
               max((e.at_us for e in rows), default=0),
               digest(header.dumps()+b"".join(e.compact() for e in rows)), "closed")
    return Journal(tuple(rows), s, digest(s.dumps()))


def write(attempt, directory, series_root, *, authorization=None, facts=None):
    """Emit the sealed derivative journal into the attempt directory, once.

    Reserve and persist the independently audited EntryFacts first. Even a
    refusal of this first reservation carries `facts.entry` in ExportGap."""
    try:
        if facts is not None:
            retention.check(directory, reserve=((FACTS, len(encode(asdict(facts)))),))
            immutable(directory/FACTS, asdict(facts))
        header, rows = events(attempt, directory, series_root, authorization=authorization)
        journal = seal(header, rows)
        persist(directory, ROLE, journal)
        return journal
    except Exception as exc:
        raise ExportGap(None if facts is None else facts.entry, f"{type(exc).__name__}: {exc}") from exc


def persist(directory, role, journal):
    require(journal.seal.verify(journal.rows), "derivative sequence")
    retention.check(directory, reserve=((role+".rows", sum(len(e.journal_row()) for e in journal.rows)),
                                        (role+".seal", len(journal.seal.dumps()))))
    with (directory/(role+".rows")).open("xb") as f:
        for event in journal.rows:
            f.write(event.journal_row())
        f.flush()
        os.fsync(f.fileno())
    with (directory/(role+".seal")).open("xb") as f:
        f.write(journal.seal.dumps())
        f.flush()
        os.fsync(f.fileno())
    sync(directory)
    retention.check(directory)


def read(attempt, directory, seal_sha256=None, *, role=ROLE):
    """Reload the derivative journal for W5/W7 with its header and seal digest.
    `seal_sha256`, when given, is the externally retained digest it must match."""
    header = c.Header.for_attempt(attempt, role)
    raw = (directory/(role+".seal")).read_bytes()
    require(seal_sha256 is None or digest(raw) == seal_sha256, "derivative seal digest")
    s = c.Seal.loads(raw)
    require(s.header == header, "derivative header")
    rows = tuple(c.Event.expand(header, line) for line in (directory/(role+".rows")).read_bytes().splitlines(keepends=True))
    require(s.verify(rows) and s.dumps() == raw, "derivative coverage")
    return Journal(rows, s, digest(raw))
