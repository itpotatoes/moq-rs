"""Normalized W8 records: schema.Entry and schema.Exposure events under a W8
derivative header (role ``ROLE``), sealed for the W5 and W7 inventories.

Every row is read from primary evidence only: the launcher journal, the
participant control documents, the publication files, the guard end record and
samples, the series veto folder and the consumed authorization. The launcher's
attempt.json summary is never read. An unproved Exposure field stays "unknown".
The only attestation emitted is "safety", and only when the guard's own series
proves it; every other W5 certification name stays pending.
"""
from collections import Counter
from pathlib import Path

from i1.common import decode, digest, encode, integer, require
from i1.launch import load
from i1.records import replay as launcher_rows
from i2 import schema as c
from i2.replay.evidence import Journal
from . import authority

ROLE = "w8.entry"
ROWS, SEAL = "w8.entry.rows", "w8.entry.seal"
ATTEST = 32                # sample references per attestation row (row <= 2,048 B)


def _doc(path):
    return load(path) if path.is_file() else None


def stamp(name, run, events):
    """W5's attestation digest (i2.replay `attested`)."""
    return digest(encode([name, run, [digest(e.compact()) for e in events]]))


def events(attempt, directory, series_root, *, authorization=None):
    """(header, events) for one attempt directory. Raises on unreadable primary evidence."""
    header = c.Header.for_attempt(attempt, ROLE)
    run = attempt.run
    rows = []
    launcher_rows(directory/"launcher", run, "launcher", rows.append)
    pending = []           # (at_us, record)

    def entry(action, participant, at, generation=0, permission=None):
        pending.append((integer(at), c.Entry(action, participant, integer(generation), permission, ())))

    if authorization is not None:
        spent = load(authority.folder(series_root)/"consumed"/authorization)
        require(spent["authorization"] == authorization, "consumed authorization")
        entry("authorize", "launcher", spent["at"], spent["attempt"], authorization)
    release = _doc(directory/"release.json")
    for _, at, kind, _, data in rows:
        if kind == "begin":
            entry("launch_intent", "launcher", at, data["number"], data["manifest"])
        elif kind == "spawn":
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
    for path in sorted(directory.glob("*.ready")):
        role = path.name[:-len(".ready")]
        for name in ("observed", "closed", "revoked"):
            doc = _doc(directory/f"{role}.{name}")
            if doc is None:
                continue
            if name == "observed":
                entry("observe", role, doc["at"], 0, doc["release"])
            elif name == "closed":
                entry("zero_production", role, doc["at"])
            else:
                entry("terminal" if doc["post"] else "revoke", role, doc["at"], doc["generation"])
    for path in sorted(directory.glob("*.closed")):
        role = path.name[:-len(".closed")]
        if not (directory/f"{role}.ready").exists():
            entry("zero_production", role, load(path)["at"])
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
    samples = []
    if guard and (directory/"guard.samples").is_file():
        for line in (directory/"guard.samples").read_bytes().splitlines(keepends=True):
            sample, row = decode(line)
            s = c.Sample.loads(encode(sample))
            require(s.inventory_sha256 == digest(encode(row)), "safety sample inventory")
            samples.append((s, integer(row["actual_us"])))
    ok = (bool(guard) and guard["clean"] is True and guard["sampler"] is True and guard["stop"] is None
          and samples and all(s.valid for s, _ in samples)
          and samples[0][0].scheduled_us == guard["B"] and guard["reaped"] == [])
    sampled = [emit(s, at) for s, at in samples]
    if ok:
        # One attestation per block of samples keeps each row inside the 2,048 B
        # native slot; W5 requires every certified reference to verify.
        for i in range(0, len(sampled), ATTEST):
            block = sampled[i:i+ATTEST]
            emit(c.Entry("observe", "safety", 0, stamp("safety", run, block),
                         tuple(c.Ref(ROLE, e.seq) for e in block)), guard["end"])
    ends = {p.name[:-len(".end")]: load(p) for p in sorted(directory.glob("*.end"))}
    closed = {p.name[:-len(".closed")] for p in directory.glob("*.closed")}
    spawned = {e.record.participant for e in entries if e.record.action == "spawn"}
    if release is None:
        production = "no" if spawned and spawned <= closed and not staged else "unknown"
    elif ends.keys() >= spawned and spawned:
        production = "yes" if any(d.get("generated") for d in ends.values()) else "no"
    else:
        production = "unknown"
    possible = release is not None or staged is not None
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


def write(attempt, directory, series_root, *, authorization=None):
    """Emit the sealed derivative journal into the attempt directory, once."""
    header, rows = events(attempt, directory, series_root, authorization=authorization)
    journal = seal(header, rows)
    with (directory/ROWS).open("xb") as f:
        f.write(b"".join(e.journal_row() for e in rows))
    with (directory/SEAL).open("xb") as f:
        f.write(journal.seal.dumps())
    return journal


def read(attempt, directory):
    """Reload the derivative journal for W5/W7 with its header and seal digest."""
    header = c.Header.for_attempt(attempt, ROLE)
    raw = (directory/SEAL).read_bytes()
    s = c.Seal.loads(raw)
    require(s.header == header, "derivative header")
    rows = tuple(c.Event.expand(header, line) for line in (directory/ROWS).read_bytes().splitlines(keepends=True))
    return Journal(rows, s, digest(raw))
