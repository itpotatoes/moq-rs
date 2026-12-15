"""Action-specific authorization, one-use consumption and recorded veto.

An authorization is an immutable canonical document written by a separately
recorded review. Its digest travels out of band (the command line or a W1
cursor Permission) and is never derived from the document location. Nothing
here creates an authorization for a caller, and an absent record refuses.
"""
from contextlib import contextmanager
from dataclasses import dataclass
import fcntl
import os
from pathlib import Path
import re
from typing import Literal

from i1.common import RUN, digest, encode, integer, now, require
from i1.launch import immutable, load as document
from i2 import schema as c

VERSION = "mv.i2.authority.1"
ACTIONS = ("readiness_row", "udp_suite", "comparison_step", "readiness_review")
LIMIT_B = 65536
HEX = re.compile("[a-f0-9]{64}")


@dataclass(frozen=True)
class Authorization(c.Model):
    action: Literal["readiness_row", "udp_suite", "comparison_step", "readiness_review"]
    series_id: c.Hash
    target: c.Tag
    attempt: c.Positive
    inputs_sha256: c.Hash
    review_sha256: c.Hash
    issuer: c.Tag
    issued_us: c.UInt
    not_after_us: c.UInt
    version: Literal["mv.i2.authority.1"] = VERSION

    def check(self):
        require(self.issued_us < self.not_after_us, "authorization window")


def folder(root):
    path = Path(root)
    require(path.is_absolute() and path.resolve() == path and path.is_dir(), "canonical root")
    return path/"authority"


@contextmanager
def _locked(root, name):
    """Blocking exclusive flock, shared with the release interlock for vetoes."""
    with (Path(root)/name).open("ab") as handle:
        fcntl.flock(handle, fcntl.LOCK_EX)
        yield


def record(root, authorization):
    """Write one reviewed authorization. Returns the digest to pass out of band."""
    require(type(authorization) is Authorization, "typed authorization")
    path = folder(root)
    path.mkdir(mode=0o700, exist_ok=True)
    raw = authorization.dumps()
    sha = digest(raw)
    with (path/(sha+".json")).open("xb") as f:
        f.write(raw)
        f.flush()
        os.fchmod(f.fileno(), 0o400)
        os.fsync(f.fileno())
    return sha


def load(root, sha):
    require(type(sha) is str and HEX.fullmatch(sha), "authorization digest")
    path = folder(root)/(sha+".json")
    require(not path.is_symlink(), "aliased authorization")
    with path.open("rb") as f:
        raw = f.read(LIMIT_B+1)
    require(len(raw) <= LIMIT_B and digest(raw) == sha, "authorization digest mismatch")
    return Authorization.loads(raw)


def vetoes(root):
    path = Path(root)/"veto"
    if not path.exists():
        return ()
    require(path.is_dir() and not path.is_symlink(), "veto folder")
    return tuple(sorted(p.name for p in path.iterdir()))


def veto(root, reason, issuer, clock=now):
    """Record a manual veto. It is sticky and never grants a retry or replacement."""
    require(type(reason) is str and reason.strip() and len(reason) <= 1024, "veto reason")
    require(type(issuer) is str and issuer.strip(), "veto issuer")
    with _locked(root, "veto.lock"):
        path = Path(root)/"veto"
        path.mkdir(mode=0o700, exist_ok=True)
        at = clock()
        doc = dict(version=VERSION, reason=reason, issuer=issuer, at=at)
        sha = digest(encode(doc))
        immutable(path/f"{at:020d}-{sha[:16]}.json", doc)
        return sha


@contextmanager
def veto_window(root):
    """Hold across a publication. A veto lands entirely before or after it."""
    with _locked(root, "veto.lock"):
        yield bool(vetoes(root))


def verify(root, sha, *, action, target, attempt, series_id, inputs_sha256, clock=now):
    """Check one specific action without consuming it. Any mismatch refuses."""
    a = load(root, sha)
    require(a.action == action and a.target == target and a.attempt == integer(attempt, 1)
            and a.series_id == series_id and a.inputs_sha256 == inputs_sha256, "authorization scope")
    t = clock()
    require(a.issued_us <= t <= a.not_after_us, "authorization expired or premature")
    require(not vetoes(root), "vetoed")
    require(not (folder(root)/"consumed"/sha).exists(), "authorization already used")
    return a


def consume(root, sha, clock=now, **scope):
    """Verify, then spend exactly once. A crash after this call still spends it.

    One timestamp, read under both the authority and the veto lock, is the
    verification time and the recorded spend time: expiry and veto are checked
    against the spend itself, and a veto lands entirely before or after it
    (PY F12). An absent record refuses before any lock file is created."""
    load(root, sha)
    with _locked(root, "authority.lock"), _locked(root, "veto.lock"):
        t = clock()
        a = verify(root, sha, clock=lambda: t, **scope)
        spent = folder(root)/"consumed"
        spent.mkdir(mode=0o700, exist_ok=True)
        immutable(spent/sha, dict(version=VERSION, authorization=sha, at=t,
                                  action=a.action, target=a.target, attempt=a.attempt))
        return a


BOOT = ("readiness_row", "comparison_step")


def names_slot(a, slot):
    """The authorization's target names this slot: a readiness row's planned
    slot (`row-N`) or a comparison slot's stable ID."""
    if a.target.startswith("row-"):
        from .readiness import ROWS
        row = int(a.target[4:]) if a.target[4:].isdigit() else 0
        return 1 <= row <= len(ROWS) and a.target == f"row-{row}" and ROWS[row-1].slot == slot
    return a.target == slot.stable_id


def bootstrap(root, number, run, slot, sha=None, clock=now):
    """Proof for one media bootstrap (PY F13): a spent action-specific
    authorization for this try and this slot, whose spend lies inside its
    window, never used by another bootstrap, under no recorded veto. Marks it
    used, once, before any attempt directory or process exists. `sha` names the
    spend; without it the unique unused matching spend in the series is taken,
    and none or several refuse."""
    integer(number, 1, 3)
    require(type(run) is str and RUN.fullmatch(run), "run identity")
    require(sha is None or (type(sha) is str and HEX.fullmatch(sha)), "authorization digest")
    with _locked(root, "authority.lock"), _locked(root, "veto.lock"):
        require(not vetoes(root), "vetoed")
        spent, used = folder(root)/"consumed", folder(root)/"bootstrap"
        names = [sha] if sha is not None else sorted(p.name for p in spent.iterdir()) if spent.is_dir() else []
        found = []
        for name in names:
            path = spent/name
            if not HEX.fullmatch(name) or path.is_symlink() or not path.is_file() or (used/name).exists():
                continue
            doc, a = document(path), load(root, name)
            if (doc["authorization"] == name and doc["action"] == a.action in BOOT
                    and doc["attempt"] == a.attempt == number and names_slot(a, slot)
                    and a.issued_us <= doc["at"] <= a.not_after_us):
                found.append(name)
        require(len(found) == 1, "no authorized reservation for this bootstrap")
        used.mkdir(mode=0o700, exist_ok=True)
        immutable(used/found[0], dict(version=VERSION, authorization=found[0], run=run, at=clock()))
        return found[0]
