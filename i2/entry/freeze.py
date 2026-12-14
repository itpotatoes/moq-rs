"""Freeze-inventory generator. A tool only: this module produces no final pin.

The inventory binds sources, feature preparations, executables, harness,
registry, fixture digests, commands and review evidence. Its own output and
digest record are excluded, so the digest is never self-referential. The
digest travels out of band to the independent review.
"""
from hashlib import file_digest, sha256
import os
from pathlib import Path
import sys

from i1.common import digest, encode, require

VERSION = "mv.i2.freeze.1"
SOURCES = ("i1", "i2", "moq-transport", "moq-native-ietf", "moq-relay-ietf", "skew-moq-spike")
TOP = ("Cargo.toml", "Cargo.lock", "HOOKS.md", "i1_check.py", "i1_lite.py", "a6_prepare.py", "i2_run.py")
SUFFIXES = {".rs", ".py", ".toml", ".json", ".md", ".csv", ".lock", ".sh"}
SKIP = {"target", ".git", "__pycache__"}


def _file(path):
    require(not path.is_symlink() and path.is_file(), "regular file "+path.name)
    with path.open("rb") as f:
        return file_digest(f, "sha256").hexdigest()


def tree(base):
    """Digest of every regular file below base by relative path. Rejects links."""
    base = Path(base)
    require(base.is_dir() and not base.is_symlink(), "tree root")
    h = sha256()
    for p in sorted(base.rglob("*")):
        rel = p.relative_to(base).as_posix()
        require(not p.is_symlink(), "linked entry "+rel)
        if p.is_file():
            h.update(encode([rel, _file(p)]))
    return h.hexdigest()


def sources(root, folders, top, exclude):
    files = {}
    for name in folders:
        base = root/name
        require(base.is_dir() and not base.is_symlink(), "source folder "+name)
        for p in sorted(base.rglob("*")):
            rel = p.relative_to(root)
            if SKIP.intersection(rel.parts) or p in exclude:
                continue
            require(not p.is_symlink(), "linked source "+rel.as_posix())
            if p.is_file() and p.suffix in SUFFIXES:
                files[rel.as_posix()] = _file(p)
    for name in top:
        p = root/name
        if p.exists() and p not in exclude:
            files[name] = _file(p)
    return files


def generate(root, out, *, commands, features, executables, preparations, reviews, toolchain,
             git, folders=SOURCES, top=TOP):
    """Write the inventory once (exclusive create). Return its digest, kept outside it."""
    root, out = Path(root), Path(out)
    require(root.is_absolute() and root.resolve() == root and out.is_absolute(), "absolute paths")
    require(commands and all(type(x) is str and x for x in commands), "commands")
    require(features and all(type(x) is str for x in features), "features")
    record = out.with_name(out.name+".sha256")
    # Outside every scanned folder, so a later regeneration sees the same tree.
    require(not any(root/f in out.parents or root/f == out for f in folders) and out.name not in top,
            "inventory inside a scanned folder")
    exclude = {out, record}
    binaries = {}
    for name, p in sorted(executables.items()):
        p = Path(p)
        require(p.is_absolute() and p.resolve() == p and os.access(p, os.X_OK), "executable "+name)
        binaries[name] = dict(path=str(p), sha256=_file(p))
    doc = dict(version=VERSION, root=str(root), files=sources(root, folders, top, exclude),
               executables=binaries,
               preparations={k: dict(path=str(v), tree=tree(v)) for k, v in sorted(preparations.items())},
               reviews={k: dict(path=str(v), sha256=_file(Path(v))) for k, v in sorted(reviews.items())},
               commands=list(commands), features=list(features), toolchain=dict(toolchain), git=dict(git),
               interpreter=dict(path=str(Path(sys.executable).resolve()), version=sys.version))
    raw = encode(doc)
    with out.open("xb") as f:
        f.write(raw)
        f.flush()
        os.fsync(f.fileno())
    sha = digest(raw)
    with record.open("x") as f:
        f.write(sha+"\n")
    return sha


def verify(out, expected, **kwargs):
    """Regenerate into memory and compare byte for byte with the reviewed inventory."""
    out = Path(out)
    raw = out.read_bytes()
    require(digest(raw) == expected, "inventory digest")
    probe = out.with_name(out.name+".verify")
    try:
        sha = generate(kwargs.pop("root"), probe, **kwargs)
        current = probe.read_bytes()
    finally:
        for p in (probe, probe.with_name(probe.name+".sha256")):
            if p.exists():
                p.unlink()
    require(current == raw and sha == expected, "freeze drift")
    return expected
