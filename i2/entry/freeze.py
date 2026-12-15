"""Freeze-inventory generator. A tool only: this module produces no final pin.

The inventory binds sources, feature preparations, executables, harness,
registry, fixture digests, commands, design pins, the interpreter and review
evidence. It refuses an incomplete candidate (LD F13): every top-level file,
both participant executables, at least one feature preparation, the reviewed
SUB start lock, the toolchain and a clean Git checkout whose tracked files are
exactly the scanned sources. Its own output and digest record are excluded, so
the digest is never self-referential. Verification regenerates in memory and
never writes or removes a file (LD F5). The digest travels out of band to the
independent review.
"""
from hashlib import file_digest, sha256
import os
from pathlib import Path
import re
import subprocess
import sys

from i1.common import digest, encode, require

VERSION = "mv.i2.freeze.2"
SOURCES = ("i1", "i2", "moq-transport", "moq-native-ietf", "moq-relay-ietf", "skew-moq-spike")
TOP = ("Cargo.toml", "Cargo.lock", "HOOKS.md", "i1_check.py", "i1_lite.py", "a6_prepare.py", "i2_run.py")
SUFFIXES = {".rs", ".py", ".toml", ".json", ".md", ".csv", ".lock", ".sh"}
SKIP = {"target", ".git", "__pycache__"}
EXECUTABLES = ("i1_role", "i2_proxy")     # the participant binaries the launcher runs
REVIEWS = ("sub_lock",)                   # the reviewed SUB start-branch lock (SUB_START_LOCK)
TOOLCHAIN = ("cargo", "rustc")
GIT = re.compile("[0-9a-f]{40}")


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


def git(root, *args):
    return subprocess.run(["git", "-C", str(root), *args], check=True, capture_output=True,
                          timeout=120).stdout


def tracked(root, folders, top):
    """Tracked files under the scanned folders and top names of a clean checkout."""
    names = {x.decode() for x in git(root, "ls-files", "-z", "--", *folders, *top).split(b"\0") if x}
    dirty = git(root, "status", "--porcelain", "--untracked-files=all", "--", *folders, *top)
    require(not dirty, "uncommitted or untracked source")
    return names


def sources(root, folders, top):
    files = {}
    for name in folders:
        base = root/name
        require(base.is_dir() and not base.is_symlink(), "source folder "+name)
        for p in sorted(base.rglob("*")):
            rel = p.relative_to(root)
            if SKIP.intersection(rel.parts):
                continue
            # A linked directory is not followed by the scan: refuse it here.
            require(not p.is_symlink(), "linked source "+rel.as_posix())
            if p.is_file() and p.suffix in SUFFIXES:
                files[rel.as_posix()] = _file(p)
    for name in top:
        p = root/name
        require(p.is_file() and not p.is_symlink(), "top-level file "+name)
        files[name] = _file(p)
    return files


def inventory(root, out, *, commands, features, executables, preparations, reviews, toolchain,
              git_head, folders=SOURCES, top=TOP):
    """The canonical inventory bytes of a complete candidate, or refuse."""
    from i2 import pins
    root, out = Path(root), Path(out)
    require(root.is_absolute() and root.resolve() == root and out.is_absolute(), "absolute paths")
    require(commands and all(type(x) is str and x for x in commands), "commands")
    # Features are a set: one canonical order, no repeats.
    require(features and all(type(x) is str and x for x in features) and len(set(features)) == len(features),
            "features")
    record = out.with_name(out.name+".sha256")
    # Outside every scanned folder and frozen tree, so a regeneration sees the same inputs.
    frozen = [root/f for f in folders] + [Path(p) for p in preparations.values()]
    require(not any(f in out.parents or f == out for f in frozen) and out.name not in top
            and record.name not in top, "inventory inside a scanned folder")
    require(set(EXECUTABLES) <= set(executables), "participant executables")
    require(preparations and all(Path(p).is_dir() for p in preparations.values()), "feature preparations")
    require(set(REVIEWS) <= set(reviews), "reviewed SUB start lock")
    require(set(TOOLCHAIN) <= set(toolchain) and all(type(v) is str and v for v in toolchain.values()),
            "toolchain")
    files = sources(root, folders, top)
    names = tracked(root, folders, top)
    require(set(files) == {n for n in names if Path(n).suffix in SUFFIXES or n in top}, "untracked source")
    head = git(root, "rev-parse", "HEAD").decode().strip()
    tree_id = git(root, "rev-parse", "HEAD^{tree}").decode().strip()
    require(type(git_head) is str and GIT.fullmatch(git_head) and git_head == head, "git head")
    binaries = {}
    for name, p in sorted(executables.items()):
        p = Path(p)
        require(p.is_absolute() and p.resolve() == p and os.access(p, os.X_OK), "executable "+name)
        binaries[name] = dict(path=str(p), sha256=_file(p))
    interpreter = Path(sys.executable).resolve()
    doc = dict(version=VERSION, root=str(root), files=files, executables=binaries,
               preparations={k: dict(path=str(v), tree=tree(v)) for k, v in sorted(preparations.items())},
               reviews={k: dict(path=str(v), sha256=_file(Path(v))) for k, v in sorted(reviews.items())},
               commands=list(commands), features=sorted(features), toolchain=dict(sorted(toolchain.items())),
               git=dict(commit=head, tree=tree_id), design=pins.inputs(),
               interpreter=dict(path=str(interpreter), sha256=_file(interpreter), version=sys.version))
    return encode(doc)


def generate(root, out, **kwargs):
    """Write the inventory once (exclusive create). Return its digest, kept outside it."""
    out = Path(out)
    raw = inventory(root, out, **kwargs)
    with out.open("xb") as f:
        f.write(raw)
        f.flush()
        os.fsync(f.fileno())
    sha = digest(raw)
    with out.with_name(out.name+".sha256").open("x") as f:
        f.write(sha+"\n")
    return sha


def verify(out, expected, **kwargs):
    """Regenerate in memory and compare byte for byte with the reviewed
    inventory. Writes and removes nothing."""
    out = Path(out)
    raw = out.read_bytes()
    require(digest(raw) == expected, "inventory digest")
    current = inventory(kwargs.pop("root"), out, **kwargs)
    require(current == raw, "freeze drift")
    return expected


def revalidate(path, expected):
    """Rebuild a reviewed candidate or freeze from its pinned recipe."""
    from i1.common import decode
    from i1.pins import PLAN
    path = Path(path)
    require(path.resolve() == path and path.is_file(), "execution inventory absent")
    raw = path.read_bytes()
    require(digest(raw) == expected, "execution inventory digest")
    doc = decode(raw)
    require(type(doc) is dict and doc.get("version") == VERSION and encode(doc) == raw, "inventory schema")
    try:
        paths = {k: {name: Path(v["path"]) for name, v in doc[k].items()}
                 for k in ("executables", "reviews", "preparations")}
        require(all(p.is_absolute() and p.resolve() == p for group in paths.values() for p in group.values()),
                "execution path")
        require(_file(PLAN/"I2/readiness/SUB_START_LOCK.md") == doc["reviews"]["sub_lock"]["sha256"],
                "SUB lock drift")
        verify(path, expected, root=doc["root"], commands=doc["commands"], features=doc["features"],
               toolchain=doc["toolchain"], git_head=doc["git"]["commit"], **paths)
    except (AttributeError, KeyError, TypeError, subprocess.SubprocessError) as exc:
        raise ValueError("execution inventory") from exc
    return doc


def candidate(root, expected):
    return revalidate(Path(root)/"candidate"/"inventory.json", expected)


def same_execution(root, initial, adopted):
    first = candidate(root, initial)
    final = revalidate(Path(root)/"freeze"/"inventory.json", adopted)
    require(all(final.get(k) == v for k, v in first.items() if k != "reviews") and
            all(final["reviews"].get(k) == v for k, v in first["reviews"].items()), "execution changed")
