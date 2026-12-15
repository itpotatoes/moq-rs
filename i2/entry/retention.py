"""Q13 retained allocation readback at transition boundaries."""
from collections import Counter
from pathlib import Path

from i1.common import require
from i2.capture.storage import LIMITS, Caps, ATTEMPT


def charge(path):
    st = path.lstat()
    return max(st.st_size, st.st_blocks*512)


def category(path):
    first = path.parts[0]
    if first in ("shared", "relay", "v0", "v1", "v2"):
        return "seal" if path.name == "seal" else "journal"
    if first in ("archive", "archive.json"):
        return "private_archive"
    if first.startswith("w8."):
        return "export"
    for label in ("launcher", "guard", "proxy"):
        if first == label or first.startswith(label+"."):
            return label
    return "other"


def check(directory, *, caps=Caps(), reserve=(), suite=False):
    """Reserve whole allocation blocks before each derivative write. Recheck after sync."""
    root = Path(directory)
    categories = Counter()
    for p in root.rglob("*"):
        require(not p.is_symlink(), "linked attempt inventory")
        if p.is_file():
            categories[category(p.relative_to(root))] += charge(p)
    for name, n in reserve:
        categories[category(Path(name))] += max(1, (n+4095)//4096)*4096
    possible = (root/"release.json").exists() or (root/"release.staged").exists()
    cap = caps.suite if suite else caps.media if possible else caps.setup
    require(sum(categories.values()) <= min(ATTEMPT, cap), "retained attempt cap")
    if not suite:
        require(all(amount <= LIMITS[label] for label, amount in categories.items()), "retained category cap")
    return sum(categories.values())
