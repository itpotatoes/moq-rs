"""Separate fixed design pins from the externally reviewed final build pin."""
from pathlib import Path
import os
import subprocess
import sys

from i1.common import digest, encode, require
from i1.pins import DATA, PLAN, REPO
from i2 import schema as c

FIXED = {
    PLAN/"I2/I2_SPEC_v3.md": "33954a95d2500e51e0ef4b0e95891a9daa7471319d22b7437cbe97f374060560",
    PLAN/"I2/readiness/DECISIONS.md": "d60e5cfae86554c1e797d5e9996ec98ffb970d916f4fbee9f59cfec4420c3a39",
    PLAN/"I2/readiness/GAP.md": "e5b3b4f9fe82ecb2c9bcb921f678c083feaa5f7bf8ebe7c5be5bdf8abd28b9cb",
    PLAN/"I2/readiness/I2_S3_CONTROL_LIMIT_20261219.md": "11c52dde047cb2d89d3976b4c5f02ce471e2a355aa4c7ff332fc13a93dd79790",
    DATA/"objects.csv": "9457dc406af5092a8113a45c346206136711a3c45c101619b2cde6725b7c4a7b",
    DATA/"key_numbers.json": "ddcad044f3b053eb1076a9df58002307276aa8d9cb8978821d7a9941bd83cfdd",
    REPO/"i2/contracts/schema.json": "97e6a141929732d8993d4ecf45f5686d7411b8dd0428c75dbcf91920ec5df5e3",
    REPO/"i2/contracts/definitions.json": "f4a95c7fb686c120e6da9d1be99a2417d6f5cac625be903c361e643e2171527e",
    REPO/"i2/contracts/CONTRACT.md": "a1b48ffe06f5760c8b5245fc8e2e093438d07dbd1f6ff6e951c3985c95fd2bc4",
}


def inputs():
    require(sys.implementation.name == "cpython" and sys.version_info[:2] == (3, 14),
            "CPython 3.14")
    hashes = {p.name: digest(p.read_bytes()) for p in FIXED}
    require(hashes == {p.name: h for p, h in FIXED.items()}, "design or metadata pin")
    require(digest(c.Definitions().dumps()) == hashes["definitions.json"], "definition drift")
    return hashes


def inventory(binaries, commands, features):
    """Offline candidate only. W8 must supply actual executables, preparations and commands."""
    from i1.launch import inventory as inherited
    require(all(p.is_relative_to(REPO/"target") and p.resolve() == p and os.access(p, os.X_OK)
                for p in binaries.values()), "binary path")
    result = inherited(binaries, commands, features)
    result["design"] = inputs()
    result["interpreter"] = str(Path(sys.executable).resolve())
    result["commit"] = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=REPO, text=True).strip()
    result["tree"] = subprocess.check_output(["git", "rev-parse", "HEAD^{tree}"],
                                              cwd=REPO, text=True).strip()
    paths = [REPO/"moq-transport/src/i1/queue.json", REPO/"a6_prepare.py", REPO/"i1_lite.py", *REPO.glob("i2*.py")]
    for name in ("i2", "skew-moq-spike"):
        paths.extend(p for p in (REPO/name).rglob("*")
                     if p.suffix in {".rs", ".toml", ".py", ".json", ".md"})
    for p in sorted(paths):
        require(p.resolve() == p, "source path")
        result["files"][str(p.relative_to(REPO))] = digest(p.read_bytes())
    return result


def verify(binaries, commands, features, reviewed_sha256):
    current = inventory(binaries, commands, features)
    require(digest(encode(current)) == reviewed_sha256, "reviewed inventory drift")
    return current


def exposure(actor, evidence):
    """This builder's design access only. Preserve unknown global disclosure chronology."""
    return c.Exposure(inputs()["I2_SPEC_v3.md"], actor, "no", "unknown", False,
                      "no", "no", evidence)
