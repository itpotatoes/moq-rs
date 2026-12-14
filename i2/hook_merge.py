"""Build the shared register deterministically. Never execute a fragment at merge time."""
import argparse
import json
from pathlib import Path
import re

from i1.common import decode, require
from i2.schema import CheckClass

ROOT = Path(__file__).resolve().parents[1]
VERSION = "mv.i2.hooks.1"
MARK = "<!-- I2 generated hook inventory -->"
DEPENDENCY = {"check_class", "witness", "input_or_action", "direction", "viewer",
              "interval", "dependents", "next_action"}


def locate(root, h):
    path = (root / h["path"]).resolve()
    require(path.is_relative_to(root) and path.suffix in (".py", ".rs")
            and path.relative_to(root).as_posix() == h["path"], "hook path")
    source = path.read_text()
    require(h["before"] and h["before"] != h["after"], "ineffective mutation")
    hits = list(re.finditer(re.escape(h["before"]), source))
    n = h["occurrence"]
    require(type(n) is int and type(h["matches"]) is int and
            len(hits) == h["matches"] and 0 <= n < len(hits), "stale edit "+h["id"])
    return source.count("\n", 0, hits[n].start())+1


def merge(root=ROOT, check=False):
    index, manual = root/"i1/hooks.json", root/"HOOKS.md"
    data = decode(index.read_bytes())
    prior = {h["id"]: h for h in data["kept"] if "owner" in h}
    old = [h for h in data["kept"] if "owner" not in h]
    ids, additions = set(), []
    for row in old:
        require(row["id"] not in ids, "duplicate historical ID")
        ids.add(row["id"])
        row["line"] = locate(root, row)
    for path in sorted((root/"i2/hooks").glob("*.json")):
        fragment = decode(path.read_bytes())
        owner = fragment["owner"]
        require(fragment["version"] == VERSION and re.fullmatch("W[1-8]", owner)
                and path.stem == owner.lower(), "fragment version or owner")
        for item in fragment["kept"]:
            key = item["id"]
            require(re.fullmatch(r"[A-Za-z0-9_.-]+", key) and key not in ids, "duplicate ID "+key)
            dep = item["dependency"]
            require(DEPENDENCY <= dep.keys() and all(dep[k] or dep[k] == 0 for k in DEPENDENCY)
                    and isinstance(dep["dependents"], list) and dep["dependents"]
                    and CheckClass(dep["check_class"]), "unclassified hook")
            require(item["assertion"] and item["control_keys"] and item["reason"], "missing test")
            line = locate(root, item)
            row = dict(item, owner=owner, line=line)
            if key in prior:
                require(all(row[k] == prior[key][k] for k in ("owner", "path", "assertion")),
                        "reassigned ID "+key)
            ids.add(key)
            additions.append(row)
    require(prior.keys() <= ids and additions, "missing retained ID or fragments")
    data["i2_version"] = VERSION
    data["kept"] = old + sorted(additions, key=lambda row: row["id"])
    lines = [MARK, "", "## I2 readiness hooks", "",
             f"Retained {len(old)} historical I1 sites. The {len(additions)} I2 edits below require "
             "fresh controls at integration. No historical kill establishes a current pass.", "",
             "Run `python -B -m i2.hook_merge --check` after preparing the pinned dependency. "
             "Run named Python IDs with `python -I -B i1/hooks.py NEW_DIRECTORY ID ...`. "
             "The JSON register carries the complete dependency table.", "",
             "| ID | Owner | Site | Class | Assertion |", "|---|---|---|---|---|"]
    for h in data["kept"][len(old):]:
        lines.append(f'| `{h["id"]}` | {h["owner"]} | {h["path"]}:{h["line"]} | '
                     f'{h["dependency"]["check_class"]} | `{h["assertion"]}` |')
    outputs = {index: json.dumps(data, indent=2, ensure_ascii=False)+"\n",
               manual: manual.read_text().partition(MARK)[0].rstrip()+"\n\n"+"\n".join(lines)+"\n"}
    for file, content in outputs.items():
        if file.read_text() != content:
            require(not check, "stale register "+file.name)
            file.write_text(content)
    return len(old), len(additions)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--check", action="store_true")
    print(merge(check=parser.parse_args().check))
