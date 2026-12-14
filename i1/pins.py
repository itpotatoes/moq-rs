"""Require the verified A6 base and exact reversible I1 observation delta."""
import subprocess
import sys
from pathlib import Path

from i1.common import digest, require

BASE = "036eb52024ac3fefbd60e15aa667c97dd3ee8893"
REPO = Path(__file__).resolve().parents[1]
SKEW = Path("/home/yjlee/바탕화면/Skew")
PLAN = SKEW / "analysis_workspace/20261212_mv_bed/realstack_plan"
DATA = SKEW / "analysis_workspace/20261130_draco_tile_cost/impl"
FIX = PLAN / "I1/fixtures_v2_1"
QUINN = REPO / "target/quinn-proto-0.11.13/src/connection"
EXPECTED = {
    PLAN/"PLAN_v3.md": "426aa2acb38f0f9bbfc0a376efd8caca633bec59a6e1de66ff8e0c059edd182b",
    PLAN/"I1/I1_SPEC_v2_1.md": "00bffdb5e33b49cde7e299ff9fff03842eb0af285fe2cfdfc1c761d71be8c78a",
    REPO/"Cargo.toml": "9d2d31f4b5f6848905658f14899768903771774b3f5cef514eb40e50b08a0e30",
    REPO/"Cargo.lock": "4025884a8e7184f0397d8fada40a6f01cdaca226b3f755804f6bbbd3b0f48e58",
    REPO/"a6_prepare.py": "725551490c2190769841355c8d71497401bb6b346d0675a5f78e8c3b04d43a47",
    QUINN/"streams/state.rs": "dc4394243268a4898efcf4dc319a308479da14644a41d736a69a64e76aa5314e",
    QUINN/"streams/mod.rs": "67019278a4a32ed4d1d197cb0986b14c4e86a8cb3209e7410ac0452dc17c6ef2",
    QUINN/"stats.rs": "a4449ef63e5fc5f60c6c20c9cacaa3e040417902a6dc93864bfb7e96aeab3b23",
    QUINN/"mod.rs": "b9310c57b0080135cbc4c862d1fab1a748b2c4ba4563265e28dde1305975e780",
    DATA/"objects.csv": "9457dc406af5092a8113a45c346206136711a3c45c101619b2cde6725b7c4a7b",
    DATA/"key_numbers.json": "ddcad044f3b053eb1076a9df58002307276aa8d9cb8978821d7a9941bd83cfdd",
}
ARCHIVES = {
    "quinn-0.11.9.crate": "b9e20a958963c291dc322d98411f541009df2ced7b5a4f2bd52337638cfccf20",
    "quinn-proto-0.11.13.crate": "f1906b49b0c3bc04b5fe5d86a77925ae6524a19b816ae38ce1e426255f1d8a31",
}
FIXTURES = "e5c2ed0fb3b19667dd7436b9f7bb69d90f038e2fdd5d986c092c1d24a2c18cf3"


OBSERVED = {
    "stats.rs": "7ffa8ee5b5801ff6807b6a60f6c59b17bce8f4e499893969923d04e518d39aac",
    "send_buffer.rs": "10596a97ddbee8df77c81d1405a8b379853765de1bbe10c3a191d0e3488748fe",
    "streams/state.rs": "e3f04abc5c9e293473b03252b4b11e792f7c9b0064efa3e32da1d450ea128d15",
    "streams/mod.rs": "1947af3edae8d314103cff310c3c272e250f5c7d11a5fefc39ae9e53d651f2f2",
    "mod.rs": "df3e0ff03cc31378a80bf2339d2c4ebad4f48d6f1a0ef050e3867ce35c8c8327",
}


def checked(path):
    data = path.read_bytes()
    if path.is_relative_to(QUINN):
        from i1.quinn_delta import BUFFER, render
        name = str(path.relative_to(QUINN))
        require(digest(data) == OBSERVED[name], "observation delta "+name)
        require(digest(render(name, data, True)) == EXPECTED.get(path, BUFFER), "A6 base "+name)
    else:
        require(digest(data) == EXPECTED[path], f"wrong hash {path}")
    return data


def verify():
    require(sys.version_info[:2] == (3, 14) and sys.implementation.name == "cpython"
            and sys.flags.isolated and sys.dont_write_bytecode, "require CPython 3.14 -I -B")
    subprocess.run(["git", "merge-base", "--is-ancestor", BASE, "HEAD"], cwd=REPO, check=True)
    pins = {str(p): digest(checked(p)) for p in (*EXPECTED, QUINN/"send_buffer.rs")}
    for name, expected in ARCHIVES.items():
        file, = (Path.home()/".cargo/registry/cache").glob("*/"+name)
        require(digest(file.read_bytes()) == expected, name)
        pins[name] = expected
    fixtures = {p.name: digest(p.read_bytes()) for p in sorted(FIX.iterdir())}
    require(digest(b"".join(map(bytes.fromhex, fixtures.values()))) == FIXTURES, "fixtures")
    # Other, independently versioned checkers may be added after a plan is sealed.
    scripts = {name+".py": digest((REPO/"i1"/(name+".py")).read_bytes())
               for name in ("common", "oracle", "pins", "plan", "schema", "test_plan", "quinn_delta")}
    return dict(base=BASE, python=sys.version, executable=digest(Path(sys.executable).read_bytes()),
                inputs=pins, fixtures=fixtures, harness=scripts)
