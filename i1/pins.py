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
ORIGINAL_PLAN = "426aa2acb38f0f9bbfc0a376efd8caca633bec59a6e1de66ff8e0c059edd182b"
EXPECTED = {
    PLAN/"PLAN_v3.md": "1c7d1ef06e0d7e8d55aabb37c376b69b98705b4983d9adb9c75669e7e620d943",
    PLAN/"PLAN_AMENDMENTS.md": "f8c808a8feefdab8ba0bc51e6ae40d40dae35aa8fac93c18b0ebbc66e2ab499a",
    PLAN/"I1/I1_SCOPE_v3.md": "cc82c8ddefc439993c6a20b7d5d5966888a3215e0c7064ad8d08f178194e2f0e",
    PLAN/"I1/I1_SCOPE_v3_2.md": "a00ec654cf7331abe95d580d0d681aeb27eb4bb565229c268a20dcb6ab20892c",
    PLAN/"I1/I1_SCOPE_v3_1.md": "d2f824952bb1bf51205af46e5a01c89c2399ef8bab86efb46664d63d8d77b6d5",
    PLAN/"I1/SCOPE_R1/REPORT.md": "a36b3917acaddecbaa2ee17e2c7dd75f95750d5f893abe4dd5ad1395edf5833f",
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
    "stats.rs": "76c1ae5c037829cd52fdeed22d737587acd913ffa89f9671004ae4c930fc9474",
    "send_buffer.rs": "10596a97ddbee8df77c81d1405a8b379853765de1bbe10c3a191d0e3488748fe",
    "streams/state.rs": "d306ac5182d0045af5a957fa853d44eb6a79ba1181513298deb9640962224fb9",
    "streams/mod.rs": "9e3dcbbc77b354434e3aa2bd7446f48f4b99349803235317ff6171dfb4f09525",
    "mod.rs": "ee3c4d0587b3848bdf043e8c98c9f2fc349c495956a6c4467ee5604e6dd41e11",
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
        if path == PLAN/"PLAN_v3.md":
            # §1.1 still binds the entire pre-A1 plan. A1 adds only a pointer
            # to the separately pinned I2 amendment after that exact prefix.
            require(digest(data.partition(b"\n## 7. Amendments\n")[0]) == ORIGINAL_PLAN, "pre-A1 plan")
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
