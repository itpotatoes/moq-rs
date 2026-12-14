"""Bridge the Rust virtual clock to independently sealed, synthetic stage files."""
from itertools import islice
import os
from pathlib import Path
import subprocess
from tempfile import TemporaryDirectory

from i1.common import decode, encode
from i2 import schema as c
from i2.link.protocol import STAGES
from i2.link.verify import SHARD
from i2.link.suite import Grant

STEP = c.Profile.STEP
PIN = "f"*64
RUN = "12345678abcdef00"
T = 21_000_000


def attempt(profile=STEP, number=1, media=False):
    slot = c.Slot(c.Fixture.UDP, None, profile, None, None)
    if media:
        slot = (c.Slot(c.Fixture.PRESSURE, None, profile, None, None) if profile == c.Profile.PRESSURE
                else c.Slot(c.Fixture.CONCURRENT, c.Arm.FULL, profile, c.Speed.V1, None))
    run = "000000001234abcd" if media else RUN if number == 1 else "0123456789abcdef"
    return c.Attempt(slot, number, run, "d"*64)


def grant(path, profile=STEP, number=1, previous=None, start=20_000_000):
    return Grant(path, attempt(profile, number), PIN, str(number)*64, previous, start)


def guard(g):
    return dict(start=g.start, deadline=g.deadline, action=g.permission, exit=0,
                reaped=True, ports_free=True, no_veto=True, safe=True)


def generate(dest):
    env = dict(os.environ, W6_SYNTHETIC_DIR=str(dest), CARGO_BUILD_JOBS="6")
    subprocess.run(["cargo", "test", "--offline", "--locked", "--features", "i1",
                    "-p", "skew-moq-spike", "--bin", "i2_proxy"], env=env, check=True)


def capture(src, dst, a, stage):
    profile = "Pressure" if a.slot.profile == c.Profile.PRESSURE else a.slot.profile.value
    raw = src/(profile+"-"+stage.title())
    plan = decode((raw/"settings").read_bytes())
    (dst/"settings").write_bytes(encode(plan))
    counts = {}
    for name in ("proxy", "tx", "rx"):
        n = 0
        if name == "rx" and stage == "media":
            counts[name] = 0
            continue
        with (raw/name).open("rb") as f:
            while rows := list(islice(f, SHARD)):
                (dst/f"{name}.{n//SHARD:04d}").write_bytes(b"".join(rows))
                if name == "proxy":
                    last = decode(rows[-1])[1]
                n += len(rows)
        counts[name] = n
    through = last["done"][1]
    start = plan["t0"]-1000
    sockets = []
    for port in plan["ports"] if stage != "media" else plan["ports"][2:]:
        inode = start+port
        arm = dict(port=port, requested=4194304, readback=8388608,
                   overflow=1, inode=inode, drops=0, at=start-2)
        sockets.append([arm, [inode, 0, through+1]])
    data = dict(header=c.Header.for_attempt(a, "proxy."+stage).as_dict(), pin=PIN,
                start=start, through=through, stop=through+10, process=f"{start:016x}",
                rows=counts, lost=0, truncated=0, exit=0, eagain=True, sockets=sockets)
    (dst/"capture").write_bytes(encode(data))


def mock_platform():
    return [4194304, 8388608]


def fresh():
    tmp = TemporaryDirectory()
    return tmp, Path(tmp.name)
