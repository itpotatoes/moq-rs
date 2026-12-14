"""Independent specification of the wire settings and offers in I2 §4 and I1 §7.2."""
from hashlib import sha256
from pathlib import Path
import socket
import sys

from i1.common import digest, encode, integer, require
from i2.schema import Profile, SERVICES, HIGH_BPS, LOW_BPS

STAGES = ("light", "saturated", "preload", "peak")
SIDES = ("down", "up")
PROBE_PORTS = (47810, 47811, 47812)
MEDIA_PORTS = (47800, 47802, 47805)
UNIT, DELAY, BUCKET = 8_000_000, 10_000, 4096
WALL = 45_000_000
REQUEST, READBACK = 4_194_304, 8_388_608
DRAIN = 160_000
WINDOWS = (200_000, 2_500_000, 4_900_000)
DESIGN = "33954a95d2500e51e0ef4b0e95891a9daa7471319d22b7437cbe97f374060560"


def settings(profile, stage, t0):
    require(type(profile) is Profile and stage in (*STAGES, "media"), "profile/stage")
    integer(t0, 1, 2**64-1-WALL)
    service = next(x for x in SERVICES if x.profile == profile)
    high, low = ((66_000_000, 13_600_000) if profile == Profile.PRESSURE else
                 (HIGH_BPS, HIGH_BPS if profile == Profile.AMPLE else LOW_BPS))
    rate = high
    edges = []
    if stage == "media":
        rate = service.initial_bps
        edges = [[t0+e.offset_us, e.rate_bps] for e in service.edges]
    elif stage in ("light", "preload"):
        rate = low
        if stage == "preload" and low != high:
            edges = [[t0+500_000, high]]
    elif stage == "saturated" and low != high:
        edges = [[t0+2_300_000, low], [t0+4_700_000, high]]
    return dict(profile=profile, stage=stage, t0=t0, rate=rate, edges=edges,
                limit=service.queue_B, ports=list(MEDIA_PORTS if stage == "media" else PROBE_PORTS))


def offers(profile, stage):
    if stage == "light":
        for i in range(60):
            yield i*25_000, i % 2, 96
    elif stage == "saturated":
        for i in range(70_000):
            yield i*100, 0, 1200
    elif stage == "preload":
        yield 0, 0, BUCKET
        yield 60_000, 0, BUCKET
        for _ in range(192 if profile == Profile.PRESSURE else 384):
            yield 480_000, 0, 1000
    else:
        require(stage == "peak", "UDP stage")
        for k in range(30):
            for _ in range(204):
                yield k*1_000_000//30, 0, 1200


def preflight():
    """Unbound local socket only. A mismatch never consumes a suite try."""
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, REQUEST)
        return [REQUEST, sock.getsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF)]


def file_sha(path):
    with path.open("rb") as f:
        h = sha256()
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
        return h.hexdigest()


def protocol(profile, binary: Path, instrumentation: Path, wrapper: Path):
    """Recompute from reviewed paths. W8 compares this with the external inventory."""
    root = Path(__file__).resolve().parents[2]
    src = root/"skew-moq-spike/src/bin/i2_proxy"
    modules = [*Path(__file__).parent.glob("*.py"), *src.glob("*.rs"),
               root/"i2/schema.py", *sorted((root/"i2/contracts").glob("*.py")),
               root/"i2/__init__.py", root/"Cargo.lock",
               *(root/"i1"/name for name in ("common.py", "launch.py", "schema.py",
                                            "pins.py", "records.py", "guard.py"))]
    pins = {str(p.resolve().relative_to(root)): file_sha(p) for p in modules}
    return dict(version="mv.i2.link.2", design=DESIGN, clock="CLOCK_MONOTONIC",
                binary=file_sha(binary), wrapper=file_sha(wrapper), instrumentation=file_sha(instrumentation),
                python=file_sha(Path(sys.executable)), sources=pins, profile=profile, stages=list(STAGES),
                settings=[settings(profile, s, 1) for s in (*STAGES, "media")],
                stimuli=[digest(encode(list(offers(profile, s)))) for s in STAGES],
                bucket=BUCKET, delay=DELAY, unit=UNIT, drain=DRAIN, wall=WALL,
                buffer=[REQUEST, READBACK], service=next(s.as_dict() for s in SERVICES if s.profile == profile))
