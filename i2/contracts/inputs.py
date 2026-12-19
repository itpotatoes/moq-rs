"""I2 v3 §§1–2.5, 4.1, 5 and 7.1. No sizing, slot enumeration or execution."""
from dataclasses import dataclass
from enum import StrEnum
from typing import Annotated, Literal

from i1.common import g, require, tick_event, u
from .codec import Hash, Model, Positive, Run, UInt

Viewer = Annotated[int, 0, 2]
Connection = Annotated[int, 0, 3]
Picture = Annotated[int, 0, 419]
Tier = Annotated[int, 1, 32]
Mask = Annotated[int, 0, 65535]
Index = Annotated[int, 0, 1259]
Direction = Literal["source_to_relay", "relay_to_source", "viewer_to_relay", "relay_to_viewer"]


class Arm(StrEnum):
    FULL = "FULL"
    ALLBASE = "ALLBASE"
    BLIND = "BLIND"
    SUB = "SUB"
    L1 = "FILTER-L1"
    L6 = "FILTER-L6"
    L30 = "FILTER-L30"
    RELAY = "FILTER-RELAY"
    FRESH = "FILTER-FRESH"


class Fixture(StrEnum):
    I1 = "i1-regression.v1"
    LIFE_A = "lifecycle-A.v1"
    LIFE_B = "lifecycle-B.v1"
    PRESSURE = "pressure.v1"
    UDP = "udp-suite.v1"
    CONCURRENT = "concurrent.v1"
    COMPARISON = "comparison.v1"


class Profile(StrEnum):
    AMPLE = "Ample"
    STEP = "Step"
    PRESSURE = "I1-pressure"


class Speed(StrEnum):
    V1 = "V1"
    V2 = "V2"


class Use(StrEnum):
    IGNORE = "ignored"
    LOCAL = "local_G"
    RELAY = "relay_G"
    R = "R"
    F = "F"
    DIAGNOSTIC = "hypothetical"


Trigger = Literal["scheduled", "viewer_fifo", "anchor"]
Selector = Literal["FULL", "ALLBASE", "BLIND", "P", "H", "U", "W"]


@dataclass(frozen=True)
class ViewerRule(Model):
    arm: Arm
    viewer: Viewer
    selection: Selector
    startup: Selector
    fallback: Selector
    trigger: Trigger
    cutoff: Use
    hold_pictures: Literal[1, 6, 30]
    persistent: bool


def _rule(arm, viewer):
    fast = viewer != 0
    anchor = arm in (Arm.RELAY, Arm.FRESH)
    sub = not fast and arm is Arm.SUB
    if not fast and arm in (Arm.FULL, Arm.ALLBASE, Arm.BLIND):
        return ViewerRule(arm, viewer, arm.value, "U" if arm is Arm.BLIND else arm.value,
                          arm.value, "scheduled", Use.IGNORE, 1, True)
    cutoff = {Arm.RELAY: Use.R, Arm.FRESH: Use.F}.get(arm, Use.LOCAL if sub else Use.RELAY)
    startup = "W" if fast else "U"
    return ViewerRule(arm, viewer, "H" if fast else "P", startup, startup,
                      "anchor" if anchor else "viewer_fifo" if sub else "scheduled", cutoff,
                      1 if fast else {Arm.L6: 6, Arm.L30: 30}.get(arm, 1), not sub)


RULES = tuple(_rule(arm, v) for arm in Arm for v in range(3))


@dataclass(frozen=True)
class Walk(Model):
    speed: Speed
    dwell_min: Positive
    dwell_max: Positive
    steps: Literal[3] = 3
    segment_pictures: Literal[6] = 6
    retention_percent: Literal[80] = 80
    samples: Literal[432] = 432
    retained: Literal[420] = 420


@dataclass(frozen=True)
class Edge(Model):
    offset_us: Positive
    rate_bps: Positive


@dataclass(frozen=True)
class Service(Model):
    profile: Profile
    speeds: tuple[Speed, ...]
    initial_bps: Positive
    edges: tuple[Edge, ...]
    queue_B: Positive
    bucket_B: Literal[4096] = 4096
    reverse: Literal["immediate"] = "immediate"
    propagation_us: Literal[10000] = 10000
    propagation_packets: Literal[16384] = 16384
    propagation_B: Literal[16777216] = 16777216
    byte_units: Literal[8000000] = 8000000


HIGH_BPS, LOW_BPS = 78_290_712, 32_621_130
WALKS = (Walk(Speed.V1, 6, 24), Walk(Speed.V2, 3, 12))
SERVICES = (
    Service(Profile.AMPLE, (Speed.V1,), HIGH_BPS, (), 262_144),
    Service(Profile.STEP, (Speed.V1, Speed.V2), HIGH_BPS,
            (Edge(3_000_000, LOW_BPS), Edge(9_000_000, HIGH_BPS)), 262_144),
    Service(Profile.PRESSURE, (), 13_600_000, (), 85_000),
)
LIFECYCLE = (Fixture.LIFE_A, Fixture.LIFE_B)
MEDIA = (*LIFECYCLE, Fixture.PRESSURE, Fixture.CONCURRENT, Fixture.COMPARISON)


def _arms(fixture):
    if fixture in LIFECYCLE:
        return (Arm.L1,)
    if fixture is Fixture.CONCURRENT:
        return (Arm.FULL, Arm.SUB)
    return tuple(Arm) if fixture is Fixture.COMPARISON else (None,)


@dataclass(frozen=True)
class Slot(Model):
    fixture: Fixture
    arm: Arm | None
    profile: Profile | None
    speed: Speed | None
    block: Annotated[int, 1, 6] | None
    inherited_manifest_sha256: Hash | None = None
    version: Literal["mv.i2.1"] = "mv.i2.1"

    def check(self):
        f = self.fixture
        require(self.arm in _arms(f), "fixture arm")
        require((self.block is not None) == (f is Fixture.COMPARISON), "block scope")
        require((self.inherited_manifest_sha256 is not None) == (f is Fixture.I1), "legacy scope")
        if f in (Fixture.CONCURRENT, Fixture.COMPARISON):
            require(any(s.profile == self.profile and self.speed in s.speeds for s in SERVICES),
                    "profile/speed")
            require(f is not Fixture.CONCURRENT or self.speed == Speed.V1, "concurrent V1")
            require(self.profile != Profile.AMPLE or self.arm != Arm.BLIND, "no BLIND A")
        elif f == Fixture.UDP:
            require(self.profile is not None and self.speed is None, "UDP profile only")
        else:
            expected = Profile.PRESSURE if f == Fixture.PRESSURE else None
            require(self.profile == expected and self.speed is None, "inherited fixture input")


@dataclass(frozen=True)
class Attempt(Model):
    slot: Slot
    number: Positive
    run: Run
    manifest_sha256: Hash


@dataclass(frozen=True)
class Binding(Model):
    connection: Connection
    viewer: Viewer | None
    initiator: Direction
    media_ids: tuple[UInt, ...]
    namespace_id: UInt | None = None
    report_id: UInt | None = None
    use: Use | None = None
    shadow: Use | None = None
    first_dynamic_id: UInt | None = None
    last_dynamic_id: UInt | None = None
    setup_order: Literal["tier", "cyclic_U", "none"] = "none"


@dataclass(frozen=True)
class Expectations(Model):
    fixture: Fixture
    arm: Arm | None
    pictures: Literal[0, 30, 120, 420] | None
    exclusive_max_request_id: Literal[100, 8192] | None
    grant_uni_bidi: Literal[16384] | None
    bindings: tuple[Binding, ...]
    sessions: Literal[0, 1, 4] | None
    endpoint_readbacks: Literal[0, 2, 8] | None
    setup_requests: Literal[0, 34, 112, 136] | None
    media_oks: Literal[0, 33, 108, 132] | None
    publish_oks: Literal[0, 1, 3] | None
    namespace_oks: Literal[0, 1] | None
    dated_count: Literal[0, 27, 117, 417] | None
    tail_fresh: bool


def _expect(f, arm):
    if f is Fixture.I1:
        return Expectations(f, None, None, None, None, (), None, None, None, None, None, None, None, False)
    if f is Fixture.UDP:
        return Expectations(f, None, 0, None, None, (), 0, 0, 0, 0, 0, 0, 0, False)
    pressure = f is Fixture.PRESSURE
    pictures = 120 if pressure else 30 if f in LIFECYCLE else 420
    rows = [] if pressure else [
        Binding(0, None, "source_to_relay", (), namespace_id=0),
        Binding(0, None, "relay_to_source", tuple(range(1, 66, 2)), setup_order="tier"),
    ]
    for v in range(1 if pressure else 3):
        sub = arm is Arm.SUB and v == 0
        report = 18 if sub else 66
        use = Use.DIAGNOSTIC if pressure else _rule(arm, v).cutoff
        shadow = Use.RELAY if sub else Use.LOCAL if v == 0 and arm is Arm.L1 and f not in LIFECYCLE else None
        rows.append(Binding(v+1, v, "viewer_to_relay", tuple(range(0, report, 2)),
                            report_id=report, use=use, shadow=shadow,
                            first_dynamic_id=20 if sub else None, last_dynamic_id=6722 if sub else None,
                            setup_order="cyclic_U" if sub else "tier"))
        rows.append(Binding(v+1, v, "relay_to_viewer", ()))
    return Expectations(f, arm, pictures, 8192 if pictures == 420 else 100, 16384, tuple(rows),
                        1 if pressure else 4, 2 if pressure else 8,
                        34 if pressure else 112 if arm is Arm.SUB else 136,
                        33 if pressure else 108 if arm is Arm.SUB else 132,
                        1 if pressure else 3, 0 if pressure else 1, pictures-3, arm is Arm.FRESH)


BINDINGS = tuple(_expect(f, arm) for f in Fixture for arm in _arms(f))


def expectations(fixture: Fixture, arm: Arm | None) -> Expectations:
    require(type(fixture) is Fixture and (arm is None or type(arm) is Arm)
            and arm in _arms(fixture), "fixture/arm")
    return next(e for e in BINDINGS if e.fixture == fixture and e.arm == arm)


@dataclass(frozen=True)
class Definitions(Model):
    rules: tuple[ViewerRule, ...] = RULES
    bindings: tuple[Expectations, ...] = BINDINGS
    profiles: tuple[Service, ...] = SERVICES
    speeds: tuple[Walk, ...] = WALKS
    allbase_enhancement_B: Literal[8192] = 8192
    blind_tiles: Literal[3] = 3
    startup_pictures: Literal[3] = 3
    fallback_layers: Literal[8] = 8
    halo: Literal[1] = 1
    max_age_pictures: Literal[6] = 6
    identities_per_role: Literal[16384] = 16384
    tasks_per_session: Literal[1024] = 1024
    version: Literal["mv.i2.1"] = "mv.i2.1"

    def check(self):
        require((self.rules, self.bindings, self.profiles, self.speeds) ==
                (RULES, BINDINGS, SERVICES, WALKS), "design drift")


@dataclass(frozen=True)
class OpportunityKey(Model):
    slot_id: Hash
    viewer: Viewer | None
    media: Literal["picture", "visual", "tick", "report"]
    index: Index
    tier: Tier | None = None

    def check(self):
        require((self.tier is not None) == (self.media == "visual"), "visual tier")
        require(self.viewer is not None or self.media in ("visual", "tick"), "source media only")
        require(self.media == "tick" or self.index < 420, "picture index")


@dataclass(frozen=True)
class Schedule(Model):
    key: OpportunityKey
    t0_us: UInt
    pts_us: UInt
    scheduled_us: UInt
    event: UInt
    deadline_us: UInt

    def check(self):
        key = self.key
        tick = key.media == "tick"
        require(self.pts_us == (u(key.index) if tick else g(key.index)), "snapped PTS")
        require(self.event == (tick_event(key.index) if tick else key.index+1), "event id")
        require(self.scheduled_us == self.t0_us + self.pts_us and
                self.deadline_us == self.scheduled_us + 150_000, "scheduled deadline")


@dataclass(frozen=True)
class Timeline(Model):
    fixture: Fixture
    launch_us: UInt
    t0_us: UInt
    observation_us: UInt
    drain_us: UInt

    def check(self):
        require(self.fixture in MEDIA and self.t0_us == self.launch_us + 20_000_000, "media t0")
        duration = (1 if self.fixture in LIFECYCLE else 4 if self.fixture == Fixture.PRESSURE else 14)
        end = self.t0_us + duration * 1_000_000
        require(self.observation_us == end + 700_000 and self.drain_us == end + 3_000_000, "O/D")
