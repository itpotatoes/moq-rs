"""I2 §5. The complete prospective order, independent of any attempt."""
from collections import Counter
from dataclasses import dataclass
from functools import cache

from i1.common import integer, require
from i1.plan import ROOT as I1_ROOT, SEEDS as I1_SEEDS
from i2.schema import Arm, Fixture, Profile, Slot, Speed, VERSION

TASK = "222c30f8eb77"
Z = 10_000 * int.from_bytes(f"MV/I2/20261214/task_{TASK}/v1".encode("ascii"), "big")
READY = Z + 9000
STREAMS = (0, 1, 2, 160, 170, 171, 180)
BLOCKS = range(1, 7)
CELLS = ("ABC", "BCA", "CAB", "ACB", "BAC", "CBA")
PROFILES = {"A": (Profile.AMPLE, Speed.V1), "B": (Profile.STEP, Speed.V1),
            "C": (Profile.STEP, Speed.V2)}
TRIPLES = ((1, 5, 9), (2, 6, 7), (3, 4, 8))
PAIRS = ((Arm.FRESH, Arm.RELAY), (Arm.RELAY, Arm.L1), (Arm.SUB, Arm.L1),
         (Arm.ALLBASE, Arm.FULL), (Arm.L1, Arm.BLIND), (Arm.L1, Arm.FULL),
         (Arm.L1, Arm.ALLBASE), (Arm.L1, Arm.L6), (Arm.L1, Arm.L30), (Arm.L6, Arm.L30))
MEDIA_READINESS = (
    Slot(Fixture.LIFE_A, Arm.L1, None, None, None),
    Slot(Fixture.LIFE_B, Arm.L1, None, None, None),
    Slot(Fixture.PRESSURE, None, Profile.PRESSURE, None, None),
    *(Slot(Fixture.CONCURRENT, arm, profile, Speed.V1, None)
      for profile in (Profile.AMPLE, Profile.STEP) for arm in (Arm.FULL, Arm.SUB)),
)


def root(block):
    return Z + 100 * integer(block, 1, 6) + 1


def seeds(value):
    return {str(s): str(1000 * value + s) for s in STREAMS}


def registry(excluded=()):
    """One allocation per block, shared across its arms, speeds and setup tries."""
    groups = {str(b): root(b) for b in BLOCKS}
    groups["concurrent"] = READY
    used = {I1_ROOT, *I1_SEEDS.values(), *map(int, excluded)}
    entries = {}
    for name, value in groups.items():
        streams = seeds(value)
        numbers = [value, *map(int, streams.values())]
        require(len(set(numbers)) == 8 and used.isdisjoint(numbers), "root or stream reuse")
        used.update(numbers)
        entries[name] = dict(root_decimal=str(value), seeds=streams)
    return dict(groups=entries, inherited_only=dict(root_decimal=str(I1_ROOT),
                seeds={s: str(n) for s, n in I1_SEEDS.items()}))


def phases():
    shift = int(TASK[-4:], 16) % 15
    offsets = zip(bytes.fromhex(TASK), (0, 2, 5, 7, 10, 12), strict=True)
    return tuple((shift + offset) % 15 for _, offset in sorted(offsets))


def arms(b, cell):
    roster = list(Arm)
    if cell == "A":
        roster.remove(Arm.BLIND)
        k = 2 * ((b-1)//2)
        rotated = roster[k:] + roster[:k]
        return rotated if b % 2 else rotated[::-1]
    d = 1 if (b <= 3) == (cell == "B") else 2
    result = [None]*9
    for i, arm in enumerate(roster):
        q, t = divmod(i, 3)
        if b > 3:
            t = (int(q < 2) - t) % 3
        position = TRIPLES[(q+d) % 3][(t+b-int(cell == "B")) % 3]
        result[position-1] = arm
    return result


@dataclass(frozen=True)
class Assignment:
    ordinal: int
    cell: str
    position: int
    phase: int
    slot: Slot
    reference_id: str

    def as_dict(self):
        return dict(ordinal=self.ordinal, cell=self.cell, position=self.position,
                    phase=self.phase, slot=self.slot.as_dict(), slot_id=self.slot.stable_id,
                    root_decimal=str(root(self.slot.block)), reference_id=self.reference_id)


@cache
def comparison():
    slots = []
    for b, phase, cells in zip(BLOCKS, phases(), CELLS, strict=True):
        for cell in cells:
            profile, speed = PROFILES[cell]
            ref = Slot(Fixture.COMPARISON, Arm.L1, profile, speed, b).stable_id
            for position, arm in enumerate(arms(b, cell), 1):
                slot = Slot(Fixture.COMPARISON, arm, profile, speed, b)
                slots.append(Assignment(len(slots)+1, cell, position, phase, slot, ref))
    return tuple(slots)


def precedence(slots):
    """Recount from the enumerated sequence, without invoking the arm permutation."""
    require(len(slots) == len({a.slot.stable_id for a in slots}) == 156, "slot inventory")
    require(len({a.reference_id for a in slots}) == 18, "references")
    rows = {}
    for column in zip(*CELLS, strict=True):
        require(Counter(column) == dict.fromkeys("ABC", 2), "cell balance")
    for cell in "ABC":
        roster = set(Arm) - ({Arm.BLIND} if cell == "A" else set())
        positions = []
        for b in BLOCKS:
            group = [a for a in slots if a.slot.block == b and a.cell == cell]
            ordered = [a.slot.arm for a in group]
            require(len(ordered) == len(roster) and set(ordered) == roster, "roster")
            ref = group[ordered.index(Arm.L1)].slot.stable_id
            require(all(a.reference_id == ref and a.position == k for k, a in enumerate(group, 1)),
                    "reference or position")
            positions.append({arm: k for k, arm in enumerate(ordered, 1)})
        for arm in roster:
            p = [row[arm] for row in positions]
            require(len(set(p)) == 6 and sum(p) == 3*(len(roster)+1), "position balance")
            if cell != "A":
                require(Counter((i-1)//3 for i in p) == {0: 2, 1: 2, 2: 2}, "thirds")
        rows[cell] = {}
        for left, right in PAIRS:
            if right in roster:
                count = sum(p[left] < p[right] for p in positions)
                exceptions = {(Arm.L1, Arm.ALLBASE): 2, (Arm.L6, Arm.L30): 4}
                expected = 3 if cell == "A" else exceptions.get((left, right), 3)
                require(count == expected, "precedence")
                rows[cell][f"{left}/{right}"] = [count, 6-count]
    return rows


def cadence():
    require(phases() == (9, 11, 14, 6, 4, 1), "phase")
    result = {}
    for span in (1, 6, 30):
        starts = list(range(3, 420, span))
        rows = [[(p+r) % 15 for r in starts] for p in phases()]
        lengths = [min(span, 420-r) for r in starts]
        if span > 1:
            require(all((r-3) % 6 == 0 for r in starts), "segment alignment")
        result[str(span)] = dict(refresh=starts, lengths=lengths, rows=rows)
    sets = Counter(tuple(sorted(set(row))) for row in result["6"]["rows"])
    require(len(sets) == 3 and all(len(s) == 5 and n == 2 for s, n in sets.items()), "L6")
    last = [r[0] for r in result["30"]["rows"]]
    require(last == [12, 14, 2, 9, 7, 4] and Counter(i % 3 for i in last) == {0: 2, 1: 2, 2: 2},
            "L30")
    return result


def document():
    slots = comparison()
    return dict(version=VERSION, series=f"MV/I2/{TASK}", registry=registry(), cadence=cadence(),
                cell_order=CELLS, precedence=precedence(slots), slots=[a.as_dict() for a in slots],
                readiness=[s.as_dict() for s in MEDIA_READINESS],
                ceilings=dict(comparison_s=14*len(slots), attempts=3*len(slots),
                              engineering_s=62, media_s=62+14*len(slots)))
