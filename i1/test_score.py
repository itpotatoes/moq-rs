import unittest

from i1.common import D, SCHEMA, TIMELY, g, u
from i1.journal import Journal, Member, Picture
from i1.oracle import compare, csv_rows, json_cases
from i1.plan import opportunities, read_table, truth
from i1.schema import Context
from i1.score import (UNKNOWN, aggregate, object_rows, picture, reduce_viewer,
                      tick, difference, Possibilities)
from pathlib import Path

RUN = "0102030405060708"
T0 = 1_000_000


def mask(s):
    return sum(1 << int(t, 16) for t in s if t != "-")


def frame(member, seq, kind, time_us, **extra):
    return dict(schema=SCHEMA, run=RUN, viewer=member.viewer, index=member.index,
                token=member.token, pts_us=member.pts, event=member.event, seq=seq,
                kind=kind, time_us=T0+time_us, **extra)


def observations(journal, values):
    events = []
    for key, origin, value in values:
        if value.startswith("?"):
            lo, hi = (map(int, value[1:].split(":")) if value != "?"
                      else (0, D-key.pts))
            events.append(frame(key, len(events), "gap", key.pts+lo, end_us=T0+key.pts+hi))
        else:
            t, seq = origin+int(value), len(events)
            events.append(frame(key, seq, "ReceiveComplete", t))
            events.append(frame(key, seq+1, "valid", t+1, ref=seq))
    for key in journal.members:
        events.append(frame(key, len(events), "seal", D))
    return journal.read(events)


def picture_input(i, occupied, truth, selected, receipts):
    selection = None if selected == "?" else () if selected == "-" else tuple(selected.split())
    p = Picture(0, int(i), mask(occupied), mask(truth), selection)
    j = Journal(RUN, T0, [p], [p.member("a")])
    values = []
    for entry in receipts.split():
        if entry != "-":
            token, value = entry.split("@")
            values.append((p.member(token), g(p.index), value))
    return observations(j, values), p


def tick_input(j, receipt_rel_us):
    key = Member(0, int(j), "a")
    ledger = Journal(RUN, T0, [], [key])
    return observations(ledger, [(key, 0, val) for val in receipt_rel_us.split() if val != "-"]), key


class Score(unittest.TestCase):
    def test_fixtures(self):
        pictures, ticks = {}, {}
        fields = 0
        for row in csv_rows("pictures"):
            args = ("i","occupied","truth","selected","receipts")
            journal, p = picture_input(*(row[k] for k in args))
            obs, drain = picture(journal, p), picture(journal, p, D)
            pictures[row["case"]] = obs
            out = {k: obs[k] for k in ("N","warm","empty","P","A","F","gap","duplicates")}
            for k in ("on","sync","full_on","received","matched"):
                out[k] = obs[k] if obs["N"] else None
            for k in ("received","matched"):
                out["drain_"+k] = drain[k] if obs["N"] else None
            fields += compare(row, out, {"case", *args})
        self.assertEqual(fields, 525)
        print("pictures.csv 35/35 525/525 fields", flush=True)
        fields = 0
        for row in csv_rows("ticks"):
            journal, key = tick_input(row["j"], row["receipt_rel_us"])
            obs, drain = tick(journal, key), tick(journal, key, D)
            ticks[row["case"]] = obs
            out = {k: obs[k] for k in ("pts_us","event","app_B","planned","timely","received","duplicates")}
            out.update(age_obs=obs["age"], age_drain=drain["age"], drain_received=drain["received"])
            fields += compare(row, out, {"case","j","receipt_rel_us"})
        self.assertEqual(fields, 150)
        print("ticks.csv 15/15 150/150 fields", flush=True)
        groups = json_cases("aggregates")
        fields = 0
        for kind, rows in (("picture", pictures), ("tick", ticks)):
            for group in groups[kind+"_sets"]:
                self.assertEqual(set(group), {"cases", "expected"})
                actual = aggregate([rows[name] for name in group["cases"]], kind)
                for key, expected in group["expected"].items():
                    self.assertEqual(actual[key], expected, (key, group["cases"]))
                    fields += 1
        self.assertEqual(fields, 67)
        print("aggregates.json 7/7 67/67 fields", flush=True)

    def test_journal(self):
        m = Member(1, 1259, "a")
        def read(*events):
            return Journal(RUN, T0, [], [m]).read(events)
        at = frame(m, 1, "ReceiveComplete", D)
        valid = frame(m, 2, "valid", D+200, ref=1)
        seal = frame(m, 3, "seal", D)
        self.assertEqual(tick(read(at, valid, seal), m, D)["age"], D-u(1259))
        self.assertEqual(tick(read(at, seal), m, D)["received"], UNKNOWN)
        self.assertEqual(tick(read(), m)["received"], UNKNOWN)
        late = frame(m, 4, "ReceiveComplete", D+1)
        journal = read(at, valid, seal, late, frame(m, 5, "valid", D+2, ref=4))
        self.assertEqual((len(journal.audit), journal.members[m].duplicates), (1, 1))
        self.assertEqual(journal.faults, [("duplicate", m)])
        journal = read(at, {**valid, "kind":"invalid"}, seal)
        self.assertEqual(tick(journal, m, D)["received"], 0)
        self.assertEqual(journal.faults, [("invalid", m)])
        with self.assertRaises(ValueError):
            read(at, at)
        for mutation in (dict(event=1), dict(pts_us=0), dict(time_us=T0), dict(viewer=0),
                         dict(run="0"*16), dict(schema="old"), dict(index=1258)):
            with self.assertRaises(ValueError):
                read({**at, **mutation})
        with self.assertRaises(TypeError):
            read({**at, "expected": 1})

    def test_exact_ranges(self):
        p = Possibilities(((0,0),(149999,149999)), False)
        a = Possibilities(((120000,120000),), False)
        self.assertEqual(difference(p,a,True).test(-118000,77000), UNKNOWN)
        j, p = picture_input("15","01","012","b0 b1","b0@20000 b0@?0:1 b1@40000")
        self.assertEqual(picture(j, p)["P"], 40000)
        self.assertEqual(sum(r["closure"]["received"] for r in object_rows(j)), 2)
        j, p = picture_input("15","0","012","b0","b0@50000 a@200000 a@?170000:180000")
        self.assertEqual(picture(j, p)["sync"], 0)

    def test_inventory(self):
        ctx = Context("smoke","direct",RUN,20000000,Path("/offline")/RUN)
        phase, masks, _ = truth()
        ledger = opportunities(ctx, read_table(), phase)
        base = dict(schema=SCHEMA, kind=ctx.kind, run=ctx.run)
        journal = Journal.from_plan(dict(base, t0_us=ctx.t0_us), ledger, dict(base,masks=masks), {})
        self.assertEqual(len(journal.members), 39228)
        for v in range(3):
            result = reduce_viewer(journal, v)
            for suffix in ("O", "D"):
                cohorts = result[suffix]["groups"]
                self.assertEqual(cohorts["all"]["pictures"]["N"], 405)
                self.assertEqual(cohorts["all"]["pictures"]["received_unknown"], 405)
                self.assertEqual(cohorts["all"]["anchors"]["planned"], 420)
                self.assertEqual(cohorts["post_warm"]["ticks"]["planned"], 1215)
                for name, n in zip(("first","middle","last"), (90,180,150)):
                    self.assertEqual(cohorts[name]["pictures"]["scheduled"], n)
                    self.assertEqual(cohorts[name]["ticks"]["planned"], 3*n)
