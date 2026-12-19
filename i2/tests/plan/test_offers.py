from collections import Counter
from fractions import Fraction
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from i1.common import decode, digest, encode
from i1.plan import read_table
from i2 import order, offers as o, plan, schema as c


class Arithmetic(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.rows = read_table()

    def test_sizing(self):
        x = o.sizing(self.rows)
        def rounded(r):
            return tuple(round(Fraction(*r[k]), places) for k, places in (
                ("base_tick_bps", 0), ("detail_bps", 0), ("total_bps", 0), ("streams_s", 3),
                ("low_ratio", 4), ("high_ratio", 4), ("episode_bps", 0)))
        personal = (5029898, 4879161, 9909059, 158250, 3038, 1266, 9929630)
        expected = [(26171616,26022192,52193808,844000,16000,6667,52193808),
                    (26171616,1774816,27946432,530000,8567,3570,27946432),
                    (10604016,10453296,21057312,180000,6455,2690,20997462)] + [personal]*6
        for arm, vector in zip(c.Arm, expected, strict=True):
            b,e,t,s,l,h,m = rounded(x["v0"][arm])
            self.assertEqual((b,e,t,s*1000,l*10000,h*10000,m), vector)
            total = Fraction(*x["replicated"][arm]["total_bps"])
            self.assertEqual(total, t+2*Fraction(*x["fast_each"]["total_bps"]))
        b,e,t,s,l,h,m = rounded(x["fast_each"])
        self.assertEqual((b,e,t,s*1000,m), (9027851,4879161,13907012,223089,14180185))
        self.assertEqual(x["startup_B"], [133806,155624,153998,174309,179268,150027])
        fallback = [round(Fraction(*r)) for r in x["continuous_U_bps"]]
        self.assertEqual((min(fallback),max(fallback)), (15198517,15352098))
        self.assertEqual([x[k] for k in ("visual_bound_B","opens_bound","gross_bound_bps",
                         "tick_B","report_B_each","upload_B","visuals","catalogue_bps")],
                         [99909,8,24129360,264320,13440,91339164,11816,52193808])
        self.assertEqual(sum(x["residual_B"]), 8192*15-110926)
        self.assertEqual(sum(x["admitted"]), 54)
        expected = {"FULL": (15,211935,214804,223397,223397,22,32),
                    "ALLBASE": (15,112733,115237,119613,119613,13,21),
                    "BLIND": (15,81821,87534,95161,95161,6,6),
                    "P": (11520,8096,40950,69444,81876,2,6),
                    "H": (11520,36345,54197,79693,100556,4,10),
                    "startup": (18,41752,45406,68101,68101,8,8),
                    "U": (240,34317,62384,93586,99909,8,8)}
        for key, vector in expected.items():
            dist = x["bursts"][key]
            self.assertEqual(tuple(dist["visual_B"][k] for k in ("n","minimum","p50","p95","peak"))
                             + (dist["opens"]["minimum"],dist["opens"]["peak"]), vector)
        self.assertLess((x["bursts"]["ALLBASE"]["visual_B"]["peak"]+630)*240, c.LOW_BPS)

    def test_masks(self):
        masks = o.marginal()
        self.assertEqual(len(masks), 768)
        self.assertEqual(masks[:16], [32771]*16)
        self.assertEqual(masks[:256], masks[256:512])
        self.assertEqual(masks[512:515], [32771,7,13])
        self.assertEqual(o._halo(1), 32771)
        self.assertEqual(o._halo(32768), 49153)
        self.assertEqual(sum(o._halo(m).bit_count()-3 for m in masks), 768*59//24)
        self.assertEqual(o.distribution(range(101))["p99"], 99)
        self.assertEqual(o.distribution(range(100))["p50"], 49)

    def test_membership(self):
        row = [[16321,1],[16320,1],[4,1],[3,1]]+[[0,0]]*12
        self.assertEqual(o.select(row, 2, "ALLBASE"), ([5,7,1,3,4],False,0))
        self.assertEqual(o.select(row, 2, "BLIND")[0], [5,6,1,2,3,4])
        self.assertEqual(o.select(row, 1, "P", 1<<10), ([3],True,None))
        self.assertEqual(o.select(row, 1, "H", 1<<15), ([1],False,None))
        self.assertEqual(o.select([[0,0]]*16, 0, "P", 7), ([],False,None))
        self.assertEqual(o.select(row, 3, "U")[0], [7,8,1,2,3,4,5,6])
        self.assertEqual(o._cost(row, [7,8]), (33,34,2))

    def test_names(self):
        changes = o._names([
            dict(i=0, raw=None, tiers=[1,2,3,4,5,6,7,8]),
            dict(i=1, raw=14, tiers=[3,4,7,8]),
            dict(i=2, raw=14, tiers=[5,6,7,8,3,4]),
            dict(i=3, raw=0x700, tiers=[1])])
        self.assertEqual(changes[1]["vacant"], [5,6])
        self.assertEqual(changes[2]["add"], [])
        self.assertEqual(changes[2]["occupied_add"], [5,6])
        self.assertEqual(changes[3]["remove"], [7,8,3,4,5,6])
        self.assertEqual(changes[3]["add"], [])
        self.assertEqual(changes[3]["unreachable"], [1])

    def test_episodes(self):
        masks = plan.paths(order.root(1), c.Speed.V1)["masks"][0]
        for arm in c.Arm:
            x = o.offers(self.rows, 9, masks, arm, 0)
            pics = x["ideal"]["pictures"]
            no = x["no_report"]["pictures"]
            peak = x["maximum"]["pictures"]
            self.assertEqual(len(peak), 420)
            if arm in o.PERSONAL:
                self.assertEqual([p["method"] for p in no], ["U"]*420)
                self.assertEqual([p["j"] for p in pics[:3]], [None]*3)
                span = {c.Arm.L6:6,c.Arm.L30:30}.get(arm,1)
                for i in range(3,420):
                    j = i if arm == c.Arm.FRESH else ((i-3)//span)*span
                    self.assertEqual(pics[i]["j"], j)
                    self.assertEqual(pics[i]["raw"], masks[j])
                    candidates = [no[i]["visual_B"]]
                    for k in range(max(0,3+((i-3)//span)*span-6), j+1):
                        row = self.rows[(9+i)%15]
                        candidates.append(sum(n+64 for t,(n,_) in enumerate(row) if n and masks[k] & (1<<t)))
                    self.assertEqual(peak[i]["visual_B"], max(candidates))
            if arm == c.Arm.BLIND:
                self.assertEqual([p["method"] for p in pics[:4]], ["U"]*3+["BLIND"])
            if arm == c.Arm.ALLBASE:
                self.assertEqual([p["residual_B"]+p["detail_B"] for p in pics], [8192]*420)
            panel = x["ideal"]["windows"]["middle"]
            self.assertEqual((panel["start"],panel["stop"],panel["ticks"],panel["reports"]), (90,270,540,180))
            self.assertEqual(panel["tick_B"], 113280)
            self.assertEqual(panel["report_B"], 5760)
            self.assertEqual(panel["turnover"], sum((a["bases"]^b["bases"]).bit_count()
                             for a,b in zip(pics[90:269],pics[91:270])))
            self.assertEqual(panel["bursts"]["visual_B"]["p95"], sorted(p["visual_B"] for p in pics[90:270])[170])
            self.assertEqual(Fraction(*panel["low_ratio"]), Fraction(panel["total_B"]*8, 6*c.LOW_BPS))
            self.assertEqual(panel["base_tick_B"]+panel["detail_B"], panel["total_B"])
            self.assertEqual(x["maximum"]["windows"]["episode"]["component_bounds"]["opens"],
                             sum(p["opens"] for p in no))

    def test_fresh_fast_and_suffix(self):
        masks = plan.paths(order.root(1), c.Speed.V1)["masks"][1]
        for arm in (c.Arm.SUB,c.Arm.L30,c.Arm.RELAY,c.Arm.FRESH):
            x = o.offers(self.rows,9,masks,arm,1)
            y = o.offers(self.rows,9,masks[:100]+[7]*320,arm,1)
            self.assertEqual(x["ideal"]["pictures"][:100], y["ideal"]["pictures"][:100])
            self.assertEqual(x["no_report"]["windows"]["episode"]["total_B"], 91339164)
            p = x["ideal"]["pictures"][-1]
            self.assertEqual((p["method"], p["j"]), ("H", 419 if arm == c.Arm.FRESH else 416))

    def test_component_capacity(self):
        masks = plan.paths(order.root(1), c.Speed.V1)["masks"][0]
        out = o.offers(self.rows, 9, masks, c.Arm.L1, 0)
        peak = out["maximum"]
        window = peak["windows"]["episode"]
        self.assertEqual(window["opens"], 3360)
        self.assertEqual(window.get("byte_winner_opens"), 3202)
        self.assertEqual(window["streams_s"], [240, 1])
        self.assertEqual(window["bursts"]["opens"]["minimum"], 8)
        p = peak["pictures"][13]
        self.assertEqual((p["visual_B"], p["opens"], p.get("byte_winner_opens")), (46148, 6, 6))
        self.assertEqual(p["component_bounds"]["opens"], 8)
        self.assertEqual(p["component_bounds"].get("base_tick_B"),
                         p["component_bounds"]["base_B"] + p["tick_B"])

    def test_replicated(self):
        truth = plan.paths(order.root(1), c.Speed.V1)
        docs = [o.offers(self.rows, 9, masks, c.Arm.L1, v) for v, masks in enumerate(truth["masks"])]
        out = o._replicated(docs)["maximum"]
        self.assertEqual(out["episode"]["opens"], 26992)
        self.assertEqual(out["episode"].get("byte_winner_opens"), 26834)
        for name, (lo, hi) in o.WINDOWS.items():
            windows = [d["maximum"]["windows"][name] for d in docs]
            for k in ("base_B", "detail_B", "base_tick_B", "total_B", "base_count", "enh_count", "opens"):
                self.assertEqual(out[name].get(k), sum(w["component_bounds"][k] for w in windows))
                if k in ("base_B", "detail_B", "base_tick_B"):
                    self.assertEqual(out[name].get(k), sum(
                        p["component_bounds"][k] for d in docs for p in d["maximum"]["pictures"][lo:hi]))
            by_picture = [sum(d["no_report"]["pictures"][i]["opens"] for d in docs) for i in range(lo, hi)]
            self.assertEqual(out[name]["bursts"]["opens"], o.distribution(by_picture))

    def test_ceilings(self):
        series = {(b,s):plan.paths(order.root(b),s)["masks"][0] for b in order.BLOCKS for s in c.Speed}
        actual = o.coverage(self.rows, series)
        for speed, expected in zip(c.Speed, ([13,647,508,206,842,1080],[29,446,278,116,722,1080])):
            self.assertEqual([actual[speed][k] for k in (c.Arm.BLIND,c.Arm.L1,c.Arm.L6,c.Arm.L30,
                             "age1",c.Arm.FRESH)], expected)


class Preflight(unittest.TestCase):
    def test_archive(self):
        with TemporaryDirectory() as tmp:
            path = Path(tmp)/"preflight"
            pin = o.materialize(path)
            index = o.verify(path, pin)
            self.assertEqual(len(index["slots"]), 163)
            self.assertEqual(len(index["files"]), 188)
            self.assertEqual(index["files"]["order.json"], digest(encode(order.document())))
            by_speed, by_phase = {}, {}
            churn = Counter()
            coverage = Counter()
            checked = set()
            for entry in index["slots"].values():
                if "viewers" not in entry:
                    continue
                for name in entry["viewers"]:
                    if name in checked:
                        continue
                    checked.add(name)
                    ledger = decode((path/name).read_bytes())
                    for label, peak in ledger["maximum"]["windows"].items():
                        for scenario in ("ideal", "no_report"):
                            self.assertGreaterEqual(peak["opens"], ledger[scenario]["windows"][label]["opens"])
                rep = entry["replicated"]
                for window, peak in rep["maximum"].items():
                    for scenario in ("ideal", "no_report"):
                        self.assertGreaterEqual(peak["opens"], rep[scenario][window]["opens"])
                if (entry["slot"]["block"] == 1 and entry["slot"]["speed"] == c.Speed.V1
                        and entry["slot"]["arm"] == c.Arm.L1):
                    self.assertEqual(rep["maximum"]["episode"]["opens"], 26992)
                    self.assertEqual(rep["maximum"]["episode"]["bursts"]["opens"]["peak"], 72)
            self.assertEqual(len(checked), 160)
            for a in order.comparison():
                slot = a.slot
                entry = index["slots"][slot.stable_id]
                self.assertEqual(entry["slot"], slot.as_dict())
                self.assertEqual(entry["phase"], a.phase)
                self.assertEqual(by_phase.setdefault(slot.block,entry["opportunities"]),entry["opportunities"])
                key = (slot.block,slot.speed)
                self.assertEqual(by_speed.setdefault(key,entry["truth"]),entry["truth"])
                for v,name in enumerate(entry["viewers"]):
                    self.assertIn(name, index["files"])
                    self.assertIn(f"-v{v}-", name)
                self.assertEqual(len(entry["viewers"]), 3)
                if slot.arm in (c.Arm.FRESH, c.Arm.RELAY):
                    truth = decode((path/entry["truth"]).read_bytes())["masks"]
                    for v in (1, 2):
                        fast = decode((path/entry["viewers"][v]).read_bytes())["ideal"]["pictures"]
                        j = 419 if slot.arm == c.Arm.FRESH else 416
                        self.assertEqual((fast[-1]["j"], fast[-1]["raw"]), (j, truth[v][j]))
                        self.assertEqual([p["raw"] for p in fast[3:]], truth[v][j-416:j+1])
                if a.cell == "A":
                    continue
                ideal = decode((path/entry["viewers"][0]).read_bytes())["ideal"]
                coverage[slot.speed,slot.arm] += ideal["windows"]["middle"]["covered"]
                if slot.arm == c.Arm.SUB:
                    self.assertIn("wire_reserve",entry)
                    for change in ideal["names"]:
                        add = len(change["add"])
                        occupied = len(change["occupied_add"])
                        churn[slot.speed,0] += occupied
                        churn[slot.speed,1] += add
                        churn[slot.speed,2] += (occupied-add)*int(change["same_mask"])
                    self.assertEqual(entry["replicated"]["no_report"]["episode"]["total_B"],
                                     91339164*2+sum(p["tick_B"]+p["visual_B"]
                                     for p in decode((path/entry["viewers"][0]).read_bytes())["no_report"]["pictures"]))
            ceilings = decode((path/"ceilings.json").read_bytes())
            for (s,arm), count in coverage.items():
                self.assertEqual(count, ceilings[s][arm])
            self.assertEqual([churn[s,i] for s in c.Speed for i in range(3)], [2086,1464,544,2680,2142,434])
            rows = read_table()
            phase,truth = plan.workload(slot)
            o.verify_slot(index,slot,rows,phase,truth)
            with self.assertRaises(ValueError):
                o.verify_slot(index,slot,rows,phase,dict(truth,extra=0))
            with self.assertRaises(FileExistsError):
                o.materialize(path)
            with self.assertRaises(ValueError):
                o.verify(path,"f"*64)
            (path/"table.json").chmod(0o600)
            (path/"table.json").write_bytes(b"[]")
            with self.assertRaises(ValueError):
                o.verify(path,pin)
            self.assertEqual(len(index["inputs"]), 9)
            self.assertIn("I2_S3_CONTROL_LIMIT_20261219.md", index["inputs"])
            self.assertEqual(pin, "d8e6c7d56a5b9adb2ff94c742de9b655e2de45fc315a42d940bf087a3d7b3960")
            self.assertEqual(index["files"]["order.json"],
                             "444c83c0a10d2166571d246c5eb2939394cabdf3a31359b677754e631d3e4bd9")
