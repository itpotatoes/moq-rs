"""Run explicitly with the prepared, offline-only role unit-test executable."""
from concurrent.futures import ThreadPoolExecutor
import os
from pathlib import Path
import subprocess
import sys
from unittest import TestCase

from i1.common import decode, encode
from i2.tests.integration.joined import CASES, EXPECT

Q5 = [(b,k) for b in EXPECT for k in ("received","flight")]
SLOT = [(a,"slot") for a in CASES if a not in EXPECT]+[("Blind","private")]


class Production(TestCase):
    def test_joined(self):
        root = Path(os.environ["I2_JOINED_ROOT"])
        root.mkdir()
        # Bind the adverse verdicts before the first connection exists.
        (root/"predictions.json").write_bytes(encode(EXPECT))

        def run(pair):
            name,case = pair
            tag = name+"-"+case
            with (root/(tag+".log")).open("xb") as output:
                for step in ("generate","replay"):
                    subprocess.run([sys.executable,"-uB","-m","i2.tests.integration.joined",
                                    step,root,name,case],stdout=output,stderr=subprocess.STDOUT,
                                   check=True)
            return decode((root/tag/"witness.json").read_bytes())

        # Each real Quinn observer is process-local. Bound simultaneous
        # analysis inventories and keep all case directories disjoint.
        with ThreadPoolExecutor(max_workers=6) as pool:
            cases = list(pool.map(run,Q5+SLOT))
        self.assertEqual({x["name"] for x in cases},set(CASES))
        self.assertEqual([x["q5"]["verdict"] for x in cases[:4]],["pass","pass","fail","fail"])
        blind = [x for x in cases if x["name"]=="Blind"]
        self.assertNotEqual(blind[0]["projection"],blind[1]["projection"])
        self.assertEqual(blind[0]["viewer0_layers_sha256"],blind[1]["viewer0_layers_sha256"])
        with (root/"witness.json").open("xb") as archive:
            archive.write(encode(dict(test_only=True,lock=False,expected=EXPECT,cases=cases)))
