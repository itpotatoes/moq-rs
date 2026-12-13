"""Execute only the named inclusive range of the fixed order, once per folder."""
import json
import sys
import subprocess
from link import OUT, now, require, save

ORDERS = [
    "a1 b1 b3 a3 c1 c3",
    "c3 c1 a3 b3 b1 a1",
    "b3 a3 a1 b1 c3 c1",
    "c1 c3 b1 a1 a3 b3",
]
ROWS = [dict(run=f"m_{cc}{block}_{arm}{n}",cc=cc,block=block,arm=arm,n=int(n),seed=19)
        for cc in ("cubic","bbr") for block,order in enumerate(ORDERS,1) for arm,n in order.split()]
ORDERFILE = OUT/'main_order.json'


def main():
    if not ORDERFILE.exists():
        save(ORDERFILE,dict(started_us=now(),rows=ROWS,window_s=[3,9],
             comparisons=["a-b priority", "c-b bundled", "n3-n1 by arm"],
             denominator="planned ledger by PTS; picture=base; delayed completions count at drain",
             overload="visual application bytes completed during [3,9) / visual bytes offered by PTS then",
             spread="mean and range of within-block differences, separate CC, fixed seed"))
    require(json.loads(ORDERFILE.read_text())["rows"]==ROWS, "order")
    first,last=map(int,sys.argv[1:])
    require(1<=first<=last<=len(ROWS),"range")
    for i,row in enumerate(ROWS[first-1:last],first):
        args=[sys.executable,'-B',str(OUT/"harness/main/launch.py"),row["run"],"--n",str(row["n"]),
              "--arm",row["arm"],"--cc",row["cc"]]
        print(i, row, flush=True)
        result=subprocess.run(args,cwd=OUT/"harness/main",timeout=55)
        d=OUT/"main_runs"/row["run"]
        require((d/"processes.json").exists() and (d/"verdict.json").exists(), "no audit")
        proc=json.loads((d/"processes.json").read_text())
        require(not proc["launcher_error"] and proc["exits"]["link"]==0, "launcher or link error")
        if result.returncode:
            print("Flagged attempt retained for inspection", row["run"],flush=True)


if __name__=='__main__':
    main()
