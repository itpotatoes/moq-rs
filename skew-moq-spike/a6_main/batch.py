"""Execute only the named inclusive range of the fixed order, once per folder."""
import json
import sys
import subprocess
from link import OUT, now, require, save

from design import locked
ROWS=locked()["order"]

def main():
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
            from link import verify
            verify(d,json.loads((d/"manifest.json").read_text())["emulator"])
            print("Flagged attempt retained for inspection", row["run"],flush=True)


if __name__=='__main__':
    main()
