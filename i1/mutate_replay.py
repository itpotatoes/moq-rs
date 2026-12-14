"""Replay-side mutations. A compiler error or a different test failure earns no kill."""
import os
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory

ROOT=Path(__file__).resolve().parents[1]

# File, precise substitution, and required failing regression.
EDITS={
    "read_credit":("checker","data[\"read\"] <= drain and first","at <= drain and first","P01"),
    "raw_bijection":("evidence","elif sender!=sid:","elif False:","P02"),
    "sender_join":("evidence","if sender is None:","if False:","P02"),
    "accepted_prefix":("evidence",'m.get("accepted",0)<n.objects[key]["app_B"]',"False","P02"),
    "fin_result":("evidence",'x["ok"] is True,"failed FIN"','True,"failed FIN"',"P02"),
    "encode_failure":("evidence",'require(x["encodable"] is True and stage in','require(True or stage in',"P02"),
    "peer_limit":("evidence",'x.get("peer_limit")==100',"True","P02"),
    "opener_fence":("evidence",'require(k not in self.fences and x["count"]', 'require(True or x["count"]',"P02"),
    "class_priority":("evidence",'x["wire"]==int(1<alias<66)',"True","P02"),
    "io_balance":("evidence","not any(t==tag for t,_ in n.live_tasks)","True","P02"),
    "lease_balance":("evidence","if self.tasks or self.leases:","if self.tasks:","P02"),
    "retire_before_lookup":("evidence","and not self.stages.get((tag,key[1]))","","P02"),
    "open_stage":("native","(tag,poll) in self.evidence.open_polls and ","","P02"),
    "report_order":("native",'require(record["sample_us"]','require(True or record["sample_us"]',"P02"),
    "generation":("evidence","if must and key not in self.generated:","if False:","P03"),
    "sampling":("evidence","if not set(range(n.ctx.t0_us,n.end,10000))","if False and not set(range(n.ctx.t0_us,n.end,10000))","P03"),
    "socket_inventory":("evidence","if tag not in self.socket:","if False:","P03"),
    "launcher_chain":("launch_audit",'launcher_chain=seal.get("chain")','launcher_chain=summary.get("launcher_chain")',"P04b"),
    "safety":("launch_audit",'for field in ("rss_B", "output_B"):', 'for field in ("output_B",):',"P04c"),
    "sync_order":("launch",'commits[0][4].get("synced",doc["at"])','doc["at"]',"P05"),
    "prerequisites":("checker","REQUIRED[slot] <= bits.keys()","True","P06"),
    "suffix_size":("reductions","and offset+offered <= size(j)","","P07"),
    "writer_coverage":("reductions",'row["claim"] &= row["continuous"]',"pass","P07"),
    "delayed_origin":("reductions","candidates and candidates.pop(0) <= stamp","True","P08"),
    "pending_cross":("accounting","self.crossing.append((seq, start, end, offset, accepted))","pass","P09"),
    "serial_poll":("reductions",'poll is None or kind in ("timer","interrupt","early")',"True","P10"),
    "reverse_id":("reductions",'("up",packet) not in arrivals',"True","reverse_identity_and_timer_independently"),
    "reverse_head":("reductions","+([reverse[0][1]] if reverse else [])","","reverse_identity_and_timer_independently"),
    "sealed_residual":("reductions",'complete and str(exc)=="unresolved"','False',"P12"),
    "settled_through":("records",'integer(s["through"]) >= settled',"True","P13"),
    "released_wait":("accounting","and key not in charged and expected","and expected","P14"),
    "latch":("native_gate",'n.faults.append(("relay",ident,"join latch"))',"pass","P15_P16"),
    "commit_sequence":("native_gate","if seq in timeline[v]:","if False:","P15_P16"),
    "job_releases":("native_gate",'state.get("job_releases")==int(first is not None)',"True","P15_P16"),
    "suppression":("native_gate",'n.faults.append(("relay",key,"suppression leak"))',"pass","P15_P16"),
    "shard_salvage":("records","            broken = True","            raise","broken_middle_shard_retains_later_fault"),
    "auxiliary":("records","integer(extra[k])>=v","integer(extra[k])>=0","enforced_mix_and_reserve"),
}
RUNNER="""import sys,unittest
sys.path.insert(0,'.')
from i1.test_fix import Review
s=unittest.defaultTestLoader.loadTestsFromNames(sys.argv[1:])
r=unittest.TextTestRunner(verbosity=2).run(s)
sys.exit(1 if r.failures and not r.errors else 0 if r.wasSuccessful() else 2)
"""


def run(dest,names):
    dest.mkdir(mode=0o700)
    failed=[]
    tests=sorted({s[3] for s in EDITS.values()})
    with TemporaryDirectory(dir=dest) as tmp:
        for name in ["clean",*names,"restore"]:
            cmd=["bwrap","--ro-bind","/","/","--dev","/dev","--proc","/proc",
                 "--unshare-net","--bind",tmp,tmp]
            target=tests
            if name in EDITS:
                module,old,new,test=EDITS[name]
                p=ROOT/"i1"/(module+".py")
                text=p.read_text()
                assert text.count(old)==1,name
                overlay=Path(tmp)/(name+".py")
                overlay.write_text(text.replace(old,new))
                cmd+=["--ro-bind",str(overlay),str(p)]
                target=[test]
            cmd+=[sys.executable,"-I","-B","-c",RUNNER]+["i1.test_fix.Review.test_"+t for t in target]
            log=dest/(name+".log")
            with log.open("xb") as out:
                code=subprocess.run(cmd,cwd=ROOT,env=dict(os.environ,TMPDIR=tmp),stdout=out,
                                    stderr=subprocess.STDOUT,timeout=90).returncode
            output=log.read_text()
            good=(code==1 and "FAIL: test_"+test+" " in output if name in EDITS else code==0 and "OK" in output)
            print(name,"ok" if good else "ERROR",test if name in EDITS else "",flush=True)
            if not good:
                failed.append(name)
    return bool(failed)


if __name__=="__main__":
    sys.exit(run(Path(sys.argv[1]).resolve(),sys.argv[2:] or list(EDITS)))
