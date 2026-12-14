"""Read-only fixture boundary. Pin the exact cases, order, header and width before mapping."""
import csv
import io

from i1.common import decode, digest, require
from i1.pins import FIX, verify

CSV = {
    "progression": (16, "case,slot,local,missing,advance,final_if_rest_pass"),
    "boundary": (6, "case,in_B,drop_B,out_B,post_B,rx_B,queued_B,socket_drop_B,sealed,active_residual_B,result"),
    "proxy": (10, "case,rate,credit_B,head_B,edge,prop,requested,return,service,eligible,wake,kind,lag,result"),
    "pressure": (7, "case,offered,accepted,transmitted,retry_ranges,ack_ranges,reset,fin_only,history,writer,unsent,retry,pending"),
    "dispositions": (51, "case,try,release,signals,verdict,relaunch,focus_L1,gate"),
    "windows": (8, "case,valid,pending,cc,conn,stream,queue,service_B,n,run,blocks,pressure,proxy,transport"),
    "schedule": (10, "i,phase,source_frame,g_rel_us,anchor_j,event,anchor_app_B,tick_triplet_app_B,tile0_points,tile0_payload_B,tile0_base_app_B,tile0_enh_app_B,latest_possible_report,post_warm"),
    "pictures": (35, "case,i,occupied,truth,selected,receipts,N,empty,warm,P,F,A,gap,on,sync,full_on,received,matched,drain_received,drain_matched,duplicates"),
    "ticks": (15, "case,j,pts_us,event,app_B,receipt_rel_us,planned,timely,received,drain_received,age_obs,age_drain,duplicates"),
    "decisions": (19, "case,v,i,occupied,reports,winner,reason,ordered_selection,duplicate_reports"),
    "gate": (24, "case,i,selected,freeze,anchor,visual,cancel,open_ready,write_ready,result,earliest_admit,opens,positive"),
    "ages": (8, "case,j,i,gen,read,commit,freeze,activation,lag,first_due,miss,frames,freeze_age,activation_age"),
}
JSON = {"aggregates": {"picture_sets": 5, "tick_sets": 2},
        "replay": {"snapshot_cases": 5, "clone_cases": 4, "terminal_cases": 17}}


def check_csv(name, raw):
    count, header = CSV[name]
    fields = header.split(",")
    rows = list(csv.reader(io.StringIO(raw.decode()), strict=True))
    require(rows and rows[0] == fields, "CSV header")
    require(len(rows) == count+1 and all(len(r) == len(fields) for r in rows), "CSV shape")
    require(len({r[0] for r in rows[1:]}) == count, "duplicate case")
    require(digest(raw) == verify()["fixtures"][name+".csv"], "fixture inventory")
    return [dict(zip(fields, row, strict=True)) for row in rows[1:]]


def csv_rows(name):
    return check_csv(name, (FIX/(name+".csv")).read_bytes())


def json_cases(name):
    raw = (FIX/(name+".json")).read_bytes()
    obj = decode(raw)
    require(set(obj) == set(JSON[name]) and all(type(obj[k]) is list and len(obj[k]) == n
            for k, n in JSON[name].items()), "JSON shape")
    require(digest(raw) == verify()["fixtures"][name+".json"], "fixture inventory")
    return obj


def cell(x):
    return {None: "-", "unknown": "?"}.get(x, str(x))


def compare(row, result, inputs):
    actual = {k: cell(v) for k, v in result.items()}
    expected = {k: v for k, v in row.items() if k not in inputs}
    if expected != actual:
        raise AssertionError((row.get("case", row.get("i")), expected, actual))
    return len(actual)
