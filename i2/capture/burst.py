"""Q14. One concurrent wave between drains, including terminal fan-in.

Charge the maximum complete frame of each native producer. Repeated waves
without drain, extraordinary errors and arbitrary poll retries use the loss
path. This is a workload calculation, never a production admission test.
"""
from math import ceil
from functools import lru_cache
from pathlib import Path
import json
from i1.common import require
from i1.records import CAP
from i2 import schema as c


@lru_cache(maxsize=1)
def templates():
    forms = Path(__file__).resolve().parents[2]/"moq-transport/src/i1/queue.json"
    return json.loads(forms.read_bytes())


def field_size(form, x):
    if type(form) is int:
        if type(x) is not int or not 0 <= x < 1 << (form*8):
            raise ValueError
        return form
    if type(form) is not type(x):
        raise ValueError
    if type(form) is bool:
        return 1
    if type(form) is dict and form.keys() == x.keys():
        return sum(field_size(v, x[k]) for k, v in form.items())
    if type(form) is list and len(form) == len(x):
        return sum(field_size(v, y) for v, y in zip(form, x))
    if type(form) is str and form.startswith("$") and len(x.encode()) <= int(form[1:]):
        return 1+len(x.encode())
    if type(form) is str and form.startswith("#") and len(x)%2 == 0 and len(x)//2 <= int(form[1:]) and all(
            b in "0123456789abcdef" for b in x):
        return 2+len(x)//2
    if form != x or isinstance(form, (dict, list)):
        raise ValueError
    return 0


def packed_size(seq, kind, fields, raw):
    """Mirror queue::frame plus the verbatim fallback in State::put."""
    if seq <= 0xffffffff:
        for name, form in templates():
            if kind == name:
                try:
                    return min(raw, 16+field_size(form, fields))
                except ValueError:
                    pass
    return raw


def census(role, width):
    if role == "launcher":
        # All 45 s of supervisor samples plus eight lifecycle rows per actor.
        return {"safety": (9*450, width), "shutdown": (9*8, width)}
    if role == "proxy":
        # W6 compact shards use <=256 B per row (link/verify.py).
        # Charge both propagation queues, each packet's input/debit/send,
        # one timer and one interruption, then edges and terminal markers.
        return {"datagrams": (2*16384*3, 256), "timer_and_interrupt": (2*16384*2, 256),
                "edges_and_close": (32, 256)}
    relay = role == "relay"
    sessions = 4 if relay else 1
    sending = 3 if relay else int(role == "shared")
    viewers = int(role.startswith("v"))
    incoming = 13077*(relay or viewers)+3*relay
    # Fixed-width byte ceilings from queue.json. 16 B envelope, up to
    # 11 B session fields. Charge both full rings and a pending snapshot.
    streams = sending*11817+viewers
    jobs = sending*(11816+1260)+viewers*420
    names = 3360*(role == "v0")+sessions*34
    return {
        "i2_branches": (sessions*ceil(32768/6), 429),
        "i2_pending": (sessions*ceil(13496/10), 437),
        "i2_tail": (sessions*ceil(32768/6), 410),
        "i2_counters": (sessions, width), "i2_stats": (sessions, width),
        "writer_interval": (sessions, width), "i2_disposal": (sessions, width),
        "sub_charge": (11816*relay, 73), "sub_fence": (3360*relay, 66),
        "sub_task": (sessions*(16384+c.Definitions().tasks_per_session), 38),
        "writer_charge": (sending*11816, 47),
        "poll_totals": (jobs, 149),
        "sub_poll_span": (streams, 99),
        # Per stream take the larger of finish + stopped vs reset + cancel.
        "terminal": (streams, max(40+76, 70+48)),
        "sub_permission": (11816*relay, 56),
        "abandon": (jobs, 45),
        "read_terminal": (incoming, 41+35+79),
        # read_chunk returns None on EOF and carries a reset code on
        # withdrawal/drain. A local abort has no additional read return.
        "input_span": (incoming, 60),
        "sub_reset": (11816*(role == "v0"), 39),
        "sub_wait": (160*relay, 64),
        "retire": (names, 29*3+30),
        "sub_tombstone": (3360*(role == "v0"), 71),
        # SUB and persistent v0 are mutually exclusive. Take the greater
        # gate workload and still charge the SUB rows above.
        "Charge": (relay*3*(11816+160), 166),
        "socket": (sessions*(452+4), width),
        # One live transition of every layer, both directions of an eight
        # name change, 16 control stages per change, 64 tasks per session
        # (start/end), plus the role fences, stops, summaries and shutdown.
        "generation_and_decision": (sessions*32*2, width),
        "admit_and_open": (sessions*32*2, width),
        "poll_and_permission": (sessions*32*2, width),
        "receive_and_validate": (sessions*32*2, width),
        "control": (16*16, width),
        "owners": (sessions*64*2, width),
        "shutdown": (sessions*64+32, width),
    }


def bounded(width=1792, slots=32768, *, occupied_slots=0):
    results = {}
    for role, cap in CAP.items():
        producers = census(role, width)
        size = sum(count*cost for count, cost in producers.values())
        # Multi-row categories have at most four records per instance.
        rows = sum(n*{"terminal": 2, "read_terminal": 3, "retire": 4}.get(k, 1)
                   for k, (n, _) in producers.items())
        require(type(occupied_slots) is int and occupied_slots >= 0, "carry-in")
        peak = occupied_slots + ceil(size/width)
        require(peak <= slots and rows <= cap, "bounded simultaneous burst")
        results[role] = dict(rows=rows, peak=peak, margin_slots=slots-peak,
                             carry_in=occupied_slots, queued_B=size, margin_B=(slots-occupied_slots)*width-size, producers=producers)
    return results
