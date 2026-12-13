"""Shared settings and independent timing checks for the local link."""
from collections import Counter
from hashlib import file_digest
import json
from pathlib import Path
import time

from design import OUT, WORK, locked
LOCK = locked()
BIN = WORK / 'target/release'
HIGH, LOW = LOCK['link']['high_bps'], LOCK['link']['low_bps']
DELAY, BUCKET, LIMIT = 10_000, 4096, LOW//160
SLOW_PORT = 47805
STEPS = [[3_000_000, LOW], [9_000_000, HIGH]]
SECONDS = 14


def now():
    return time.clock_gettime_ns(time.CLOCK_MONOTONIC)//1000


def sha(path):
    with path.open('rb') as f:
        return file_digest(f, 'sha256').hexdigest()


def save(path, o):
    with path.open("x") as f:
        json.dump(o, f, indent=2, sort_keys=True)
        f.write("\n")


def config(t0, relay, proxy, viewer, initial=HIGH, steps=STEPS):
    return dict(t0_us=t0, relay=relay, port=proxy, viewer=viewer, bps=initial,
                steps=steps, queue_bytes=LIMIT, bucket_bytes=BUCKET, delay_us=DELAY)


def command(d, cfg):
    return [str(BIN/'a5_ratecap'), '--output', str(d/'link.jsonl'),
            '--schedule', str(d/'schedule.json'),
            *(s for k,v in cfg.items() if k != 'steps' for s in ('--'+k.replace('_','-'),str(v)))]


def require(ok, reason):
    if not ok:
        raise ValueError(reason)


def read_rows(f):
    with f.open() as src:
        return [json.loads(line) for line in src]


def verify(d, cfg):
    """Recheck admission, FIFO service, actual sends, token envelope, gaps and counters."""
    down, up = read_rows(d/'link.jsonl')
    events = read_rows(d/'link.timing.jsonl')
    t0 = cfg['t0_us']
    steps = [(t0 + dt, rate) for dt, rate in cfg['steps']]
    require([(t, r) for t,_,r,_ in down['steps_planned_applied_bps_backlog']] == steps, 'schedule')
    result = {}
    for is_down, rec in [(True,down),(False,up)]:
        name = 'down' if is_down else 'up'
        require(rec['direction']==name and (rec['t0_us'],rec['delay_us'],rec['queue_bound'],
                rec['bucket_bytes'],rec['initial_bps'])==(t0,DELAY,LIMIT,BUCKET,cfg['bps']), 'config')
        require((rec['receive_requested'],rec['receive_readback'])==(4194304,8388608),'receive buffer')
        rows = [e for e in events if e['down'] is is_down]
        wire = [e for e in rows if not e['dropped']]
        dropped = [e for e in rows if e['dropped']]
        s = rec['stats']
        for kind,subset in [('in', rows),('out',wire),('queue_dropped',dropped)]:
            require((s[kind+'_datagrams'],s[kind+'_bytes'])==
                    (len(subset),sum(e['bytes'] for e in subset)), 'accounting')
        require(max((e['bytes'] for e in rows), default=0)==s['max_datagram'], 'maximum size')
        require(not is_down or s['max_datagram'] <= BUCKET, 'oversize')
        max_q = max_service_gap = max_actual_gap = 0
        prev_sent = prev_service = prev_rx = 0
        credit, rate, last = BUCKET*8_000_000, cfg['bps'], rec['start_us']
        bins = Counter()
        pending = list(steps)
        from collections import deque
        backlog = deque()
        live_bytes = 0
        for e in rows:
            rx, n, q = e['received_us'],e['bytes'],e['queue_before']
            require(prev_rx <= rx and 0<=q<=LIMIT, 'input order/queue')
            prev_rx = rx
            require(e['dropped']==(is_down and q+n>LIMIT), 'drop without byte overflow')
            service, sent = e['service_us'],e['sent_us']
            if is_down:
                # Equal integer microseconds can include several ingress and service events.
                while backlog and (backlog[0][0]<rx or (backlog[0][0]==rx and live_bytes>q)):
                    live_bytes -= backlog.popleft()[1]
                require(live_bytes==q,'FIFO replay')
                if not e['dropped']:
                    backlog.append((service,n))
                    live_bytes += n
            if e['dropped']:
                require(service is None and sent is None, 'sent drop')
                continue
            require(rx<=service and service>=prev_service and sent>=service+DELAY and
                    prev_sent<=sent<=rec['end_us'], 'FIFO or propagation delay')
            if is_down:
                max_q = max(max_q,q+n)
                max_service_gap = max(max_service_gap,service-max(prev_service,rx))
                max_actual_gap = max(max_actual_gap,sent-max(prev_sent,rx+DELAY))
                while pending and pending[0][0] <= service:
                    edge, new_rate = pending.pop(0)
                    credit = min(BUCKET*8_000_000,credit+(edge-last)*rate)
                    last,rate = edge,new_rate
                credit = min(BUCKET*8_000_000,credit+(service-last)*rate)-n*8_000_000
                require(credit>=0,'token deficit')
                last = service
            else:
                require(rx==service and not q,'uplink shaped')
            bins[str((sent-t0)//100_000)] += n
            prev_sent, prev_service = sent, service
        require(max_q == s['max_queue_bytes'] <= LIMIT and max_service_gap == s['max_busy_gap_us'],
                'queue or gap counters')
        require(bins==Counter(s['sent_bytes_per_100ms']),'100ms bins')
        require(max(max_service_gap,max_actual_gap)<=20_000,'backlogged service gap')
        result[name] = dict(**{k:v for k,v in s.items() if k!='sent_bytes_per_100ms'},
                            max_actual_gap_us=max_actual_gap)
    result['edges'] = []
    for edge,actual,rate,queued in down['steps_planned_applied_bps_backlog']:
        first = next((e for e in events if e['down'] and not e['dropped'] and e['service_us']>=edge),None)
        lag = first['service_us']-edge if first else None
        require(0<=actual-edge<=20_000 and (not queued or lag is not None and lag<=20_000),'edge gap')
        result['edges'].append(dict(offset_us=edge-t0,late_us=actual-edge,rate=rate,
                                    backlog=queued,first_service_us=lag))
    return result,events
