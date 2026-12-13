"""Exclusive UDP-only gate. No retries, no MoQ. Nonblocking independent endpoints."""
import json
import os
import socket
import struct
import subprocess
import sys
import time
import traceback

from design import PLAN, locked
from link import BIN, OUT, WORK, HIGH, LOW, DELAY, BUCKET, LIMIT, config, command, now, require, save, sha, verify

ROOT = OUT/'qualification_pinned'
ADDR = '127.0.0.1'
RELAY, VIEWER, PROXY = 47810,47811,47812
WINDOWS = [(200_000,2_200_000,HIGH),(2_500_000,4_500_000,LOW),(4_900_000,6_900_000,HIGH)]
PEAK = locked()['high_burst']
STAGES = {
    'latency': (LOW,[],1_500_000,[(i*25_000,i%2,96) for i in range(60)]),
    'saturation': (HIGH,[[2_300_000,LOW],[4_700_000,HIGH]],7_000_000,
                   [(i*100,0,1200) for i in range(70000)]),
    'burst': (LOW,[[500_000,HIGH]],650_000,[(0,0,BUCKET),(60_000,0,BUCKET)] +
              [(480_000,0,1000) for i in range(192)]),
    'high_peak': (HIGH,[],1_150_000,[(j*1_000_000//30,0,PEAK['udp_B'])
                  for j in range(PEAK['repeat']) for _ in range(PEAK['count'])])
}


def generator(t0,duration,plan,f):
    socks = [socket.socket(socket.AF_INET,socket.SOCK_DGRAM) for _ in range(2)]
    tx, rx = [], []
    try:
        for sock,port in zip(socks,[RELAY,VIEWER]):
            sock.setsockopt(socket.SOL_SOCKET,socket.SO_RCVBUF,4194304)
            require(sock.getsockopt(socket.SOL_SOCKET,socket.SO_RCVBUF)==8388608,'endpoint buffer')
            sock.bind((ADDR,port))
            sock.setblocking(False)
        index = 0
        while now() < t0 + duration + 160_000:
            if now()<t0-5000:
                time.sleep(.001)
                continue
            while index<len(plan) and now() >= t0 + plan[index][0]:
                _,side,size=plan[index]
                payload=struct.pack('<Q',index)+bytes(size-8)
                start=now()
                require(socks[side].sendto(payload,(ADDR,PROXY))==size,'short send')
                tx.append((index,side,size,start))
                index+=1
            for side,sock in enumerate(socks):
                try:
                    data,src = sock.recvfrom(65536)
                except BlockingIOError:
                    continue
                at=now()
                require(src==(ADDR,PROXY),'unexpected source')
                seq=struct.unpack('<Q',data[:8])[0]
                require(seq<len(tx) and side!=tx[seq][1] and len(data)==tx[seq][2],'misdelivery')
                rx.append((seq,1-side,len(data),at))
    finally:
        for sock in socks:
            sock.close()
        save(f/'endpoints.json',dict(tx=tx,rx=rx))
    require(len(tx)==len(plan),'short load')
    return tx,rx


def stage(name):
    d=ROOT/name
    d.mkdir()
    initial,steps,duration,plan=STAGES[name]
    t0=now()+400_000
    cfg=config(t0,RELAY,PROXY,VIEWER,initial,steps)
    cmd=command(d,cfg)
    save(d/'schedule.json',steps)
    save(d/'manifest.json',dict(config=cfg,argv=cmd,stage=name,load=os.getloadavg()))
    with (d/'emulator.log').open('xb') as log:
        proc=subprocess.Popen(cmd,stdout=log,stderr=subprocess.STDOUT,cwd=d)
        try:
            while not (d/'link.ready').exists():
                require(proc.poll() is None and now()<t0,'start')
                time.sleep(.001)
            tx,rx=generator(t0,duration,plan,d)
        finally:
            proc.terminate()
            try:
                proc.wait(timeout=3)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait()
                raise
    require(proc.returncode==0,'emulator exit')
    result,events=verify(d,cfg)
    require(len(events)==len(tx),'socket ingress loss')
    for side in range(2):
        source=[s for s in tx if s[1]==side]
        got=[s for s in rx if s[1]==side]
        journal=[e for e in events if e['down']==(side==0)]
        require(len(journal)==len(source),'direction')
        retained=[p[0] for p,e in zip(source,journal) if not e['dropped']]
        require([p[0] for p in got]==retained,'socket egress loss or reordering')
        if name=='latency':
            delays=[p[3]-tx[p[0]][3] for p in got]
            require(len(delays)==30 and all(abs(x-DELAY)<=1000 for x in delays),'delay tolerance')
            result['up' if side else 'down']['endpoint_delay_us'] = delays
    if name=='saturation':
        result['rate_windows']=[]
        for start,stop,target in WINDOWS:
            rate=sum(n for _,_,n,t in rx if start<=t-t0<stop)*8_000_000/(stop-start)
            rel=100*(rate/target-1)
            require(abs(rel)<=3,'delivered rate')
            result['rate_windows'].append(dict(start=start,stop=stop,rate=rate,target=target,error_pct=rel))
        require(all(e['backlog']>0 for e in result['edges']) and result['down']['queue_dropped_datagrams']>0,
                'edge saturation')
    elif name=='burst':
        edge=result['edges'][0]
        require(result['down']['max_queue_bytes']==LIMIT and result['down']['queue_dropped_datagrams']>0,
                'burst byte boundary')
        require(events[-1]['received_us'] < t0+edge['offset_us'] and edge['backlog']>0 and
                edge['first_service_us']<=20000 and result['down']['max_datagram']==BUCKET,
                'unverified preload')
    elif name=='high_peak':
        require(result['down']['queue_dropped_datagrams']>0 and len(rx)>0,'peak pressure')
        result['peak_profile']=PEAK
    save(d/'checks.json',result)
    print(name, result,flush=True)
    return result


def main():
    ROOT.mkdir()
    start=now()
    pin=dict(plan=sha(PLAN),head=subprocess.check_output(['git','rev-parse','HEAD'],cwd=WORK,text=True).strip(),
             binary=sha(BIN/'a5_ratecap'), source=sha(OUT/'harness/main/link.py'), generator=sha(OUT/'harness/main/qualify.py'))
    save(ROOT/'protocol.json',dict(pin=pin,start=start,command=[sys.executable,*sys.argv],windows=WINDOWS,
        rate_tolerance_pct=3,delay_tolerance_us=1000,busy_gap_us=20000,
        patterns={name:[rate,steps,span,len(plan)] for name,(rate,steps,span,plan) in STAGES.items()}))
    results={}
    try:
        for name in STAGES:
            results[name]=stage(name)
    except Exception:
        save(ROOT/'verdict.json',dict(passed=False,results=results,error=traceback.format_exc(),wall_us=now()-start))
        raise
    save(ROOT/'verdict.json',dict(passed=True,results=results,pin=pin,wall_us=now()-start))


if __name__=='__main__':
    main()
