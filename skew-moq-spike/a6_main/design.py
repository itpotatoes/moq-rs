"""EXPLORATORY A6. Create the fixed design once, before UDP and media."""
import csv, json, hashlib, time
from pathlib import Path
from statistics import mean

OUT = Path('/home/yjlee/Skew_offsync/runs/a6_slowcut_20261214')
WORK = Path('/home/yjlee/build/moq-rs-a6cut')
CSV = Path('/home/yjlee/바탕화면/Skew/analysis_workspace/20261130_draco_tile_cost/impl/objects.csv')
CSV_HASH = '9457dc406af5092a8113a45c346206136711a3c45c101619b2cde6725b7c4a7b'
SEED, PHASE, SECONDS, CREDITS = 19, 0, 14, 16384
ARMS = ['W','T','AB','V','VB']
CYCLE = list(range(0,300,20))
LIMIT_US = 150000
PLAN = OUT/'plan.json'
RULE = 'Shortest zero-based prefix of G16 IDs reaching 30 percent mean per-frame share of occupied q10 payload. Face-connected grid prefix.'
DEFINITION = 'One persistent A5 tick stream. Separate subgroup and stream for every visual object. No A5 coarse track. Base is floor(payload/2), enhancement the rest.'
METRICS = dict(overload_pts_s=[3,9],full_pts_s=[0,14],gap_us=[-118000,77000],deadline_us=LIMIT_US,
    points=[0,55,100],score='Latest eligible viewed receipt minus anchor. Base required. Deadline per object from gen. No-deadline retains gap. Whole=100. Missing zero. All 420 scheduled, 180 in overload.',
    delays='Latest subscribed or viewed base receipt minus earliest visual generation for that subscription. Tick from own generation. L1 by horizon.',
    fast='Same mask for scoring. All subscribe T.',
    pairs=['V-T','VB-T','AB-T','VB-V','T-W','N3-N1'],spread='paired block mean min max, no significance testing')
LINK = dict(delay_us=10000,bucket_bytes=4096,receive_request=4194304,edge_s=[3,9],duration_s=SECONDS,
            start_allowance_us=5000000,viewer_drain_us=700000,publisher_drain_us=1000000)
TIER = {'tick':0,'pc.whole':0,**{f'pc.t{t}.{l}':1+2*t+k for t in range(16) for k,l in enumerate(['base','enh'])}}

def require(cond, reason):
    if not cond:
        raise ValueError(reason)

def digest(p):
    return hashlib.sha256(p.read_bytes()).hexdigest()

def sizes():
    require(digest(CSV)==CSV_HASH,'size table')
    rows = {f:{} for f in CYCLE}
    with CSV.open() as src:
        for row in csv.DictReader(src):
            f=int(row['frame'])
            if f not in rows or row['variant']!='q10' or row['partition'] not in ('G16','whole'):
                continue
            t=int(row['tile_id']) if row['partition']=='G16' else -1
            b,p=int(row['payload_bytes']),int(row['points'])
            require(-1<=t<16 and row['q']=='10' and t not in rows[f] and b>=2 and p>0,'q10 object')
            rows[f][t]=(b,p)
    key=json.loads(CSV.with_name('key_numbers.json').read_text())
    for part in ('whole','G16'):
        require(mean(sum(b for t,(b,p) in x.items() if (t==-1)==(part=='whole')) for x in rows.values())
                ==key[f'size|{part}|q10|F15|bytes'],'reference mean')
    require(all(sum(p for t,(b,p) in x.items() if t>=0)==x[-1][1] for x in rows.values()),'point coverage')
    return rows

def parts(row):
    yield 'pc.whole',-1,*row[-1]
    for t,(b,p) in sorted(row.items()):
        if t>=0:
            yield f'pc.t{t}.base',t,b//2,p
            yield f'pc.t{t}.enh',t,b-b//2,p

def choose(table):
    def shares(k,j):
        return [sum(v[j] for t,v in row.items() if 0<=t<k)/sum(v[j] for t,v in row.items() if t>=0) for row in table.values()]
    k=next(i for i in range(1,17) if mean(shares(i,0))>=.30)
    stats={}
    for j,name in enumerate(['bytes','points']):
        a=shares(k,j)
        ratio=sum(v[j] for r in table.values() for t,v in r.items() if 0<=t<k)/sum(v[j] for r in table.values() for t,v in r.items() if t>=0)
        stats[name]=dict(frame_mean=mean(a),pooled=ratio,minimum=min(a),maximum=max(a))
        require(min(a)>0,'empty mask')
    require(all(.25<=stats['bytes'][x]<=.40 for x in ['frame_mean','pooled']),'byte share')
    return list(range(k)),stats

def tick_bytes(j):
    return ((j+1)*8000//90 - j*8000//90)*2

def design():
    tab=sizes()
    view,shares=choose(tab)
    present={name for r in tab.values() for name,*_ in parts(r)}
    tracks={}
    for a in ARMS:
        tracks[a]=['tick']+[s for s,id in TIER.items() if s in present and
            ((a=='W' and id==0) or (a!='W' and id>0 and (not a.startswith('V') or (id-1)//2 in view)
                and (not a.endswith('B') or s.endswith('.base'))))]
    tick_Bps=sum(tick_bytes(j)+32 for j in range(90))
    rates={}
    for a,names in tracks.items():
        frames=[sum(b+32 for s,t,b,p in parts(r) if s in names) for r in tab.values()]
        rates[a]=dict(visual_Bps=sum(frames)*2,max_visual_frame_B=max(frames),app_Bps=sum(frames)*2+tick_Bps)
    low=((rates['VB']['app_Bps']*40+299999)//300000)*100000
    high=max(16,(10*max(x['app_Bps'] for x in rates.values())+999999)//1000000)*1000000
    for r in rates.values():
        r['load']=8*r['app_Bps']/low
    rows=[]
    for b in range(4):
        order=ARMS[b:]+ARMS[:b]
        for n in ([1,3] if b%2==0 else [3,1]):
            for a in order if n==1 else reversed(order):
                rows.append(dict(run=f'b{b+1}_{a.lower()}{n}',cc='cubic',block=b+1,arm=a,n=n,seed=SEED))
    peak=max(r['max_visual_frame_B'] for r in rates.values())
    return dict(label='EXPLORATORY A6 slowcut',sha256=CSV_HASH,seed=SEED,phase=PHASE,cycle=CYCLE,rule=RULE,
        view=view,shares=shares,tracks=tracks,tiers=TIER,workload=DEFINITION,tick_Bps=tick_Bps,rates=rates,
        link=dict(**LINK,low_bps=low,high_bps=high,queue_bytes=low//160),order=rows,metrics=METRICS,
        high_burst=dict(count=(peak+1099)//1100,udp_B=1200,repeat=30,interval='1/30 s'),
        limits=CREDITS,relay='cubic moqt-v2',clients='bbr',controls=False,gate=rates['T']['load']>1,
        retry='No reruns. Stop on proxy or launch failure. Retain strict failures separately and inventory validated receipts by horizon.')

def locked():
    doc=json.loads(PLAN.read_text())
    require(doc==design() and doc['gate'],'arithmetic gate')
    return doc

if __name__=='__main__':
    d=design()
    with PLAN.open('x') as out:
        json.dump(d,out,sort_keys=True,indent=2)
        out.write('\n')
    print(digest(PLAN),d['view'],d['shares'],d['rates'],d['link'],d['high_burst'])
    locked()
