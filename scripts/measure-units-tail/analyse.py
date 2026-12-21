import json,sys,glob,os
def clip(a,b,lo,hi): return max(0,min(b,hi)-max(a,lo))
def graph(g):
    W=g['workers']; ev=g['events']
    scans=sorted({e[1] for e in ev if e[0]=='c'})
    fin={e[1]:e[2] for e in ev if e[0]=='f'}
    wall=max([e[2] for e in ev if e[0]=='f']+[0])
    if not scans or wall==0: return None
    sf=[fin[s] for s in scans if s in fin]
    se=max(sf); s0=min(sf)
    idle=[(e[2],e[3]) for e in ev if e[0]=='i']
    units=sum(1 for e in ev if e[0]=='c' and e[3]!=2**128-1)
    busy={}
    for e in ev:
        if e[0]=='b' and e[1] in scans: busy[e[1]]=busy.get(e[1],0)+e[3]-e[2]
    allbusy=sum(e[3]-e[2] for e in ev if e[0]=='b')
    # last unit claim
    lastclaim=max(e[2] for e in ev if e[0]=='c' and e[3]!=2**128-1)
    return dict(W=W,wall=wall,scan_end=se,first_scan_end=s0,scans=len(scans),units=units,
        idle_all=sum(clip(a,b,0,wall) for a,b in idle),
        idle_scan=sum(clip(a,b,0,se) for a,b in idle),
        idle_tail=sum(clip(a,b,s0,se) for a,b in idle),
        idle_after_lastclaim=sum(clip(a,b,lastclaim,se) for a,b in idle),
        lastclaim=lastclaim,
        busy_max=max(busy.values()) if busy else 0, busy_mean=sum(busy.values())/max(1,len(busy)), allbusy=allbusy)
d=sys.argv[1]
rows=[]
for f in sorted(glob.glob(d+'/*.tl')):
    q=os.path.basename(f)[:-3]
    gs=[graph(json.loads(l)) for l in open(f)]
    gs=[g for g in gs if g]
    if not gs: continue
    # use the largest graph by wall
    for i,g in enumerate(gs):
        rows.append((q+('' if len(gs)==1 else f'#{i}'),g))
tot=dict(cap=0,idle=0,tail=0,scancap=0,lc=0,wall=0)
print(f"{'q':8}{'wall_ms':>9}{'scanend':>9}{'tail_ms':>8}{'scans':>6}{'u/scan':>7}{'idle%wall':>10}{'idle%scan':>10}{'tail_idle%scan':>15}{'after_last_claim%':>18}{'busy max/mean':>14}")
for q,g in sorted(rows,key=lambda r:-r[1]['wall']):
    W=g['W']; se=g['scan_end']
    print(f"{q:8}{g['wall']/1e3:9.0f}{se/1e3:9.0f}{(se-g['first_scan_end'])/1e3:8.0f}{g['scans']:6}{g['units']/g['scans']:7.1f}{100*g['idle_all']/(W*g['wall']):10.1f}{100*g['idle_scan']/(W*se):10.1f}{100*g['idle_tail']/(W*se):15.1f}{100*g['idle_after_lastclaim']/(W*se):18.1f}{g['busy_max']/max(1,g['busy_mean']):14.2f}")
    tot['cap']+=W*g['wall'];tot['idle']+=g['idle_all'];tot['scancap']+=W*se;tot['tail']+=g['idle_tail'];tot['wall']+=g['wall'];tot['lc']+=g['idle_after_lastclaim']
print(f"TOTAL wall {tot['wall']/1e6:.1f}s idle%wall {100*tot['idle']/tot['cap']:.1f} tail_idle%scan {100*tot['tail']/tot['scancap']:.1f} after_last_claim%scan {100*tot['lc']/tot['scancap']:.1f}")
