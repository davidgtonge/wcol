"""rnd10.py SEED N BASE NEW: groups by an id and texts, cut by a LIMIT: answers of both and DuckDB's, whose ties are broken by the result's columns too."""
import random,subprocess,json,sys,re,collections,os
from concurrent.futures import ThreadPoolExecutor
seed,N,BASE,NEW=int(sys.argv[1]),int(sys.argv[2]),sys.argv[3],sys.argv[4]
R=random.Random(seed); c=R.choice
# FOCUS=1: nearly all shapes that groups are found first for; SMALL=1: 24 to 97 MiB, one or two threads; DUCK names the duckdb to ask
SMALL,DUCK,FOCUS=os.environ.get('SMALL'),os.environ.get('DUCK','duckdb'),os.environ.get('FOCUS')
MEMS,THREADS=([m<<20 for m in(24,32,40,48,64,80,97)],[1,2]) if SMALL else ([2<<30,2<<30,300<<20,100<<20],[2,4])
def query():
    C=c('cccrsdd'); a,b=c([('c','o'),('o','c'),('x','y'),(C,'o')]); nat=R.random()<.5
    gs=[f'{a}.name',f'{a}.addr',f'{a}.seg',f'{a}.bal',f'{a}.f',f'{a}.nat']+(['n.nname']*2 if nat else [])
    keys=[f'{a}.id']*(R.random()<.94)+R.sample(sorted(set(gs)),c([1,2,2,3])); R.shuffle(keys)
    if FOCUS: keys=sorted({f'{a}.id',c([f'{a}.name',f'{a}.addr',f'{a}.seg']),*keys},key=lambda _:R.random())
    if not keys: keys=[f'{a}.name']
    A=[f'SUM({b}.v)',f'SUM({b}.w)',f'SUM({b}.x)',f'SUM({b}.y)',f'SUM({b}.d)','COUNT(*)',f'COUNT({b}.w)',f'MIN({b}.w)',f'MAX({b}.day)',f'MIN({b}.t)',f'SUM({b}.v * 2)',f'AVG({b}.v)',f'SUM({b}.y * (1 - {b}.v))',f'COUNT(DISTINCT {b}.v)']
    aggs=[c(A[:11]*8+A) for _ in range(c([1,1,2,3]))]
    items=[(k,c([None,None,None,None,None,f'g{i}',f'g{i}',c(['name','id','s0','v'])])) for i,k in enumerate(keys) if R.random()<.9]+[(g,c([f's{i}',f's{i}',f's{i}',None,None,c(['v','w','name','s0'])])) for i,g in enumerate(aggs)]
    seen=[]; items=[(e,None if al in seen else seen.append(al) or al) for e,al in items] # an alias once: WCOL takes the first of two, DuckDB the last
    mode=R.random()
    if mode<.75 or FOCUS: items.sort(key=lambda it:it[0]!=f'{a}.id')
    elif mode<.9: R.shuffle(items)
    if not items: items=[(aggs[0],'s0')]
    o=[]
    for _ in range(c([1,1,1,2,2,3])):
        g=c(aggs); r=R.random(); named=[al for e,al in items if al and e==g]
        e=(c(named) if named and r<.35 else str([e for e,_ in items].index(g)+1) if r<.5 and g in [e for e,_ in items] else f'{g} + 1' if r<.57 and 'day' not in g and '.t' not in g else f'-{g}' if r<.62 and 'day' not in g and '.t' not in g else f'{a}.id' if r<.72 else c(keys) if r<.74 and not FOCUS else g)
        o.append(e+c([' DESC',' DESC','',' DESC NULLS FIRST',' NULLS FIRST',' ASC NULLS LAST']))
    w=[]
    if R.random()<.7: w+=[c([f'{b}.v < 3',f'{b}.t = \'k1\'',f"{b}.day < DATE '2021-03-01'",f'{b}.w IS NULL OR {b}.w > 0',f'{b}.x > 10'])]
    if R.random()<.08 and not FOCUS: w+=[c([f'{a}.bal > 0',f"{a}.name LIKE '%7'",f'{a}.id > 100'])]
    if R.random()<.04: w+=[f'{b}.v > 99']
    kind='JOIN' if FOCUS else c(['JOIN']*22+['LEFT JOIN','RIGHT JOIN','FULL JOIN']); on=f'{a}.id = {b}.oid'
    if R.random()<.05: on=f'{a}.id IS NOT DISTINCT FROM {b}.oid'
    o0='FROM '+(f'{C} AS {a} {kind} o AS {b} ON {on}' if R.random()<.6 or kind!='JOIN' else f'o AS {b} JOIN {C} AS {a} ON {on}')+(f' JOIN n ON {a}.nat = n.nid' if nat else '')
    if kind=='JOIN' and R.random()<.3: o0=f'FROM {C} AS {a}, o AS {b}'+(', n' if nat else ''); w=[on]+([f'{a}.nat = n.nid'] if nat else [])+w
    hv=c(['']*25+[f' HAVING {aggs[0]} IS NOT NULL',' HAVING COUNT(*) > 2'])
    if FOCUS: hv=''
    lim=f' LIMIT {c([1,3,20,20,100,1000,20 if FOCUS else 5000,0])}'+c(['','','',f' OFFSET {c([1,7,50])}'])
    sel=('DISTINCT ' if R.random()<.04 and not FOCUS else '')+', '.join(e+(f' AS {al}' if al else '') for e,al in items)
    gb=', '.join(str([e for e,_ in items].index(k)+1) if R.random()<.15 and k in [e for e,_ in items] else k for k in keys)
    head=f"SELECT {sel} {o0}{' WHERE '+' AND '.join(f'({x})' if ' OR ' in x else x for x in w) if w else ''} GROUP BY {gb}{hv} ORDER BY {', '.join(o)}"
    ties=', '.join(str(i+1)+' ASC NULLS LAST' for i in range(len(items)))
    return head+lim, head+', '+ties+lim
VAR=['','','_']
def src(v): return [x for t in 'crsdno' for x in ('--source',f't/'.join([f'{t}=','']) +(f'{t}_0.parquet,t/{t}_1.parquet' if v and t!='n' else f'{t}.parquet'))]
def duck(q):
    v=''.join(f"CREATE VIEW {t} AS FROM 't/{t}.parquet';" for t in 'crsdno')
    r=subprocess.run(['perl','-e','alarm 60; exec @ARGV',DUCK,'-json','-c',"SET threads=2;SET memory_limit='2GB';SET max_temp_directory_size='300MB';"+v+q],capture_output=True,text=True)
    if r.returncode: return 'ERR '+r.stderr.strip()[:200]
    return [[y for _,y in x] for x in json.loads(r.stdout.strip() or '[]',object_pairs_hook=lambda p:p)] if r.stdout.strip() not in('','[{]') else []
def ours(b,q,v,mem,th):
    r=subprocess.run([b,*src(v),'--threads',str(th),'--memory',str(mem),'--row-cap','0',q],capture_output=True,text=True,timeout=90)
    return (json.loads(r.stdout)['rows'] if r.returncode==0 else 'ERR '+r.stderr.strip()[-160:]),(re.findall(r'(\d+) tasks',r.stderr) or ['?'])[-1]
def near(a,b,tol):
    if a==b: return True
    try: return abs(float(a)-float(b))<=tol*max(1,abs(float(a)))
    except (TypeError,ValueError): return str(a).removesuffix(' 00:00:00')==str(b).removesuffix(' 00:00:00')
def same(a,b,tol=1e-9): return isinstance(a,list) and isinstance(b,list) and len(a)==len(b) and all(len(x)==len(y) and all(near(p,q,tol) for p,q in zip(x,y)) for x,y in zip(a,b))
def one(j):
    q,t,v,mem,th=j; d=duck(t); (m,tm),(f,tf)=ours(BASE,q,v,mem,th),ours(NEW,q,v,mem,th)
    return j,d,m,f,tm!=tf
if __name__=='__main__':
    C=collections.Counter(); J=[(*query(),c(VAR),c(MEMS),c(THREADS)) for _ in range(N)]
    with ThreadPoolExecutor(int(os.environ.get('W','3'))) as e:
        for i,(j,d,m,f,used) in enumerate(e.map(one,J)):
            E=lambda x:isinstance(x,str)
            st='both refuse' if E(m) and E(f) else 'NEWLY REFUSED' if E(f) else 'newly answered' if E(m) else 'ok' if same(m,f) and same(d,f) else 'as base, not duck' if same(m,f) else 'AS DUCK, NOT BASE' if same(d,f) else 'WRONG'
            C[st]+=1; C['used' if used else 'not used']+=1
            if E(m): C['refusal: '+re.sub(r'[0-9]+','N',m)[-70:]]+=1
            if used: C[f'used, {st}']+=1
            if st.isupper() or st in('newly answered',) or (st=='as base, not duck' and C[st]<40): print(f'[{i}] {st} used={used} files={j[2] or 1} mem={j[3]>>20} th={j[4]} {j[0]}\n   duck {str(d)[:220]}\n   base {str(m)[:220]}\n   new  {str(f)[:220]}',flush=True)
    print(dict(C))
