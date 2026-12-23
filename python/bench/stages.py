import sys,time,wcol,polars as pl,pyarrow as pa
from statistics import median as med
F=sys.argv[1].split(','); C="UserID, EventTime, RegionID, ResolutionWidth"
def ask(s,**k): return wcol.query({'hits':F},s,**k)
def drain(a):
    n=b=0
    for x in pa.RecordBatchReader.from_stream(a): n+=x.num_rows; b+=1
    return n,b
S={
 'decode only (4 aggregates)':lambda t:drain(ask("SELECT SUM(UserID),MAX(EventTime),SUM(RegionID),SUM(ResolutionWidth) FROM hits",threads=t)),
 'filter that keeps nothing':lambda t:drain(ask(f"SELECT {C} FROM hits WHERE ResolutionWidth < -5 AND UserID=1",threads=t)),
 '1 column, batches':lambda t:drain(ask("SELECT RegionID FROM hits",threads=t)),
 '4 columns, batches':lambda t:drain(ask(f"SELECT {C} FROM hits",threads=t)),
 '4 columns, polars.DataFrame':lambda t:pl.DataFrame(ask(f"SELECT {C} FROM hits",threads=t)).height,
}
for t in (1,2,4):
    print('threads',t)
    for n,f in S.items():
        w=[];c=[]
        for _ in range(5):
            a=time.perf_counter();p=time.process_time();r=f(t);w.append(time.perf_counter()-a);c.append(time.process_time()-p)
        print(f"  {n:30} wall {1000*med(w):6.0f} cpu {1000*med(c):6.0f} ms  {r}")
s=pl.scan_parquet(F).select("UserID","EventTime","RegionID","ResolutionWidth")
w=[];c=[]
for _ in range(5):
    a=time.perf_counter();p=time.process_time();s.collect(engine='streaming');w.append(time.perf_counter()-a);c.append(time.process_time()-p)
print(f"polars streaming ({pl.thread_pool_size()} threads) wall {1000*med(w):.0f} cpu {1000*med(c):.0f}")
