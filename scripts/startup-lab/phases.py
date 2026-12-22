# phases.py <bin> <rounds> [extra args]: the median time of each mark from launch, and faults so far
import subprocess,sys,time,os,statistics as st,resource
sys.path.insert(0,"/work/startup")
b,data,rounds,extra=sys.argv[1],sys.argv[2],int(sys.argv[3]),sys.argv[4:]
cases=[("500k count","500k","SELECT COUNT(*) FROM hits"),
("500k limit10 5col","500k","SELECT WatchID, EventTime, UserID, RegionID, SearchPhrase FROM hits LIMIT 10"),
("500k limit10 2col","500k","SELECT UserID, URL FROM hits LIMIT 10"),
("500k filter count","500k","SELECT COUNT(*) FROM hits WHERE AdvEngineID <> 0"),
("500k group","500k","SELECT RegionID, COUNT(*) AS c FROM hits GROUP BY RegionID ORDER BY c DESC LIMIT 10"),
("small limit10 *","small","SELECT * FROM hits LIMIT 10"),
("full count","hits","SELECT COUNT(*) FROM hits")]
order=["main","args","thp","body","footer_read","footer_parsed","planned","prepared","task_opening","task_opened","threads_started","last_opened","first_ended","task_ended","all_ended","joined","json","written","freed","exit"]
print("%-18s"%"phase end, ms",*["%9s"%o[:9] for o in order])
for name,f,sql in cases:
    runs=[]; fl=[]
    for _ in range(rounds):
        t0=time.monotonic()*1e3
        p=subprocess.run([b,f"{data}/{f}.parquet",sql]+extra,stdout=subprocess.DEVNULL,stderr=subprocess.PIPE,env={**os.environ,"LAUNCHED_MS":"%.6f"%t0})
        end=time.monotonic()*1e3-t0
        m={}; g={}
        for l in p.stderr.decode().splitlines():
            if not l.startswith("MARK"): continue
            _,k,t,x=l.split(); t=float(t)
            if k=="task_opened": m["last_opened"]=t; g["last_opened"]=int(x)
            if k=="task_ended": m.setdefault("first_ended",t); g.setdefault("first_ended",int(x))
            if k=="task_ended" or k not in m: m[k]=t; g[k]=int(x)
        m["exit"]=end; runs.append(m); fl.append(g)
    med=lambda k:st.median([r[k] for r in runs]) if all(k in r for r in runs) else None
    low=lambda k:min([r[k] for r in runs]) if all(k in r for r in runs) else None
    print("%-18s"%name,*["%9.2f"%med(k) if med(k) is not None else "%9s"%"-" for k in order])
    print("%-18s"%"  min",*["%9.2f"%low(k) if low(k) is not None else "%9s"%"-" for k in order])
    print("%-18s"%"  faults",*["%9d"%st.median([g[k] for g in fl]) if all(k in g for g in fl) else "%9s"%"-" for k in order])
