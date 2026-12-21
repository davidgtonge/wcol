import json,sys,glob,os
def norm(v):
    if isinstance(v,float): return float(f"{v:.9g}")
    return v
def load(p):
    d=json.load(open(p)); rows=[tuple(norm(x) for x in r) for r in d.get('rows',[])]
    return d.get('columns'), sorted(rows,key=repr)
a,b=sys.argv[1],sys.argv[2]; bad=0;n=0
for f in sorted(glob.glob(a+'/*.json')):
    g=os.path.join(b,os.path.basename(f))
    try: x=load(f); y=load(g)
    except Exception as e: print("ERR",f,e); bad+=1; continue
    n+=1
    if x!=y: print("DIFF",os.path.basename(f)); bad+=1
print(f"{n} compared, {bad} differ")
