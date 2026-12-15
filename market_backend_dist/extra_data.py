"""Global market snapshots and optional CSV/Vnstock sync support."""
import os,json,time,threading,csv,urllib.request
from pathlib import Path
from datetime import datetime,timezone
ROOT=Path(__file__).resolve().parent; STORE=ROOT/'custom_data'/'global_snapshots.json'; LOCK=threading.Lock(); CACHE=None
GLOBAL=('TOTAL','TOTAL2','TOTAL3','BTC.D','ETH.D','USDT.D','USDC.D')
def global_values(j):
    d=j['data'];total=float(d['total_market_cap']['usd']);p=d['market_cap_percentage']
    import math
    if not math.isfinite(total) or total<=0:raise ValueError('Invalid global market cap')
    out={'TOTAL':total}
    def share(k):
        try:v=float(p[k]);return v if 0<=v<=100 else None
        except (KeyError,ValueError,TypeError):return None
    b,e,u,c=map(share,('btc','eth','usdt','usdc'))
    for k,v in [('BTC.D',b),('ETH.D',e),('USDT.D',u),('USDC.D',c)]:
        if v is not None:out[k]=v
    if b is not None:out['TOTAL2']=total*(1-b/100)
    if b is not None and e is not None and b+e<=100:out['TOTAL3']=total*(1-(b+e)/100)
    t=int(d['updated_at'])*1000
    if t<=0 or t>time.time()*1000+300000:raise ValueError('Invalid observation time')
    return t,out

def fetch_global():
    key=os.getenv('DK_COINGECKO_DEMO_KEY','').strip();headers={'Accept':'application/json','User-Agent':'DK-Personal/1.0'}
    if key:headers['x-cg-demo-api-key']=key
    req=urllib.request.Request('https://api.coingecko.com/api/v3/global',headers=headers)
    with urllib.request.urlopen(req,timeout=12) as r:return json.loads(r.read(1_000_000))

def snapshots(symbol):
    global CACHE
    with LOCK:
        if CACHE is None or time.monotonic()-CACHE[0]>900:
            t,values=global_values(fetch_global());old=json.loads(STORE.read_text()) if STORE.exists() else {};day=t//86400000*86400000
            for k,v in values.items():
                points=old.setdefault(k,{});prev=points.get(str(day))
                if not prev or t>=prev[0]:points[str(day)]=[t,v]
                old[k]=dict(sorted(points.items(),key=lambda x:int(x[0]))[-6000:])
            STORE.parent.mkdir(exist_ok=True);tmp=STORE.with_suffix('.tmp');tmp.write_text(json.dumps(old,allow_nan=False));tmp.replace(STORE);CACHE=(time.monotonic(),old)
        return [(int(k),v[1]) for k,v in CACHE[1].get(symbol,{}).items()]
