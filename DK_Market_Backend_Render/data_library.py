"""Cache-only source inventory and low-priority refresh of previously requested data."""
import hashlib, json, time, os, math
from pathlib import Path
import data_sources as ds
ATTEMPTS={}
CORE=('BTC_MARKETCAP','BTC_SUPPLY','BTC_MVRV','BTC_MARKETCAPREAL','BTC_REALIZEDPRICE','BTC_NUPL','BTC_MVRVZ','BTC_ISSUANCE_USD','BTC_PUELL','BTC_DIFFICULTY')
def path_for(symbol):return ds.SERIES_CACHE/(hashlib.sha256(symbol.encode()).hexdigest()[:24]+'.json')
def cached(symbol):
    try:
        j=json.loads(path_for(symbol).read_text(encoding='utf-8'))
        return j if isinstance(j,dict) and j.get('symbol')==symbol and isinstance(j.get('points' if j.get('kind')=='scalar' else 'rows'),list) else None
    except (OSError,ValueError):return None

def audit_points(data,frequency):
    if not data:return {'valid':False,'missingDays':None,'duplicates':0,'reason':'No cached observations'}
    try:
        ts=[r[0] if isinstance(r,(list,tuple)) else r['t'] for r in data]
        vals=[r[1] if isinstance(r,(list,tuple)) else r['c'] for r in data]
        if not all(isinstance(t,(int,float)) and math.isfinite(t) and int(t)==t for t in ts) or not all(isinstance(v,(int,float)) and math.isfinite(v) for v in vals):raise ValueError('Nonfinite observation')
        duplicates=len(ts)-len(set(ts));ordered=all(a<b for a,b in zip(ts,ts[1:]));daily=frequency=='1d';aligned=not daily or all(t%86400000==0 for t in ts)
        missing=sum(max(0,(b-a)//86400000-1) for a,b in zip(ts,ts[1:])) if daily and ordered and aligned else None
        return {'valid':ordered and aligned and not duplicates,'missingDays':missing,'duplicates':duplicates,'reason':None if ordered and aligned and not duplicates else 'Unordered, duplicate or non-UTC observation'}
    except (KeyError,TypeError,ValueError,IndexError) as e:return {'valid':False,'missingDays':None,'duplicates':0,'reason':str(e)}

def inventory():
    out=[]
    for s,m in ds.REGISTRY.items():
        if m['kind'] not in ('scalar','ohlc','manual'):continue
        j=cached(s); data=(j.get('points') or j.get('rows') or []) if j else []
        def date(x):
            try:
                t=x[0] if isinstance(x,list) else x['t']
                return t if isinstance(t,(int,float)) and math.isfinite(t) else None
            except (KeyError,TypeError,IndexError):return None
        last=date(data[-1]) if data else None
        cutoff={'1d':3 if m['category']=='On-chain' else 7,'1w':21,'1M':120}.get(m['frequency'],7)*86400000
        fail=ds.FAILURES.get(s); status='unverified' if not data else 'cached' if last is not None and last>=time.time()*1000-cutoff else 'old observation'
        if fail:status='cached / refresh failed' if data else 'unavailable'
        audit=audit_points(data,m['frequency'])
        if data and not audit['valid']:status='invalid cached data'
        out.append(dict(symbol=s,pineSymbol='DK:'+s if m.get('pineDaily') or m.get('marketDaily') else None,name=m['name'],category=m['category'],group=m.get('group',m['category']),provider=(j or {}).get('provider',m['provider']),frequency=m['frequency'],unit=m.get('unit','provider units'),limitedHistory=bool(m.get('limitedHistory')),status=status,count=len(data),first=date(data[0]) if data else None,last=last,warning=fail[1] if fail else audit['reason'] if data and not audit['valid'] else m.get('requires'),audit=audit,fetchedAt=(j or {}).get('fetchedAt'),lastAttempt=ATTEMPTS.get(s)))
    return out

def refresh_once():
    # No request storm: refresh previously cached series only; explicit sync can bootstrap the core.
    # BG rotates oldest first. Shared rolling quota in onchain_warehouse prevents overrun.
    items=[]
    for s,m in ds.REGISTRY.items():
        if m['category']!='On-chain':continue
        j=cached(s)
        if j:
            ttl=86400 if m['provider']=='BGeometrics free' else 3600
            if not j or time.time()-j.get('fetchedAt',0)>=ttl:
                attempted=ATTEMPTS.get(s,0)
                if time.time()-attempted>=ttl:items.append((max(attempted,j.get('fetchedAt',0) if j else 0),s))
    for _,s in sorted(items)[:24]:
        ATTEMPTS[s]=time.time()
        try:ds.series(s)
        except Exception:pass
        time.sleep(0.25)

def auto_refresh():
    if os.getenv('DK_ONCHAIN_AUTOSYNC','1')=='0':return
    time.sleep(15)
    while True:
        try:refresh_once()
        except Exception:pass
        time.sleep(3600)
