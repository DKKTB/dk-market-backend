"""PineDK research data. No synthetic observations or implicit provider substitution."""
import json, math, os, threading, time
from collections import deque
from pathlib import Path
from datetime import datetime, timezone
from urllib.parse import urlencode
D=86400000
ROOT=Path(__file__).resolve().parent/'data_cache'/'onchain_v130'
LOCK=threading.Lock()
DERIVED={
 'BTC_MINERREVENUE':['IssTotUSD','FeeTotNtv','PriceUSD'], 'BTC_THERMOCAP':['IssTotUSD'], 'BTC_MCTC':['IssTotUSD','CapMrktCurUSD'],
 'BTC_INFLATION':['IssTotNtv','SplyCur'], 'BTC_STOCKTOFLOW':['IssTotNtv','SplyCur'], 'BTC_EXCHANGE_NET_USD':['FlowInExUSD','FlowOutExUSD'],
 'BTC_EXCHANGE_SUPPLY_PCT':['SplyExNtv','SplyCur'], 'BTC_MAYER':['PriceUSD'], 'BTC_HASHRIBBON_RATIO':['HashRate'], 'BTC_FEESHARE':['IssTotUSD','FeeTotNtv','PriceUSD']}

def derive(rows,code,number,stamp):
    out=[]; hist=deque(); total=0.; prev=None; cum=0.; started=False; broken=False
    for row in sorted(rows,key=lambda r:r['time']):
        t=stamp(row['time']); vals={k:number(row.get(k)) for k in DERIVED[code]}
        if t is None or t%D:continue
        consecutive=prev is None or t==prev+D
        def get(k):return vals.get(k)
        valid=lambda *ks:all(get(k) is not None and get(k)>=0 for k in ks)
        v=None
        if code in ('BTC_THERMOCAP','BTC_MCTC'):
            if valid('IssTotUSD'):
                if started and not consecutive:broken=True
                started=True;cum+=get('IssTotUSD')
                # Lifetime since first available USD issuance; no continuation after gaps.
                if not broken and cum>0:v=cum if code=='BTC_THERMOCAP' else get('CapMrktCurUSD')/cum if valid('CapMrktCurUSD') else None
            elif started:broken=True
        elif code in ('BTC_INFLATION','BTC_STOCKTOFLOW','BTC_MAYER','BTC_HASHRIBBON_RATIO'):
            field,n={'BTC_INFLATION':('IssTotNtv',365),'BTC_STOCKTOFLOW':('IssTotNtv',365),'BTC_MAYER':('PriceUSD',200),'BTC_HASHRIBBON_RATIO':('HashRate',60)}[code]
            if not consecutive or not valid(field):hist.clear();total=0.
            if valid(field):
                hist.append(get(field));total+=get(field)
                if len(hist)>n:total-=hist.popleft()
                if len(hist)==n and total>0:
                    if code=='BTC_MAYER':v=get(field)/(total/n)
                    elif code=='BTC_HASHRIBBON_RATIO':v=(sum(list(hist)[-30:])/30)/(total/60)
                    elif valid('SplyCur') and get('SplyCur')>0:v=100*total/get('SplyCur') if code=='BTC_INFLATION' else get('SplyCur')/total
        elif code in ('BTC_MINERREVENUE','BTC_FEESHARE') and valid('IssTotUSD','FeeTotNtv','PriceUSD'):
            fees=get('FeeTotNtv')*get('PriceUSD'); rev=get('IssTotUSD')+fees
            v=rev if code=='BTC_MINERREVENUE' else 100*fees/rev if rev>0 else None
        elif code=='BTC_EXCHANGE_NET_USD' and valid('FlowInExUSD','FlowOutExUSD'):v=get('FlowInExUSD')-get('FlowOutExUSD')
        elif code=='BTC_EXCHANGE_SUPPLY_PCT' and valid('SplyExNtv','SplyCur') and get('SplyCur')>0:v=100*get('SplyExNtv')/get('SplyCur')
        if v is not None and math.isfinite(v):out.append((t,v))
        prev=t
    return out

def atomic(path,obj):
    path.parent.mkdir(parents=True,exist_ok=True);tmp=path.with_suffix('.tmp');tmp.write_text(json.dumps(obj,allow_nan=False,separators=(',',':')),encoding='utf-8');os.replace(tmp,path)

def reserve_bg(now=None):
    """Conservative rolling budget. Persistent across restarts; failed attempts count."""
    now=time.time() if now is None else now; path=ROOT/'bg-budget.json'
    with LOCK:
        try:old=json.loads(path.read_text())
        except FileNotFoundError:old=[]
        if not isinstance(old,list) or any(not isinstance(x,(float,int)) or not math.isfinite(x) for x in old):raise ValueError('BGeometrics budget invalid; repair local budget before retry')
        old=[x for x in old if x>now-86400]
        if len(old)>=15 or sum(x>now-3600 for x in old)>=10:raise ValueError('BGeometrics free quota reached; use cached observations or wait for quota reset')
        atomic(path,old+[now])

_BG_LOCKS={}
def bg_raw(code,download):
    if not code or any(c not in 'abcdefghijklmnopqrstuvwxyz0123456789-' for c in code):raise ValueError('Invalid BGeometrics endpoint')
    with LOCK:lock=_BG_LOCKS.setdefault(code,threading.Lock())
    with lock:
        path=ROOT/'bg-raw'/(code+'.json')
        try:
            j=json.loads(path.read_text(encoding='utf-8'))
            if time.time()-j['fetchedAt']<86400 and isinstance(j['data'],list) and j['data']:return j['data']
        except (OSError,ValueError,KeyError,TypeError):pass
        reserve_bg();token=os.environ.get('DK_BGEOMETRICS_TOKEN','').strip();url='https://bitcoin-data.com/v1/'+code
        if token:url+='?'+urlencode({'token':token})
        try:raw=json.loads(download(url))
        except Exception as e:raise ValueError('BGeometrics request failed: '+type(e).__name__+(' HTTP '+str(e.code) if hasattr(e,'code') else '')) from None
        if not isinstance(raw,list) or not raw:raise ValueError('BGeometrics did not return a series; free access or token may be required')
        atomic(path,{'fetchedAt':time.time(),'data':raw});return raw

def bg_points(meta,download,number,stamp):
    code=meta['code'];raw=bg_raw(code,download)
    points={};fields=set(meta['fields']);selected=None;cutoff=int(time.time()*1000)//D*D
    for row in raw:
        if not isinstance(row,dict):raise ValueError('Invalid BGeometrics row')
        t=stamp(row.get('d')); ts=number(row.get('unixTs'))
        if t is None or t%D or (ts is not None and ts*1000!=t):raise ValueError('Invalid BGeometrics observation date')
        keys=fields.intersection(row)
        if len(keys)!=1:raise ValueError('Unverified BGeometrics field for '+code+'; found '+','.join(sorted(k for k in row if k not in ('d','unixTs'))))
        field=next(iter(keys))
        if selected is not None and selected!=field:raise ValueError('BGeometrics schema changed within series')
        selected=field;v=number(row[field])
        if v is None or t>=cutoff:continue
        if t in points and points[t]!=v:raise ValueError('Conflicting BGeometrics daily observations')
        points[t]=v
    if not points:raise ValueError('BGeometrics has no closed observations')
    return sorted(points.items())

def merge_points(old,new):
    """Same-definition rolling history: retain old dates, replace revised overlap."""
    return sorted({int(t):v for t,v in [*old,*new]}.items())

_ASSET_LOCKS={}
def archive_csv(asset,download):
    """Shared raw archive across all metrics of an asset and restarts."""
    if not asset.isascii() or not asset.isalnum():raise ValueError('Invalid asset identifier')
    with LOCK:lock=_ASSET_LOCKS.setdefault(asset,threading.Lock())
    with lock:
        path=ROOT/'archives'/(asset+'.csv');old=None
        try:
            old=path.read_text(encoding='utf-8')
            if time.time()-path.stat().st_mtime<86400:return old
        except OSError:pass
        try:
            text=download('https://raw.githubusercontent.com/coinmetrics/data/master/csv/'+asset+'.csv')
            if not text.startswith('time,') or '\n' not in text:raise ValueError('Invalid Coin Metrics archive schema')
            path.parent.mkdir(parents=True,exist_ok=True);tmp=path.with_suffix('.tmp');tmp.write_text(text,encoding='utf-8');os.replace(tmp,path)
            return text
        except Exception:
            if old:return old
            raise

# 27.5: derived from existing daily series, never mix dates or fill gaps.
# Definitions intentionally distinct from legacy provider-specific indicators.
CALCULATED = {
    'BTC_UNREALIZED_NET_USD': ('BTC_MARKETCAP','BTC_MARKETCAPREAL'),
    'BTC_NUPL_PCT': ('BTC_NUPL',),
    'BTC_REALIZEDCAP_PCT': ('BTC_MARKETCAPREAL','BTC_MARKETCAP'),
    'BTC_PRICE_REALIZED_PREMIUM_PCT': ('BTC_PRICE','BTC_REALIZEDPRICE'),
    'BTC_AVG_FEE_USD': ('BTC_FEES_USD','BTC_TXCOUNT'),
    'BTC_TX_PER_BLOCK': ('BTC_TXCOUNT','BTC_BLOCKCOUNT'),
    'BTC_ISSUANCE_PER_BLOCK': ('BTC_ISSUANCE','BTC_BLOCKCOUNT'),
    'BTC_ISSUANCE_FEE_RATIO': ('BTC_ISSUANCE_USD','BTC_FEES_USD'),
}

def calculate_cached(code, fetch):
    inputs = [fetch(symbol) for symbol in CALCULATED[code]]
    # Strict intersection: no interpolation or use of future observations.
    series = []
    cutoff = int(time.time()*1000)//D*D
    for payload in inputs:
        if payload.get('kind') != 'scalar' or payload.get('frequency') != '1d':
            raise ValueError('Expected daily scalar dependency')
        points = {}
        for t,v in payload['points']:
            if not isinstance(t,(int,float)) or not math.isfinite(t) or t%D or t>=cutoff or not isinstance(v,(int,float)) or not math.isfinite(v):
                continue
            if t in points and points[t]!=v: raise ValueError('Conflicting daily dependency observations')
            points[t]=v
        series.append(points)
    dates = set(series[0]).intersection(*(set(x) for x in series[1:]))
    out=[]
    for t in sorted(dates):
        a=series[0][t]; b=series[1][t] if len(series)>1 else None
        if code=='BTC_NUPL_PCT': v=a*100
        elif a<0 or b is None or b<=0: continue
        elif code=='BTC_UNREALIZED_NET_USD': v=a-b
        elif code=='BTC_REALIZEDCAP_PCT': v=100*a/b
        elif code=='BTC_PRICE_REALIZED_PREMIUM_PCT': v=100*(a/b-1)
        else: v=a/b
        if math.isfinite(v):out.append((t,v))
    if not out:raise ValueError('No overlapping closed daily observations for '+code)
    stale=any(x.get('stale') for x in inputs)
    return out, stale
