"""Allowlisted automatic sources; no manual CSV required for supported routes.
All mixed-provider market cap estimates are explicitly labelled. No interpolation.
"""
import json, math, os, time, urllib.parse
from datetime import datetime, timezone
from concurrent.futures import ThreadPoolExecutor
DAY=86400000

def num(v):
    try:
        n=float(v);return n if math.isfinite(n) else None
    except (ValueError,TypeError):return None

def dated(rows, field):
    out={}
    for r in rows:
        t=num(r.get('unixTs')); v=num(r.get(field))
        if t is not None and t>0 and v is not None:out[int(t*1000)//DAY*DAY]=v
    return out

def bg_dominance(download):
    rows=json.loads(download('https://bitcoin-data.com/v1/bitcoin-dominance'))
    if not isinstance(rows,list):raise ValueError('BGeometrics dominance response invalid')
    points={t:v for t,v in dated(rows,'bitcoinDominance').items() if 0<v<=100}
    if len(points)<2:raise ValueError('BGeometrics returned insufficient dominance history')
    return points

def cap_estimate(symbol, dominance, btc, other=None):
    if symbol=='BTC.D':return sorted(dominance.items())
    out=[]; other=other or {}
    for t,d in sorted(dominance.items()):
        b=btc.get(t)
        if b is None or b<=0 or not 0<d<=100:continue
        total=b/(d/100)
        if symbol=='TOTAL':v=total
        elif symbol=='TOTAL2':v=total-b
        elif symbol=='TOTAL3':
            e=other.get(t)
            if e is None or e<=0:continue
            v=total-b-e
        else:
            m=other.get(t)
            if m is None or m<=0 or m>total:continue
            v=100*m/total
        if v>0 and math.isfinite(v):out.append((t,v))
    return out

def stable_caps(asset,download):
    j=json.loads(download('https://stablecoins.llama.fi/stablecoins?includePrices=true'))
    wanted={'usdt':('USDT','Tether'),'usdc':('USDC','USD Coin')}[asset]
    candidates=[a for a in j['peggedAssets'] if a.get('symbol')==wanted[0] and a.get('name','').casefold() in ({'tether','tether usd','tether usdt'} if asset=='usdt' else {'usd coin','usdc'})]
    if len(candidates)!=1:raise ValueError('Stablecoin identity not verified')
    sid=int(candidates[0]['id']);data=json.loads(download('https://stablecoins.llama.fi/stablecoincharts/all?stablecoin='+str(sid)))
    out={}
    for r in data:
        t=num(r.get('date'))
        # Explicitly labelled USD-peg supply proxy; not exact market cap.
        v=num((r.get('totalCirculating') or {}).get('peggedUSD'))
        if t and v is not None and v>0:out[int(t*1000)//DAY*DAY]=v
    if len(out)<2:raise ValueError('Stablecoin history unavailable')
    return out

def yahoo_rows(code,download):
    q=urllib.parse.quote(code,safe=''); errors=[]
    for host in ('query1.finance.yahoo.com','query2.finance.yahoo.com'):
        try:
            j=json.loads(download('https://'+host+'/v8/finance/chart/'+q+'?range=10y&interval=1d&includePrePost=false'))
            return parse_yahoo(j,code)
        except Exception as e:errors.append(type(e).__name__+' '+str(e)[:100])
    raise ValueError('Yahoo Finance unavailable: '+errors[-1])

def parse_yahoo(j,code):
    result=j['chart']['result'][0];meta=result.get('meta',{})
    if meta.get('symbol','').upper()!=code.upper():raise ValueError('Yahoo symbol mismatch')
    q=result['indicators']['quote'][0];out=[]
    from zoneinfo import ZoneInfo
    try:tz=ZoneInfo(meta.get('exchangeTimezoneName','UTC'))
    except Exception:tz=timezone.utc
    for i,t in enumerate(result.get('timestamp',[])):
        vals=[num(q.get(k,[None]*len(result['timestamp']))[i]) for k in ('open','high','low','close','volume')]
        o,h,l,c,v=vals
        if None in (o,h,l,c) or h<max(o,c,l) or l>min(o,c,h):continue
        day=datetime.fromtimestamp(t,tz).date();stamp=int(datetime(day.year,day.month,day.day,tzinfo=timezone.utc).timestamp()*1000)
        out.append(dict(t=stamp,o=o,h=h,l=l,c=c,v=v if v is not None and v>=0 else 0,volumeAvailable=v is not None))
    if len(out)<2:raise ValueError('Yahoo: insufficient history')
    return list({r['t']:r for r in sorted(out,key=lambda r:r['t'])}.values())

def vietnam_rows(code):
    try:from vnstock import Market
    except ImportError:raise ValueError('Vietnam: install/configure Vnstock 6 with a supported source first')
    source=os.getenv('DK_VNSTOCK_SOURCE','').strip().lower()
    if source not in ('dnse','fhsc','ssi','tcbs'):raise ValueError('Vietnam: set DK_VNSTOCK_SOURCE to dnse, fhsc, ssi or tcbs and configure provider credentials')
    try:m=Market(source)
    except Exception:raise ValueError('Vnstock provider configuration unavailable: '+source) from None
    try:
        obj=m.index(code) if code in ('VNINDEX','VN30','HNXINDEX','UPCOMINDEX') else m.equity(code)
        df=obj.ohlcv(start='2015-01-01',end=datetime.now().date().isoformat(),interval='1D')
    except Exception:raise ValueError('Vnstock '+source+' OHLCV unavailable: check provider credentials and supported history') from None
    out=[]
    for r in df.to_dict('records'):
        day=datetime.fromisoformat(str(r['time'])[:10]);o,h,l,c,v=[num(r.get(k)) for k in ('open','high','low','close','volume')]
        if None in (o,h,l,c) or h<max(o,c,l) or l>min(o,c,h):continue
        out.append(dict(t=int(day.replace(tzinfo=timezone.utc).timestamp()*1000),o=o,h=h,l=l,c=c,v=max(v or 0,0),volumeAvailable=v is not None))
    if len(out)<2:raise ValueError('Vnstock: insufficient history for '+code)
    return list({r['t']:r for r in sorted(out,key=lambda r:r['t'])}.values())
