"""Local, allowlisted market data adapters. No API keys or external Python dependencies."""
import extra_data, market_expansion, market_history, os, hashlib, onchain_warehouse as ow
from concurrent.futures import ThreadPoolExecutor
from urllib.error import HTTPError
import csv, io, json, math, statistics, threading, time, urllib.request, urllib.parse, sys, gzip
from pathlib import Path
from datetime import datetime, timezone
from collections import deque
ROOT=Path(__file__).resolve().parent
REGISTRY=json.loads((ROOT/'dist/symbol-registry.json').read_text())
CACHE={}; LOCK=threading.Lock(); SOURCE_LOCKS={}; TTL=6*3600

def download(url):
    # Ref-count the per-URL lock, including waiters. Retire only after the last
    # caller leaves so dynamically paginated URLs cannot accumulate locks.
    with LOCK:
        slot=SOURCE_LOCKS.get(url)
        if slot is None:slot=SOURCE_LOCKS[url]=[threading.Lock(),0]
        slot[1]+=1
    try:
        with slot[0]:
            with LOCK: old=CACHE.get(url)
            ttl=900 if 'finance.yahoo.com/' in url or '/openInterestHist?' in url else TTL
            day=int(time.time()//86400)
            # Closed daily Coin Metrics and latest Bitstamp daily snapshots
            # must not reuse yesterday's HTTP response after UTC rollover.
            daily=('community-api.coinmetrics.io/v4/timeseries/asset-metrics?' in url or
                   ('www.bitstamp.net/api/v2/ohlc/' in url and 'step=86400' in url and 'end=' not in url))
            if old and time.monotonic()-old[0]<ttl and (not daily or old[2]==day):return old[1]
            req=urllib.request.Request(url,headers={'User-Agent':'Mozilla/5.0 (DK personal data client)','Accept':'text/csv,application/json,*/*','Accept-Encoding':'gzip'})
            with urllib.request.urlopen(req,timeout=10) as response:
                data=response.read(15_000_001)
                encoding=getattr(response,'headers',{}).get('Content-Encoding','').strip().lower()
            if len(data)>15_000_000:raise ValueError('Source response exceeds limit')
            if encoding=='gzip':
                # Bound decompressed bytes as well as transport bytes. Do not change provider payloads.
                with gzip.GzipFile(fileobj=io.BytesIO(data)) as stream:data=stream.read(15_000_001)
            elif encoding not in ('','identity'):raise ValueError('Unsupported source content encoding')
            if len(data)>15_000_000:raise ValueError('Source response exceeds limit')
            result=data.decode('utf-8-sig')
            if result.lstrip().startswith('<'):raise ValueError('Source returned HTML instead of data')
            with LOCK:
                CACHE[url]=(time.monotonic(),result,day)
                budget=int(os.getenv('DK_SOURCE_CACHE_BYTES','0'))
                while len(CACHE)>32 or (budget>0 and sum(sys.getsizeof(v[1]) for v in CACHE.values())>budget):
                    del CACHE[min(CACHE,key=lambda k:CACHE[k][0])]
            return result
    finally:
        with LOCK:
            slot[1]-=1
            if not slot[1]:SOURCE_LOCKS.pop(url,None)

def number(x):
    try:
        y=float(x);return y if math.isfinite(y) else None
    except (TypeError,ValueError):return None

def stamp(x):
    try:
        t=datetime.fromisoformat(str(x).strip().replace('Z','+00:00'))
        return int((t if t.tzinfo else t.replace(tzinfo=timezone.utc)).timestamp()*1000)
    except (ValueError,TypeError,OverflowError):return None

def csv_rows(text):return list(csv.DictReader(io.StringIO(text)))
def scalar(rows, date, field, positive=False):
    return [(t,v) for row in rows if (t:=stamp(row.get(date))) is not None and (v:=number(row.get(field))) is not None and (not positive or v>0)]

def derived(rows, code):
    result=[]; n=0; mean=m2=0.; history=deque(); total=0.; prev_day=None
    for row in sorted(rows,key=lambda r:r.get('time','')):
        t=stamp(row.get('time'))
        if t is None:continue
        mc=number(row.get('CapMrktCurUSD')); ratio=number(row.get('CapMVRVCur')); supply=number(row.get('SplyCur')); issuance=number(row.get('IssTotUSD'))
        rc=mc/ratio if mc is not None and mc>0 and ratio is not None and ratio>0 else None
        if mc is not None and mc>0:
            n+=1; delta=mc-mean;mean+=delta/n;m2+=delta*(mc-mean)
        v=None
        if code=='BTC_MARKETCAPREAL':v=rc
        elif code=='BTC_REALIZEDPRICE' and rc is not None and supply and supply>0:v=rc/supply
        elif code=='BTC_NUPL' and rc is not None and mc:v=(mc-rc)/mc
        elif code=='BTC_MVRVZ' and rc is not None and n>1 and m2>0:v=(mc-rc)/math.sqrt(m2/n)
        elif code=='BTC_PUELL':
            if prev_day is not None and t-prev_day!=86400000:history.clear();total=0.
            if issuance is None or issuance<0:history.clear();total=0.
            else:
                history.append(issuance);total+=issuance
                if len(history)>365:total-=history.popleft()
                if len(history)==365 and total>0:v=issuance/(total/365)
            prev_day=t
        if v is not None and math.isfinite(v):result.append((t,v))
    return result

def fred(code):
    try:
        rows=csv_rows(download('https://fred.stlouisfed.org/graph/fredgraph.csv?id='+urllib.parse.quote(code)))
        points=scalar(rows,'observation_date',code) or scalar(rows,'DATE',code)
        if not points:raise ValueError('FRED: no observations')
        return points
    except Exception as error:
        key=os.getenv('DK_FRED_API_KEY','').strip()
        if not key:raise ValueError('FRED '+code+': '+str(error)[:120]+'; optional free FRED API key can provide a fallback') from None
        # Never include the key-bearing URL in an exception or a diagnostic.
        try:
            params=urllib.parse.urlencode(dict(series_id=code,api_key=key,file_type='json',limit=100000))
            j=json.loads(download('https://api.stlouisfed.org/fred/series/observations?'+params))
            points=scalar(j['observations'],'date','value')
            if not points:raise ValueError('empty')
            return points
        except Exception as err:raise ValueError('FRED API '+code+' failed: '+type(err).__name__) from None

def fred_derived(code):
    if code=='NET_LIQUIDITY':
        with ThreadPoolExecutor(max_workers=3) as pool:assets,tga,rrp=map(dict,pool.map(fred,['WALCL','WTREGEN','RRPONTSYD']))
        return [(t,(v-tga[t])/1000-rrp[t]) for t,v in assets.items() if t in tga and t in rrp]
    points=fred(code); months={(datetime.fromtimestamp(t/1000,timezone.utc).year*12+datetime.fromtimestamp(t/1000,timezone.utc).month):v for t,v in points};result=[]
    for t,v in points:
        d=datetime.fromtimestamp(t/1000,timezone.utc);prior=months.get(d.year*12+d.month-12)
        if prior is not None and prior>0:result.append((t,(v/prior-1)*100))
    return result

def obm_cdd():
    code='obm_cdd_btcxdays_daily'
    rows=csv_rows(download('https://raw.githubusercontent.com/diegorllanos/open-bitcoin-metrics/main/metrics/'+code+'/'+code+'.csv'))
    return sorted(dict(scalar([r for r in rows if r.get('series_id')==code and r.get('unit')=='BTC-days'],'date','value')).items())

def cvdd(cdd,prices):
    # Research model: sum daily CDD × price, normalized by age × 6M.
    # Start at first available positive price; no invented pre-price data.
    start=stamp('2009-01-03');px=dict(prices);total=0.;out=[];previous=None
    for t,d in cdd:
        if t not in px or px[t]<=0:
            if previous is not None:break
            continue
        if d<0 or (previous is not None and t-previous!=86400000):break
        age=(t-start)/86400000
        if age<=0:continue
        total+=d*px[t];out.append((t,total/(age*6000000)));previous=t
    return out

def cm_rows(asset,metrics):
    # Archive is a convenient bootstrap; refresh its tail from the official Community API.
    try:rows=csv_rows(ow.archive_csv(asset,download))
    except Exception:rows=[]
    last=min((max((stamp(r.get('time')) or 0 for r in rows if number(r.get(m)) is not None),default=0) for m in metrics),default=0)
    if last>=time.time()*1000-3*86400000:return rows
    start=datetime.fromtimestamp(max(0,last-2*86400000)/1000,timezone.utc).date().isoformat() if last else '2009-01-01'
    params=urllib.parse.urlencode(dict(assets=asset,metrics=','.join(metrics),frequency='1d',start_time=start,page_size=10000))
    url='https://community-api.coinmetrics.io/v4/timeseries/asset-metrics?'+params
    try:
        live=[]
        for _ in range(8):
            j=json.loads(download(url));live.extend(j['data']);url=j.get('next_page_url')
            if not url:break
            if urllib.parse.urlsplit(url).hostname not in ('community-api.coinmetrics.io','api.coinmetrics.io'):raise ValueError('Unexpected pagination host')
        else:raise ValueError('Coin Metrics pagination limit')
        byday={str(r['time'])[:10]:r for r in rows if r.get('time')}
        for r in live:
            if r.get('asset')!=asset or not r.get('time'):continue
            day=r['time'][:10];byday.setdefault(day,{'time':day}).update({k:v for k,v in r.items() if k not in ('time','asset') and v not in (None,'')})
        return list(byday.values())
    except Exception:
        if rows:return rows # staleness is shown in series metadata, not hidden
        raise ValueError('Coin Metrics archive and Community API unavailable') from None

def market_estimate(symbol):
    dom=market_history.bg_dominance(download)
    if symbol=='BTC.D':return sorted(dom.items()),'BGeometrics'
    btc=dict(scalar(cm_rows('btc',['CapMrktCurUSD']),'time','CapMrktCurUSD',True));other={}
    if symbol in ('TOTAL3','ETH.D'):other=dict(scalar(cm_rows('eth',['CapMrktCurUSD']),'time','CapMrktCurUSD',True))
    if symbol in ('USDT.D','USDC.D'):other=market_history.stable_caps(symbol.split('.')[0].lower(),download)
    provider='BGeometrics + Coin Metrics (estimate)'+(' + DefiLlama peg supply' if symbol in ('USDT.D','USDC.D') else '')
    return market_history.cap_estimate(symbol,dom,btc,other),provider

def shiller_points(code):
    # The DataHub mirror can contain blanks/zeros for unavailable recent fundamentals.
    # Do not fill or treat those as observations. Fall back to the same dataset's GitHub mirror.
    candidates=[]; errors=[]
    for url in ('https://datahub.io/core/s-and-p-500/_r/-/data/data.csv','https://raw.githubusercontent.com/datasets/s-and-p-500/main/data/data.csv'):
        try:
            rows=csv_rows(download(url)); points=[]
            for r in rows:
                t=stamp(r.get('Date')); cape=number(r.get('PE10')); price=number(r.get('SP500')); div=number(r.get('Dividend')); rate=number(r.get('Long Interest Rate'))
                v=100/cape if code=='cape_yield' and cape and cape>0 else 100*div/price if code=='dividend_yield' and div and div>0 and price and price>0 else rate if code=='long_rate' else cape if code not in ('cape_yield','dividend_yield') else None
                if t is not None and v is not None and v>0:points.append((t,v))
            if points:
                candidates.append(points)
                if max(x[0] for x in points)>time.time()*1000-100*86400000:break
        except Exception as e:errors.append(str(e))
    if not candidates:raise ValueError('Shiller data unavailable: '+('; '.join(errors))[:120])
    return max(candidates,key=lambda x:max(t for t,v in x))

def bls_points(code):
    # Public v1, no registration. One ten-calendar-year request; no artificial interpolation.
    year=datetime.now(timezone.utc).year
    body=json.dumps({'seriesid':[code],'startyear':str(year-9),'endyear':str(year)}).encode()
    request=urllib.request.Request('https://api.bls.gov/publicAPI/v1/timeseries/data/',data=body,headers={'Content-Type':'application/json','User-Agent':'DK personal chart'})
    with urllib.request.urlopen(request,timeout=12) as response:j=json.loads(response.read(2_000_000))
    if j.get('status')!='REQUEST_SUCCEEDED':raise ValueError('BLS: '+str(j.get('message','Unavailable'))[:120])
    series=next((v for v in j.get('Results',{}).get('series',[]) if v.get('seriesID')==code),None)
    if not series:raise ValueError('BLS: no observations')
    values={}
    for r in series['data']:
        period=r.get('period','');v=number(r.get('value'))
        if period in [f'M{i:02d}' for i in range(1,13)] and v is not None:
            y,m=int(r['year']),int(period[1:]);values[y,m]=v
    points=[]
    for (y,m),v in sorted(values.items()):
        if code=='CUUR0000SA0':
            old=values.get((y-1,m))
            if old is None or old<=0 or v<=0:continue
            v=(v/old-1)*100
        points.append((int(datetime(y,m,1,tzinfo=timezone.utc).timestamp()*1000),v))
    return points

def uncached_series(symbol):
    meta=REGISTRY.get(symbol)
    if not meta or meta['kind'] not in ('scalar','manual','ohlc'):raise ValueError('Unknown series')
    p=meta['provider']; code=meta.get('code')
    if meta['kind']=='ohlc':
        rows=market_history.vietnam_rows(code) if p.startswith('Vnstock') else market_history.yahoo_rows(code,download)
        if p.startswith('Vnstock'):p='Vnstock / '+os.getenv('DK_VNSTOCK_SOURCE','').strip().lower()
        return {'symbol':symbol,'provider':p,'frequency':'1d','kind':'ohlc','rows':rows[-30000:]}
    dependency_stale=False
    if p=='DK calculated':
        points,dependency_stale=ow.calculate_cached(code,series)
    elif p=='Binance Futures':points=market_expansion.futures(code,meta['metric'],download)
    elif p=='DK ratio':points=market_expansion.ratio(code,download)
    elif p in ('Market cap estimate','BGeometrics'):
        points,p=market_estimate(symbol)
        if len(points)<2:raise ValueError('Insufficient market history for '+symbol)
    elif p=='Alternative.me':
        j=json.loads(download('https://api.alternative.me/fng/?limit=0'))
        points=[(int(r['timestamp'])*1000,float(r['value'])) for r in j['data'] if number(r.get('value')) is not None]
    elif p=='CoinGecko snapshots':
        try:points=extra_data.snapshots(code or symbol)
        except Exception:raise ValueError('CoinGecko unavailable; optional DK_COINGECKO_DEMO_KEY may be required') from None
    elif p=='OBM':points=obm_cdd()
    elif p=='OBM / Coin Metrics':
        rows=cm_rows('btc',['PriceUSD'])
        points=cvdd(obm_cdd(),scalar(rows,'time','PriceUSD',True))
    elif p=='DK derived':
        points=ow.derive(cm_rows(meta['asset'],ow.DERIVED[code]),code,number,stamp)
    elif p=='BGeometrics free':
        points=ow.bg_points(meta,download,number,stamp)
    elif p=='mempool.space':
        import pine_sources
        j=pine_sources.daily('GLASSNODE:BTC_DIFFICULTY')
        if not j['source'].startswith('mempool.space'):raise ValueError('Protocol difficulty requires mempool.space source, not alternate feed')
        points=[(r['t'],r['c']/(2**32) if code=='BTC_DIFFICULTY' else r['c']) for r in j['rows']]
    elif p=='FRED':
        points=fred(code)
    elif p=='FRED derived':points=fred_derived(code)
    elif p.startswith('Coin Metrics'):
        metrics={'BTC_MARKETCAPREAL':['CapMrktCurUSD','CapMVRVCur'],'BTC_REALIZEDPRICE':['CapMrktCurUSD','CapMVRVCur','SplyCur'],'BTC_NUPL':['CapMrktCurUSD','CapMVRVCur'],'BTC_MVRVZ':['CapMrktCurUSD','CapMVRVCur'],'BTC_PUELL':['IssTotUSD']}.get(code,[code]);rows=cm_rows(meta['asset'],metrics)
        points=derived(rows,code) if p.endswith('derived') else scalar(rows,'time',code)
    elif p=='Shiller / DataHub':
        points=shiller_points(code)
    elif p=='BLS':points=bls_points(code)
    else:
        path=ROOT/'custom_data'/((code if p=='Local CSV' else symbol.replace(':','_'))+'.csv')
        if not path.is_file():raise ValueError('Import required: '+path.name+' (date,value)')
        if path.stat().st_size>15_000_000:raise ValueError('CSV exceeds 15 MB')
        points=scalar(csv_rows(path.read_text(encoding='utf-8-sig')),'date','value')
    points=sorted(dict(points).items())
    if meta['category']=='On-chain':
        cutoff=int(time.time()*1000)//86400000*86400000
        points=[(t,v) for t,v in points if t%86400000==0 and t<cutoff and math.isfinite(v)]
    if not points:raise ValueError('Source has no observations for '+symbol+'; data not substituted')
    # Real observation timestamps only, never forward fill missing dates.
    return {'symbol':symbol,'provider':p,'frequency':meta['frequency'],'kind':'scalar','points':points[-30000:],**({'dependencyStale':True} if dependency_stale else {})}

# Persistent per-symbol cache. Cache only successful real source responses; stale fallback is marked.
SERIES_CACHE=ROOT/'data_cache'; SERIES_LOCKS={}; FAILURES={}; SERIES_TTL=3600

def series(symbol):
    if symbol not in REGISTRY or REGISTRY[symbol]['kind'] not in ('scalar','manual','ohlc'):raise ValueError('Unknown series')
    path=SERIES_CACHE/(hashlib.sha256(symbol.encode()).hexdigest()[:24]+'.json')
    with LOCK:lock=SERIES_LOCKS.setdefault(symbol,threading.Lock())
    with lock:
        old=None
        try:
            old=json.loads(path.read_text(encoding='utf-8'))
            if not isinstance(old,dict) or old.get('symbol')!=symbol or old.get('kind') not in ('scalar','ohlc') or not isinstance(old.get('frequency'),str) or not isinstance(old.get('fetchedAt',0),(int,float)) or not math.isfinite(old.get('fetchedAt',0)) or not isinstance(old.get('points' if old['kind']=='scalar' else 'rows'),list) or (REGISTRY[symbol]['provider']=='BLS' and old.get('provider')!='BLS'):old=None
            if old and REGISTRY[symbol]['provider'].startswith('Vnstock') and old.get('provider')!='Vnstock / '+os.getenv('DK_VNSTOCK_SOURCE','').strip().lower():old=None
            if old and REGISTRY[symbol].get('pineDaily') and old.get('provider')!=REGISTRY[symbol]['provider']:old=None
        except (OSError,ValueError,TypeError,KeyError):old=None
        def annotate(payload, stale=False, error=None):
            data=payload.get('points') or payload.get('rows') or []
            t=(data[-1][0] if payload['kind']=='scalar' else data[-1]['t']) if data else 0
            # Publication lag varies; show actual observation even when not stale.
            days={'1d':7,'1w':21,'1M':120}.get(payload['frequency'],7)
            if REGISTRY[symbol]['category']=='On-chain':days=3
            if symbol=='GDP':days=180
            if REGISTRY[symbol]['provider'] in ('Binance Futures','DK ratio','CoinGecko snapshots'):days=3
            return {**payload,'lastObservation':t,'stale':bool(stale or payload.get('dependencyStale') or t<time.time()*1000-days*86400000),'warning':error or ('A source dependency is stale' if payload.get('dependencyStale') else None) or ('Latest observation is old' if t<time.time()*1000-days*86400000 else None)}
        if old:
            try:
                rows=old['points' if old['kind']=='scalar' else 'rows']
                if rows:
                    last=rows[-1][0] if old['kind']=='scalar' else rows[-1]['t']
                    if not isinstance(last,(int,float)) or not math.isfinite(last):raise ValueError('Invalid cached observation')
            except (TypeError,KeyError,IndexError,ValueError):old=None
        ttl=86400 if REGISTRY[symbol]['provider']=='BGeometrics free' else SERIES_TTL
        now=time.time()
        # Quota-limited BGeometrics retains its 24-hour policy; other on-chain
        # series must revalidate on first use of a new UTC day.
        daily=REGISTRY[symbol]['category']=='On-chain' and REGISTRY[symbol]['provider']!='BGeometrics free'
        if old and 0<=now-old.get('fetchedAt',0)<ttl and (not daily or int(now//86400)==int(old['fetchedAt']//86400)):return annotate(old)
        fail=FAILURES.get(symbol)
        if fail and time.monotonic()-fail[0]<60:
            if old:return annotate(old,True,fail[1])
            raise ValueError(fail[1])
        try:
            fresh=uncached_series(symbol)
            if old and old.get('provider')==fresh['provider'] and fresh['kind']=='scalar' and REGISTRY[symbol]['provider']!='DK calculated' and (REGISTRY[symbol]['category']=='On-chain' or REGISTRY[symbol]['provider'] in ('Binance Futures','DK ratio')):
                fresh['points']=ow.merge_points(old['points'],fresh['points'])[-30000:]
            fresh['fetchedAt']=time.time();FAILURES.pop(symbol,None)
            # Cache persistence failure is not a market-data fetch failure.
            try:
                SERIES_CACHE.mkdir(exist_ok=True);tmp=path.with_suffix('.tmp');tmp.write_text(json.dumps(fresh,allow_nan=False),encoding='utf-8');tmp.replace(path)
            except OSError as err:
                return {**annotate(fresh),'cacheWarning':'Disk cache write failed: '+str(err)[:120]}
            return annotate(fresh)
        except Exception as error:
            message=str(error)[:180];FAILURES[symbol]=(time.monotonic(),message)
            if old:return annotate(old,True,message)
            raise ValueError(message) from None
