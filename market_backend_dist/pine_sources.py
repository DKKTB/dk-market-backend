"""Daily data for extended Pine requests. Fixed allowlist; no silent cross-venue fallback."""
import csv, io, json, math, time, threading, os
from urllib.error import HTTPError
from functools import lru_cache
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import urlencode
import data_sources

D=86400000
ROOT=Path(__file__).resolve().parent/'custom_data'/'pine'
# Names also serve as portable file names on Windows.
ROUTES={
 'BITMEX:XBTUSD.P':('BITMEX_XBTUSD_P','BitMEX XBTUSD'),
 'BINANCE:BTCPERP':('BINANCE_BTCPERP','Binance COIN-M BTCUSD_PERP (candidate mapping)'),
 'BYBIT:BTCUSDT.P':('BYBIT_BTCUSDT_P','Bybit linear BTCUSDT'),
 'BYBIT:BTCUSD.P':('BYBIT_BTCUSD_P','Bybit inverse BTCUSD'),
 'BNC:BLX':('BNC_BLX','Bitstamp BTCUSD proxy for BLX; age origin differs'),
 'INDEX:BTCUSD':('INDEX_BTCUSD','Bitstamp BTCUSD proxy for INDEX; composite differs'),
 'GLASSNODE:BTC_DIFFICULTY':('GLASSNODE_BTC_DIFFICULTY','Difficulty in estimated hashes (provider labeled at runtime)'),
 'BTCUSD':('BTCUSD','Bitstamp BTCUSD'),
 'BTCUSDT':('BTCUSDT','User-supplied Binance daily export'),
}
def stamp(v):
    s=str(v).strip()
    try:
        t=float(s)
        if not math.isfinite(t): raise ValueError('Invalid timestamp')
        return int(t*1000 if abs(t)<1e11 else t)
    except ValueError:
        dt=datetime.fromisoformat(s.replace('Z','+00:00'))
        if dt.tzinfo is None: dt=dt.replace(tzinfo=timezone.utc)
        return int(dt.timestamp()*1000)

def validate(rows,cutoff):
    out=[]; seen=set()
    for r in sorted(rows,key=lambda r:r['t']):
        t=r['t']; vals=[r[k] for k in ('o','h','l','c','v')]
        if t%D or t in seen or not all(math.isfinite(x) for x in vals) or min(vals[:4])<=0 or r['h']<max(r['o'],r['c'],r['l']) or r['l']>min(r['o'],r['c'],r['h']) or r['v']<0: raise ValueError('Invalid, duplicate or non-UTC daily OHLCV')
        seen.add(t)
        if t+D<=cutoff:out.append(r)
    if not out:raise ValueError('No closed daily candles')
    return out

def read_csv(path):
    if path.stat().st_size>15_000_000:raise ValueError('CSV too large')
    with path.open(encoding='utf-8-sig',newline='') as f:
        rows=[]
        for row in csv.DictReader(f):
            r={k.strip().lower():v for k,v in row.items() if k}
            t=stamp(r.get('time') or r.get('date') or r.get('timestamp'))
            # Exact source export; volume may be absent for an index whose volume is not used.
            vals={k:float(r[n]) for k,n in [('o','open'),('h','high'),('l','low'),('c','close')]}
            vals['v']=float(r.get('volume') or 0)
            rows.append(dict(t=t,**vals))
        return rows

def get(url,params):return json.loads(data_sources.download(url+'?'+urlencode(params)))

def page(symbol,end):
    if symbol.startswith('BYBIT:'):
        inverse=symbol=='BYBIT:BTCUSD.P'; code='BTCUSD' if inverse else 'BTCUSDT'
        j=get('https://api.bybit.com/v5/market/kline',dict(category='inverse' if inverse else 'linear',symbol=code,interval='D',end=end,limit=1000))
        if j.get('retCode')!=0 or j.get('result',{}).get('symbol')!=code:raise ValueError('Bybit daily data unavailable')
        return [dict(t=int(r[0]),o=float(r[1]),h=float(r[2]),l=float(r[3]),c=float(r[4]),v=float(r[6] if inverse else r[5])) for r in j['result']['list']]
    if symbol=='BINANCE:BTCPERP':
        # COIN-M inverse contract. Mapping to TradingView's ticker remains a candidate.
        j=get('https://dapi.binance.com/dapi/v1/klines',dict(symbol='BTCUSD_PERP',interval='1d',endTime=end,limit=200,startTime=max(0,end-199*D)))
        if not isinstance(j,list):raise ValueError('Binance COIN-M data unavailable')
        return [dict(t=int(r[0]),o=float(r[1]),h=float(r[2]),l=float(r[3]),c=float(r[4]),v=float(r[7])) for r in j]
    if symbol=='BITMEX:XBTUSD.P':
        iso=datetime.fromtimestamp((end+1)/1000,timezone.utc).isoformat()
        j=get('https://www.bitmex.com/api/v1/trade/bucketed',dict(binSize='1d',partial='false',symbol='XBTUSD',count=1000,reverse='true',endTime=iso))
        if not isinstance(j,list):raise ValueError('BitMEX daily data unavailable')
        # BitMEX bucket timestamp marks the END of the interval; homeNotional is BTC.
        return [dict(t=stamp(r['timestamp'])-D,o=float(r['open']),h=float(r['high']),l=float(r['low']),c=float(r['close']),v=float(r['homeNotional'])) for r in j if r.get('symbol')=='XBTUSD']
    raise ValueError('No public adapter for '+symbol)

@lru_cache(maxsize=2)
def bitstamp_history(cutoff):
    end=cutoff-1; allrows={}
    for _ in range(max(64,int((cutoff-1230940800000)/D/100)+8)):
        # Fetch the latest page without historical bounds; older pages use bounded UTC windows.
        params=dict(step=86400,limit=1000,exclude_current_candle='true')
        if allrows:params.update(start=max(0,(end//D-999)*86400),end=end//1000)
        j=get('https://www.bitstamp.net/api/v2/ohlc/btcusd/',params)
        raw=j.get('data',{}).get('ohlc')
        if not isinstance(raw,list):raise ValueError('Bitstamp history unavailable')
        part=[dict(t=int(r['timestamp'])*1000,o=float(r['open']),h=float(r['high']),l=float(r['low']),c=float(r['close']),v=float(r['volume'])) for r in raw]
        part=[r for r in part if r['t']<=end and r['t']+D<=cutoff]
        if not part:
            if not allrows:raise ValueError('Bitstamp latest daily page contains no closed candles')
            break
        for r in part:allrows.setdefault(r['t'],r)
        newend=min(r['t'] for r in part)-1
        if newend>=end:raise ValueError('Bitstamp pagination made no progress')
        end=newend
        if end<1230940800000:break
    else:raise ValueError('Bitstamp history pagination safety limit reached')
    rows=validate(list(allrows.values()),cutoff)
    if rows[-1]['t']+D!=cutoff:raise ValueError('Bitstamp missing latest closed day')
    if any(b['t']-a['t']!=D for a,b in zip(rows,rows[1:])):raise ValueError('Bitstamp daily history has a gap; no synthetic filling')
    return rows

def binance_page(end,limit=1000):
    j=get('https://data-api.binance.vision/api/v3/klines',dict(symbol='BTCUSDT',interval='1d',endTime=end,limit=limit))
    if not isinstance(j,list):raise ValueError('Binance daily data unavailable')
    return [dict(t=int(r[0]),o=float(r[1]),h=float(r[2]),l=float(r[3]),c=float(r[4]),v=float(r[5])) for r in j]

def binance_history(cutoff):
    rows={};end=cutoff-1
    for _ in range(7):
        part=[r for r in binance_page(end) if r['t']<=end and r['t']+D<=cutoff]
        if not part:break
        rows.update({r['t']:r for r in part});end=min(r['t'] for r in part)-1
        if len(part)<999 or len(rows)>=6000:break
    return checked_price_history(list(rows.values()),cutoff)

def checked_price_history(rows,cutoff):
    rows=validate(rows,cutoff)
    if rows[-1]['t']+D!=cutoff or any(b['t']-a['t']!=D for a,b in zip(rows,rows[1:])):raise ValueError('Missing or gapped daily price history')
    return rows

def incremental_price_history(symbol,saved,cutoff):
    old=saved['payload']['rows'];old_cut=saved['cutoff']
    if not (0<cutoff-old_cut<=30*D) or len(old)<1440:return None
    old=checked_price_history(old,old_cut)
    if symbol=='BTCUSD':
        j=get('https://www.bitstamp.net/api/v2/ohlc/btcusd/',dict(step=86400,limit=40,exclude_current_candle='true'))
        fresh=[dict(t=int(r['timestamp'])*1000,o=float(r['open']),h=float(r['high']),l=float(r['low']),c=float(r['close']),v=float(r['volume'])) for r in j['data']['ohlc']]
    else:fresh=binance_page(cutoff-1,40)
    fresh=validate(fresh,cutoff)
    if fresh[0]['t']>old[-1]['t']:return None
    rows=checked_price_history(list({r['t']:r for r in old+fresh}.values()),cutoff)
    return dict(saved['payload'],rows=rows,first=rows[0]['t'],last=rows[-1]['t'],stale=False)

def mempool_difficulty_points(events, tip, cutoff):
    """Relative protocol difficulty at each UTC day end, from actual retargets.

    This is not the mean difficulty of blocks mined that day. Do not infer missing
    retargets or extend a stale chain tip. Block header timestamps are the clock.
    """
    if not isinstance(events,list) or not events or not isinstance(tip,dict):
        raise ValueError('Invalid retarget history or tip response')
    height=int(tip['height']); tip_t=stamp(tip['timestamp']); tip_v=float(tip['difficulty'])
    if height<0 or not math.isfinite(tip_v) or tip_v<=0 or not cutoff<=tip_t<cutoff+2*D:
        raise ValueError('Invalid or stale Bitcoin chain tip')
    if tip_t>int(time.time()*1000)+2*3600000:
        raise ValueError('Bitcoin tip timestamp is in the future')
    byheight={}
    for event in events:
        if not isinstance(event,list) or len(event)<3:raise ValueError('Malformed retarget row')
        t=stamp(event[0]); h=int(event[1]); v=float(event[2])
        if h!=float(event[1]) or h<0 or h%2016 or t<1230940800000 or t>tip_t or h>height or not math.isfinite(v) or v<=0 or h in byheight:
            raise ValueError('Invalid or duplicate retarget event at height '+str(h))
        byheight[h]=(t,v)
    ordered=sorted(byheight.items()); latest=ordered[-1]
    if latest[0]!=height//2016*2016 or not math.isclose(latest[1][1],tip_v,rel_tol=1e-8):
        raise ValueError('Retarget history does not match current chain tip')
    # Some providers omit unchanged epochs; without a complete run we cannot
    # distinguish that from missing adjustments. Reject instead of filling.
    # Allow early omitted unchanged epochs only by discarding the entire
    # prefix before the final contiguous run. The used range must be complete.
    start=0
    for idx,((h,(t,v)),(h2,(t2,v2))) in enumerate(zip(ordered,ordered[1:])):
        if t2<=t:raise ValueError('Out-of-order retarget timestamp at height '+str(h2))
        if h2-h!=2016:start=idx+1
    ordered=ordered[start:]
    first=max(cutoff-6000*D, (ordered[0][1][0]//D+1)*D)
    if first>stamp('2011-08-18') and cutoff>stamp('2020-01-01'):
        raise ValueError('Retarget history does not cover Bitstamp start')
    if first>=cutoff:raise ValueError('No complete difficulty days')
    i=0; out=[]
    for day in range(first,cutoff,D):
        while i+1<len(ordered) and ordered[i+1][1][0]<day+D:i+=1
        if ordered[i][1][0]>=day+D:raise ValueError('Missing prior retarget')
        out.append((day,ordered[i][1][1]))
    return out

def difficulty_history(cutoff):
    """Whole-source fallback; never stitch unlike metric definitions or fill gaps."""
    def checked(points):
        # Ignore only observations outside the supported 6000-day window, not holes inside it.
        points=[(t,v) for t,v in points if cutoff-6000*D<=t<cutoff]
        for t,v in points:
            if t%D or not math.isfinite(v) or v<=0:
                raise ValueError('Invalid daily difficulty observation at '+datetime.fromtimestamp(t/1000,timezone.utc).isoformat()+'; UTC offset ms='+str(t%D)+'; value='+str(v))
        rows=validate([dict(t=t,o=v,h=v,l=v,c=v,v=0) for t,v in points],cutoff)[-6000:]
        if rows[-1]['t']+D!=cutoff:raise ValueError('Missing latest closed difficulty day')
        if any(b['t']-a['t']!=D for a,b in zip(rows,rows[1:])):raise ValueError('Difficulty daily history has a gap')
        if len(rows)<1440:raise ValueError('Insufficient difficulty history: '+str(len(rows)))
        return rows
    errors=[]
    # Glassnode/TradingView publish estimated hashes, not dimensionless
    # protocol difficulty. Convert documented relative feeds exactly once.
    def raw_hashes(points):return [(t,v*2**32) for t,v in points]
    try:
        events=get('https://mempool.space/api/v1/mining/difficulty-adjustments',{})
        tips=get('https://mempool.space/api/v1/blocks',{})
        if not isinstance(tips,list) or not tips:raise ValueError('Missing Bitcoin chain tip')
        return checked(raw_hashes(mempool_difficulty_points(events,tips[0],cutoff))), 'mempool.space UTC day-end difficulty x 2^32 hashes (not Glassnode equivalent)'
    except Exception as e:errors.append('mempool.space: '+str(e))
    try:
        j=get('https://api.blockchain.info/charts/difficulty',dict(timespan='all',sampled='false',rollingAverage='24hours',format='json'))
        if j.get('status')!='ok' or j.get('period')!='day' or not isinstance(j.get('values'),list):raise ValueError('Expected unsampled daily difficulty observations')
        points=[(stamp(r['x']),float(r['y'])) for r in j['values']]
        # Blockchain.com chart uses relative difficulty. A wildly inconsistent
        # scale is not auto-guessed; reject suspicious values.
        if any(v>1e19 for t,v in points if cutoff-6000*D<=t<cutoff):raise ValueError('Unexpected relative difficulty scale')
        return checked(raw_hashes(points)), 'Blockchain.com 24h difficulty x 2^32 hashes (not Glassnode equivalent)'
    except Exception as e:errors.append('Blockchain.com: '+str(e))
    # 12.2's DiffMean returned empty; do not silently use an unverified unit.
    raise ValueError('; '.join(errors)+'; Coin Metrics DiffMean not enabled (unit/availability unverified); exact CSV override available')

def _daily(symbol):
    if symbol not in ROUTES:raise ValueError('Unknown extended Pine symbol')
    filename,source=ROUTES[symbol]; path=ROOT/(filename+'.csv'); now=int(time.time()*1000); cutoff=now//D*D
    if path.is_file() and symbol!='BTCUSD':
        rows=validate(read_csv(path),cutoff); source='User CSV: '+symbol
    elif symbol=='BTCUSD':
        rows=bitstamp_history(cutoff)
    elif symbol in ('BNC:BLX','INDEX:BTCUSD'):
        rows=daily_cached('BTCUSD')['rows']
    elif symbol=='BTCUSDT':
        rows=binance_history(cutoff); source='Binance BTCUSDT spot'
    elif symbol=='GLASSNODE:BTC_DIFFICULTY':
        rows,source=difficulty_history(cutoff)
    else:
        end=cutoff-1; allrows={}
        # Bounded pagination. COIN-M endpoint has a maximum range of 200 days.
        for _ in range(32 if symbol=='BINANCE:BTCPERP' else 7):
            part=page(symbol,end)
            part=[r for r in part if r['t']<=end]
            if not part:break
            for r in part:allrows.setdefault(r['t'],r)
            newend=min(r['t'] for r in part)-1
            if newend>=end or len(allrows)>=6000:break
            end=newend
        rows=validate(list(allrows.values()),cutoff)
    if symbol not in ('BTCUSD','BNC:BLX','INDEX:BTCUSD'):rows=rows[-6000:]
    return {'symbol':symbol,'source':source,'rows':rows,'stale':rows[-1]['t']+D<cutoff,'first':rows[0]['t'],'last':rows[-1]['t'],'csv':path.is_file() and symbol!='BTCUSD','scalar':symbol=='GLASSNODE:BTC_DIFFICULTY'}


# Store validated, closed daily series across sessions. Cache identity includes provider schema,
# UTC cutoff and override file signature. No stale data presented as fresh.
_CACHE_DIR=Path(__file__).resolve().parent/'data_cache'/'pine_daily_v125'
_locks={}
_lock_guard=threading.Lock()
def daily_cached(symbol):
    if symbol not in ROUTES:raise ValueError('Unknown extended Pine symbol')
    filename=ROUTES[symbol][0]; override=ROOT/(filename+'.csv')
    signature=override.stat().st_mtime_ns if override.is_file() and symbol!='BTCUSD' else None
    cutoff=int(time.time()*1000)//D*D
    with _lock_guard:lock=_locks.setdefault(symbol,threading.Lock())
    with lock:
        path=_CACHE_DIR/(filename+'.json')
        saved=None
        try:
            saved=json.loads(path.read_text(encoding='utf-8'))
            if saved['cutoff']==cutoff and saved['signature']==signature and saved['payload']['symbol']==symbol and not saved['payload']['stale']:
                rows=validate(saved['payload']['rows'],cutoff)
                if symbol in ('BTCUSD','BTCUSDT'):checked_price_history(rows,cutoff)
                if rows[-1]['t']+D==cutoff and (symbol!='BTCUSD' or isinstance(saved.get('fullFetchedAt'),(int,float)) and 0<=cutoff-saved['fullFetchedAt']<7*D):return saved['payload']
        except (OSError,ValueError,KeyError,TypeError,IndexError):pass
        payload=None
        full_at=saved.get('fullFetchedAt',0) if isinstance(saved,dict) else 0
        full_recent=symbol!='BTCUSD' or isinstance(full_at,(int,float)) and 0<=cutoff-full_at<7*D
        if symbol in ('BTCUSD','BTCUSDT') and saved and signature is None and full_recent:
            try:
                if saved['signature'] is None and saved['payload']['symbol']==symbol and not saved['payload']['csv']:
                    payload=incremental_price_history(symbol,saved,cutoff)
            except (OSError,ValueError,KeyError,TypeError,IndexError):pass
        if payload is None:
            try:
                payload=_daily(symbol)
                full_at=cutoff
            except Exception:
                if symbol=='BTCUSD' and isinstance(saved,dict):
                    try:
                        old=saved['payload']
                        if old['symbol']!='BTCUSD' or old.get('csv'):raise ValueError('Wrong cache identity')
                        rows=checked_price_history(old['rows'],saved['cutoff'])
                        return dict(old,rows=rows,first=rows[0]['t'],last=rows[-1]['t'],stale=True,cacheWarning='Full history refresh unavailable; cached coverage only')
                    except (KeyError,TypeError,ValueError,IndexError):pass
                raise
        if not payload['stale']:
            try:
                _CACHE_DIR.mkdir(parents=True,exist_ok=True)
                tmp=path.with_suffix('.tmp');tmp.write_text(json.dumps(dict(cutoff=cutoff,signature=signature,payload=payload,fullFetchedAt=full_at),allow_nan=False,separators=(',',':')),encoding='utf-8');os.replace(tmp,path)
            except OSError:pass # failure to persist must not break execution
        return payload

def daily(symbol):
    try:return daily_cached(symbol)
    except Exception as err:
        if symbol=='BITMEX:XBTUSD.P' and isinstance(err,HTTPError) and err.code==403:
            raise ValueError('BITMEX:XBTUSD.P: HTTP 403 access denied by venue; optional requests may return na; exact CSV override available') from err
        if symbol in ('BNC:BLX','INDEX:BTCUSD') and not (ROOT/(ROUTES[symbol][0]+'.csv')).is_file():
            raise ValueError(symbol+': Bitstamp proxy unavailable: '+str(err)) from err
        raise ValueError(symbol+': '+str(err)) from err


def bce_volume():
    """Fixed upstream only. Supply closed UTC days to BCE without a cross-origin browser fetch."""
    source = get('https://api.blockchain.info/charts/estimated-transaction-volume-usd',
                 {'timespan': 'all', 'sampled': 'false', 'format': 'json'})
    today = int(time.time() // 86400) * 86400
    points = {}
    for row in source.get('values', []):
        if not isinstance(row, dict):
            continue
        x, y = row.get('x'), row.get('y')
        if (type(x) is int and 1230940800 <= x < today and x % 86400 == 0
                and type(y) in (int, float) and math.isfinite(y) and y >= 0):
            points[x] = y
    if not points:
        raise ValueError('Volume unavailable')
    return {'values': [{'x': x, 'y': points[x]} for x in sorted(points)]}
